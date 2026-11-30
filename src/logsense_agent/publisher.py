from dataclasses import dataclass
from time import monotonic

from confluent_kafka import KafkaError, KafkaException, Message, Producer

from .config import KafkaConfig
from .events import Event, EventRef
from .records import Disposition


@dataclass(frozen=True)
class Delivery:
    ref: EventRef
    disposition: Disposition
    category: str
    partition: int | None = None
    offset: int | None = None


@dataclass(frozen=True)
class BrokerIssue:
    category: str
    fatal: bool


type PublisherNotice = Delivery | BrokerIssue


class ProducerSetupError(Exception):
    pass


def _category(error: KafkaError) -> str:
    return error.name() or "kafka_error"


class KafkaPublisher:
    def __init__(self, config: KafkaConfig) -> None:
        self.topic = config.topic
        self._key_strategy = config.key_strategy
        self._notices: list[PublisherNotice] = []
        self._pending: dict[str, EventRef] = {}
        self._fatal = False
        security = config.security
        settings: dict[str, object] = {
            "bootstrap.servers": ",".join(config.bootstrap_servers),
            "acks": "all",
            "enable.idempotence": True,
            "allow.auto.create.topics": False,
            "message.timeout.ms": 10_000,
            "queue.buffering.max.messages": 1_000,
            "queue.buffering.max.kbytes": 16 * 1024,
            "security.protocol": security.protocol,
            "error_cb": self._broker_error,
            "log_level": 0,
        }
        if security.ssl_ca_location is not None:
            settings["ssl.ca.location"] = str(security.ssl_ca_location)
        if security.protocol == "SASL_SSL":
            settings.update({"sasl.mechanisms": security.sasl_mechanism,
                             "sasl.username": security.username, "sasl.password": security.password})
        try:
            self._producer: Producer | None = Producer(settings)
        except (KafkaException, ValueError, TypeError):
            raise ProducerSetupError("kafka: producer settings could not be initialized") from None

    @property
    def pending(self) -> int:
        return len(self._pending)

    @property
    def fatal(self) -> bool:
        return self._fatal

    def pending_refs(self) -> tuple[EventRef, ...]:
        return tuple(self._pending.values())

    def send(self, event: Event) -> bool:
        """Return false only when queue space is unavailable."""
        ref = event.ref
        producer = self._producer
        if producer is None or self._fatal:
            self._notices.append(Delivery(ref, Disposition.ABANDONED, "producer_unavailable"))
            return True
        key = ref.event_id if self._key_strategy == "event_id" else ref.source.source_id

        def delivered(error: KafkaError | None, message: Message) -> None:
            if self._pending.pop(ref.event_id, None) is None:
                return
            if error is None:
                self._notices.append(Delivery(ref, Disposition.CONFIRMED, "acknowledged",
                                              message.partition(), message.offset()))
            else:
                self._notices.append(Delivery(ref, Disposition.ABANDONED, _category(error)))
                if error.fatal():
                    self._broker_error(error)

        try:
            producer.produce(self.topic, value=event.value, key=key.encode("utf-8"), on_delivery=delivered)
        except BufferError:
            return False
        except KafkaException as exception:
            error = exception.args[0] if exception.args else None
            if isinstance(error, KafkaError):
                self._notices.append(Delivery(ref, Disposition.ABANDONED, _category(error)))
                if error.fatal():
                    self._broker_error(error)
            else:
                self._notices.append(Delivery(ref, Disposition.ABANDONED, "enqueue_error"))
        else:
            self._pending[ref.event_id] = ref
            self._notices.append(Delivery(ref, Disposition.PENDING, "enqueued"))
        return True

    def poll(self, timeout: float = 0.0) -> list[PublisherNotice]:
        if self._producer is not None:
            self._producer.poll(timeout)
        notices, self._notices = self._notices, []
        return notices

    def _broker_error(self, error: KafkaError) -> None:
        fatal = error.fatal()
        self._fatal |= fatal
        self._notices.append(BrokerIssue(_category(error), fatal))

    def close(self, deadline: float) -> list[PublisherNotice]:
        producer = self._producer
        notices = self.poll()
        if producer is None:
            return notices
        if len(producer):
            producer.purge(in_queue=True, in_flight=True, blocking=False)
            while len(producer) and (remaining := deadline - monotonic()) > 0:
                notices.extend(self.poll(min(0.05, remaining)))
        for ref in self._pending.values():
            notices.append(Delivery(ref, Disposition.ABANDONED, "shutdown_unconfirmed"))
        self._pending.clear()
        if not len(producer) and monotonic() < deadline:
            producer.close()
        self._producer = None
        return notices
