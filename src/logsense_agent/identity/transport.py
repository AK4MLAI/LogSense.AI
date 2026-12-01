import logging
from collections.abc import Callable
from dataclasses import dataclass
from threading import Thread
from time import monotonic, sleep

from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Message,
    Producer,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient

from ..stream_config import LiveConfig

_LOG = logging.getLogger(__name__)
_POLL = 0.05
type Deadline = Callable[[], float]
type PositionResolver = Callable[[int, int, int, int], int]
type CheckpointObserver = Callable[[int, int], None]


@dataclass(frozen=True)
class Incoming:
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes | None
    generation: int


class TransportError(Exception):
    def __init__(self, stage: str, reason: str, *, retryable: bool = False) -> None:
        super().__init__(reason)
        self.stage = stage
        self.reason = reason
        self.retryable = retryable


def _reason(error: KafkaError) -> str:
    return error.name() or "kafka_error"


def _delivery_error(error: KafkaError) -> TransportError:
    retryable = not error.fatal() and (
        error.retriable() or error.code() in (KafkaError._TIMED_OUT, KafkaError._MSG_TIMED_OUT, KafkaError._TRANSPORT)
    )
    return TransportError("delivery", _reason(error), retryable=retryable)


def _client_config(config: LiveConfig) -> dict[str, object]:
    security = config.security
    settings: dict[str, object] = {
        "bootstrap.servers": ",".join(config.servers), "security.protocol": security.protocol,
        "allow.auto.create.topics": False, "log_level": 0,
    }
    if security.ssl_ca_location is not None:
        settings["ssl.ca.location"] = str(security.ssl_ca_location)
    if security.protocol == "SASL_SSL":
        settings.update({"sasl.mechanisms": security.sasl_mechanism,
                         "sasl.username": security.username, "sasl.password": security.password})
    return settings


def check_live_topics(config: LiveConfig, *, publishes_results: bool) -> None:
    required = {config.input_topic}
    if publishes_results:
        required.add(config.output_topic)
    if config.error_topic:
        required.add(config.error_topic)
    try:
        client = AdminClient(_client_config(config))
        topics = client.list_topics(timeout=2.0).topics
    except (KafkaException, ValueError, TypeError):
        raise TransportError("kafka", "metadata_unavailable") from None
    if any((topic := topics.get(name)) is None or topic.error is not None or not topic.partitions
           or any(partition.leader < 0 for partition in topic.partitions.values()) for name in required):
        raise TransportError("kafka", "required_topic_unavailable")


class KafkaTransport:
    def __init__(self, config: LiveConfig, *, stage: str = "identity",
                 position_resolver: PositionResolver | None = None,
                 checkpoint_observer: CheckpointObserver | None = None) -> None:
        self.config = config
        self._stage = stage
        self._position_resolver = position_resolver
        self._checkpoint_observer = checkpoint_observer
        self._generation = 0
        self._owners: dict[int, TopicPartition] = {}
        self._baseline: list[TopicPartition] = []
        self._deferred: dict[int, int] = {}
        self._busy = False
        self._stopping = False
        self._problem: TransportError | None = None
        self._reported_client_errors: set[tuple[str, int]] = set()
        self._commit_result: tuple[KafkaError | None, list[TopicPartition]] | None = None
        self._commit_active = False
        common = _client_config(config)
        try:
            self._producer = Producer({
                **common, "acks": "all", "enable.idempotence": True,
                "message.timeout.ms": config.delivery_timeout_ms,
                "message.max.bytes": 4 * 1024 * 1024,
                "error_cb": lambda error: self._client_error("producer", error),
            })
            self._consumer = Consumer({
                **common, "group.id": config.group, "group.protocol": "classic",
                "enable.auto.commit": False, "enable.auto.offset.store": False,
                "auto.offset.reset": "error", "max.poll.interval.ms": 300_000,
                "queued.min.messages": 1, "queued.max.messages.kbytes": 4096,
                "on_commit": self._on_commit,
                "error_cb": lambda error: self._client_error("consumer", error),
            })
            self._consumer.subscribe([config.input_topic], on_assign=self._on_assign,
                                     on_revoke=self._on_revoke, on_lost=self._on_revoke)
        except (KafkaException, ValueError, TypeError):
            raise TransportError("startup", "kafka_initialization_failed") from None

    def _client_error(self, stage: str, error: KafkaError) -> None:
        if error.fatal():
            self._problem = TransportError(stage, _reason(error))
        elif (key := (stage, error.code())) not in self._reported_client_errors:
            self._reported_client_errors.add(key)
            _LOG.warning("%s_client_error stage=%s category=%s", self._stage, stage, _reason(error))

    def _on_assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        self._generation += 1
        if self._stopping or self._problem is not None:
            return
        deadline = monotonic() + min(self.config.checkpoint_timeout_ms, self.config.shutdown_timeout_ms - 150) / 1000
        try:
            committed = consumer.committed(partitions, timeout=self._remaining(deadline, "assignment"))
            if {entry.partition for entry in committed} != {entry.partition for entry in partitions}:
                raise TransportError("assignment", "incomplete_saved_offsets")
            for entry in committed:
                if entry.error is not None:
                    raise TransportError("assignment", _reason(entry.error))
                low, high = self._assignment_watermarks(consumer, entry, deadline)
                initial = entry.offset
                if self._position_resolver is not None:
                    initial = self._position_resolver(entry.partition, initial, low, high)
                    if not low <= initial <= high:
                        raise TransportError("assignment", "invalid_local_position")
                elif not low <= initial <= high:
                    initial = high if self.config.start_from == "end" else low
                if initial != entry.offset:
                    self._baseline.append(TopicPartition(entry.topic, entry.partition, initial))
                    _LOG.info("%s_position_reset topic=%s partition=%d offset=%d reason=%s",
                              self._stage, entry.topic, entry.partition, initial,
                              "missing" if entry.offset < 0 else "out_of_range")
                self._owners[entry.partition] = TopicPartition(entry.topic, entry.partition, initial)
            consumer.assign(list(self._owners.values()))
            if self._checkpoint_observer is not None:
                reset = {part.partition for part in self._baseline}
                for part in self._owners.values():
                    if part.partition not in reset:
                        self._checkpoint_observer(part.partition, part.offset)
            if self._stopping:
                return None
            if self._baseline:
                consumer.pause(list(self._owners.values()))
        except KafkaException as error:
            kafka_error = error.args[0] if error.args else None
            reason = (_reason(kafka_error) if self._position_resolver is not None
                      and isinstance(kafka_error, KafkaError) else "assignment_lookup_failed")
            self._problem = TransportError("assignment", reason)
        except TransportError as error:
            self._problem = error

    def _assignment_watermarks(self, consumer: Consumer, entry: TopicPartition, deadline: float) -> tuple[int, int]:
        while True:
            try:
                return consumer.get_watermark_offsets(entry, timeout=self._remaining(deadline, "assignment"),
                                                      cached=False)
            except KafkaException as error:
                kafka = error.args[0] if error.args else None
                if (self._position_resolver is None or not isinstance(kafka, KafkaError)
                        or kafka.code() not in (KafkaError.NOT_LEADER_FOR_PARTITION, KafkaError.LEADER_NOT_AVAILABLE)):
                    raise
                sleep(min(_POLL, self._remaining(deadline, "assignment")))

    def _on_revoke(self, _consumer: Consumer, _partitions: list[TopicPartition]) -> None:
        self._generation += 1
        self._owners.clear()
        self._baseline.clear()
        self._deferred.clear()
        if self._busy or self._commit_active:
            self._problem = TransportError("assignment", "ownership_lost")

    def _on_commit(self, error: KafkaError | None, partitions: list[TopicPartition]) -> None:
        if self._commit_active:
            self._commit_result = error, partitions

    @staticmethod
    def _remaining(deadline: float, stage: str) -> float:
        remaining = deadline - monotonic()
        if remaining <= 0:
            raise TransportError(stage, "confirmation_timeout")
        return remaining

    def _poll(self, timeout: float) -> Message | None:
        try:
            message = self._consumer.poll(timeout)
            self._producer.poll(0)
        except KafkaException:
            raise TransportError("transport", "kafka_poll_failed") from None
        if self._problem is not None:
            raise self._problem
        if message is not None and (error := message.error()) is not None:
            if error.code() == KafkaError._PARTITION_EOF:
                return None
            raise TransportError("consume", _reason(error))
        if message is not None:
            self._reported_client_errors = {key for key in self._reported_client_errors if key[0] != "consumer"}
        return message

    def service(self, timeout: float) -> None:
        message = self._poll(timeout)
        if message is not None:
            part = message.partition()
            offset = message.offset()
            if part is not None and offset is not None and part in self._owners:
                self._deferred[part] = min(self._deferred.get(part, offset), offset)

    def _resume(self) -> None:
        try:
            for part, offset in self._deferred.items():
                self._consumer.seek(TopicPartition(self.config.input_topic, part, offset))
            self._deferred.clear()
            self._consumer.resume(list(self._owners.values()))
        except KafkaException:
            raise TransportError("consume", "resume_failed") from None

    def receive(self, deadline: float) -> Incoming | None:
        if self._stopping:
            return None
        message = self._poll(_POLL)
        if self._baseline:
            if message is not None and (part := message.partition()) in self._owners:
                offset = message.offset()
                if offset is not None:
                    self._deferred[part] = offset
            generation = self._generation
            self._checkpoint(list(self._baseline), generation, deadline, self._assignment_limit)
            self._baseline.clear()
            if not self._stopping:
                self._resume()
            return None
        if message is None or self._stopping:
            return None
        topic, part, offset = message.topic(), message.partition(), message.offset()
        if topic is None or part is None or offset is None or part not in self._owners:
            raise TransportError("consume", "unexpected_partition")
        try:
            self._consumer.pause(list(self._owners.values()))
        except KafkaException:
            raise TransportError("consume", "pause_failed") from None
        self._busy = True
        return Incoming(topic, part, offset, message.key(), message.value(), self._generation)

    def ensure_owned(self, incoming: Incoming) -> None:
        if incoming.generation != self._generation or incoming.partition not in self._owners:
            raise TransportError("assignment", "ownership_lost")

    def watermarks(self, deadline: float) -> dict[int, int]:
        try:
            return {partition.partition: self._consumer.get_watermark_offsets(
                partition, timeout=self._remaining(deadline, "diagnostics"), cached=False,
            )[1] for partition in self._owners.values()}
        except KafkaException:
            raise TransportError("kafka", "watermarks_unavailable") from None

    def _assignment_limit(self) -> float:
        return monotonic() if self._stopping else float("inf")

    def publish(self, incoming: Incoming, topic: str, key: bytes | None, value: bytes, deadline: float,
                limit: Deadline) -> None:
        outcomes: list[KafkaError | None] = []

        def delivered(error: KafkaError | None, _message: Message) -> None:
            outcomes.append(error)

        while True:
            self.ensure_owned(incoming)
            budget = min(deadline, limit())
            remaining = self._remaining(budget, "delivery")
            try:
                self._producer.produce(topic, key=key, value=value, on_delivery=delivered)
                break
            except BufferError:
                self.service(min(_POLL, remaining))
            except KafkaException as error:
                kafka = error.args[0] if error.args else None
                raise (_delivery_error(kafka) if isinstance(kafka, KafkaError)
                       else TransportError("delivery", "enqueue_failed")) from None
        while not outcomes:
            budget = min(deadline, limit())
            self.service(min(_POLL, self._remaining(budget, "delivery")))
            self.ensure_owned(incoming)
        if outcomes[0] is not None:
            raise _delivery_error(outcomes[0])
        self._reported_client_errors = {key for key in self._reported_client_errors if key[0] != "producer"}

    def _checkpoint(self, offsets: list[TopicPartition], generation: int, deadline: float, limit: Deadline) -> None:
        expected = {(entry.topic, entry.partition): entry.offset for entry in offsets}
        if generation != self._generation or self._commit_active:
            raise TransportError("checkpoint", "stale_checkpoint")
        self._commit_active = True
        self._commit_result = None
        try:
            self._remaining(min(deadline, limit()), "checkpoint")
            self._consumer.commit(offsets=offsets, asynchronous=True)
            while self._commit_result is None:
                budget = min(deadline, limit())
                self.service(min(_POLL, self._remaining(budget, "checkpoint")))
                if generation != self._generation:
                    raise TransportError("checkpoint", "stale_checkpoint")
            error, confirmed = self._commit_result
            if error is not None:
                raise TransportError("checkpoint", _reason(error))
            if (any(entry.error is not None for entry in confirmed) or
                    {(entry.topic, entry.partition): entry.offset for entry in confirmed} != expected):
                raise TransportError("checkpoint", "incomplete_checkpoint")
            if self._checkpoint_observer is not None:
                for entry in confirmed:
                    self._checkpoint_observer(entry.partition, entry.offset)
        except KafkaException:
            raise TransportError("checkpoint", "checkpoint_failed") from None
        finally:
            self._commit_active = False

    def checkpoint(self, incoming: Incoming, deadline: float, limit: Deadline) -> None:
        self.ensure_owned(incoming)
        self._checkpoint([TopicPartition(incoming.topic, incoming.partition, incoming.offset + 1)],
                         incoming.generation, deadline, limit)
        self._busy = False
        if not self._stopping:
            self._resume()

    def stop_fetching(self) -> None:
        self._stopping = True

    def close(self, deadline: float) -> bool:
        self._stopping = True
        complete = False

        def close_clients() -> None:
            nonlocal complete
            producer_closed = False
            try:
                if len(self._producer):
                    self._producer.purge(in_queue=True, in_flight=True, blocking=False)
                    self._producer.flush(max(0.0, deadline - monotonic()))
                if not len(self._producer):
                    self._producer.close()
                    producer_closed = True
            except KafkaException:
                _LOG.debug("%s_cleanup category=producer_close_failed", self._stage)
            try:
                self._consumer.close()
                complete = producer_closed
            except KafkaException:
                _LOG.debug("%s_cleanup category=consumer_close_failed", self._stage)

        worker = Thread(target=close_clients, daemon=True)
        worker.start()
        worker.join(max(0.0, deadline - monotonic()))
        return not worker.is_alive() and complete
