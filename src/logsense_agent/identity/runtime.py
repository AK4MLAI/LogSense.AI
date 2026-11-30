import logging
from collections import Counter
from time import monotonic
from typing import Protocol

from .config import LiveConfig, RuleConfig
from .events import InvalidInput, decode_event, encode_enriched, encode_quarantine, output_key
from .resolver import resolve
from .transport import Deadline, Incoming, TransportError

_LOG = logging.getLogger(__name__)


def _notice(level: int, message: str, *args: object) -> None:
    # Dispositions must be visible even when routine diagnostics are suppressed.
    _LOG.handle(_LOG.makeRecord(_LOG.name, level, __file__, 0, message, args, None))


class Transport(Protocol):
    def receive(self, deadline: float) -> Incoming | None: ...
    def publish(self, incoming: Incoming, topic: str, key: bytes | None, value: bytes,
                deadline: float, limit: Deadline) -> None: ...
    def checkpoint(self, incoming: Incoming, deadline: float, limit: Deadline) -> None: ...
    def service(self, timeout: float) -> None: ...
    def ensure_owned(self, incoming: Incoming) -> None: ...
    def stop_fetching(self) -> None: ...
    def close(self, deadline: float) -> bool: ...


class IdentityStage:
    def __init__(self, config: LiveConfig, rules: RuleConfig, transport: Transport) -> None:
        self.config = config
        self.rules = rules
        self.transport = transport
        self._stop_at: float | None = None
        self._counts: Counter[str] = Counter()

    def request_stop(self) -> None:
        if self._stop_at is None:
            self._stop_at = monotonic()
            self.transport.stop_fetching()

    def _stop_limit(self) -> float:
        if self._stop_at is None:
            return float("inf")
        return self._stop_at + self.config.shutdown_timeout_ms / 1000

    def _work_limit(self) -> float:
        return self._stop_limit() - 0.15

    def run(self) -> int:
        incoming: Incoming | None = None
        status = 0
        next_report = monotonic() + 5.0
        _LOG.info("identity_started input=%s output=%s", self.config.input_topic, self.config.output_topic)
        try:
            while self._stop_at is None:
                if monotonic() >= next_report:
                    self._report("identity_status")
                    next_report = monotonic() + 5.0
                incoming = self.transport.receive(monotonic() + self.config.checkpoint_timeout_ms / 1000)
                if incoming is not None:
                    self._counts["received"] += 1
                    self._handle(incoming)
                    incoming = None
        except TransportError as error:
            self._counts["failed"] += 1
            _notice(logging.ERROR,
                    "identity_failure stage=%s category=%s topic=%s partition=%s offset=%s disposition=unconfirmed",
                    error.stage, error.reason, incoming.topic if incoming else self.config.input_topic,
                    incoming.partition if incoming else "-", incoming.offset if incoming else "-")
            status = 1
        finally:
            self.request_stop()
            if not self.transport.close(self._stop_limit()):
                self._counts["failed"] += 1
                _notice(logging.ERROR, "identity_failure stage=shutdown category=cleanup_unconfirmed")
                status = 1
            self._report("identity_stopped")
        return status

    def _report(self, label: str) -> None:
        _LOG.info("%s received=%d resolved=%d partial=%d unknown=%d conflict=%d invalid=%d failed=%d "
                  "published=%d quarantined=%d", label,
                  *(self._counts[name] for name in ("received", "resolved", "partial", "unknown", "conflict",
                                                     "invalid", "failed", "published", "quarantined")))

    def _handle(self, incoming: Incoming) -> None:
        try:
            event = decode_event(incoming.value)
        except InvalidInput as error:
            self._counts["invalid"] += 1
            error_topic = self.config.error_topic
            _notice(logging.WARNING, "invalid_input topic=%s partition=%d offset=%d reason=%s disposition=%s",
                    incoming.topic, incoming.partition, incoming.offset, error,
                    "quarantine_pending" if error_topic is not None else "skipped")
            if error_topic is not None:
                payload = encode_quarantine(incoming.value, str(error), incoming.topic,
                                            incoming.partition, incoming.offset)
                self._deliver(incoming, error_topic, incoming.key, payload)
                self._counts["quarantined"] += 1
        else:
            identity = resolve(event, self.rules)
            self._counts[identity["identity_status"]] += 1
            try:
                payload = encode_enriched(event, dict(identity))
            except (TypeError, ValueError, RecursionError, OverflowError):
                raise TransportError("serialization", "enrichment_encoding_failed") from None
            self._deliver(incoming, self.config.output_topic, output_key(event, incoming.key), payload)
            self._counts["published"] += 1
        self.transport.checkpoint(incoming, monotonic() + self.config.checkpoint_timeout_ms / 1000, self._work_limit)

    def _deliver(self, incoming: Incoming, topic: str, key: bytes | None, payload: bytes) -> None:
        for attempt in range(self.config.retry_attempts + 1):
            try:
                self.transport.publish(incoming, topic, key, payload,
                                       monotonic() + self.config.delivery_timeout_ms / 1000, self._work_limit)
                return
            except TransportError as error:
                if not error.retryable or attempt == self.config.retry_attempts:
                    raise
                _LOG.warning("identity_retry stage=%s category=%s topic=%s partition=%d offset=%d attempt=%d",
                             error.stage, error.reason, incoming.topic, incoming.partition, incoming.offset, attempt + 1)
                end = monotonic() + self.config.retry_backoff_ms / 1000
                while (remaining := min(end, self._work_limit()) - monotonic()) > 0:
                    self.transport.service(min(0.05, remaining))
                    self.transport.ensure_owned(incoming)
