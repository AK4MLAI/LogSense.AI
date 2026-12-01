import logging
from collections import Counter
from collections.abc import Callable
from threading import Event, Lock
from time import monotonic, time_ns
from uuid import uuid4

from ..event_codec import InvalidInput, encode_quarantine
from ..identity.transport import Incoming, KafkaTransport, TransportError
from ..stream_config import LiveConfig
from .projection import project
from .status import Sample
from .store import ResultStore, StorageError

_LOG = logging.getLogger(__name__)


def wall_clock() -> int:
    return time_ns() // 1000


class Intake:
    def __init__(self, config: LiveConfig, store: ResultStore, generation: str, retention: dict[str, int],
                 *, clock: Callable[[], int] = wall_clock,
                 policy: Callable[[int], dict[str, int]] | None = None,
                 disk_budget: int | None = None) -> None:
        self.config = config
        self.store = store
        self.generation = generation
        self.retention = retention
        self.clock = clock
        self._policy = retention if policy is None else policy
        self._disk_budget = disk_budget
        self._stopping = Event()
        self._lock = Lock()
        self._confirmed: dict[int, int] = {}
        self._high: dict[int, int] = {}
        self._counts: Counter[str] = Counter()
        self._last_success: int | None = None
        self._stop_at = float("inf")
        self._closed = Event()
        self._instance = uuid4().hex
        self._latest: Sample | None = None
        self._previous: Sample | None = None
        self._health_failure: tuple[str, str] | None = None
        self.failure: tuple[str, str] | None = None

    @property
    def confirmed(self) -> dict[int, int]:
        with self._lock:
            return dict(self._confirmed)

    def measurements(self) -> tuple[dict[str, int], dict[int, int], dict[int, int], int | None]:
        with self._lock:
            return dict(self._counts), dict(self._confirmed), dict(self._high), self._last_success

    def health(self) -> tuple[Sample | None, Sample | None, tuple[str, str] | None, str]:
        with self._lock:
            phase = "stopped" if self._closed.is_set() else "draining" if self._stopping.is_set() else "running"
            return self._latest, self._previous, self.failure or self._health_failure, phase

    def _sample(self, transport: KafkaTransport) -> None:
        try:
            watermarks = transport.watermarks(monotonic() + 1.0)
        except TransportError as error:
            with self._lock:
                self._health_failure = error.stage, error.reason
            _LOG.warning("operator_failure stage=diagnostics category=%s", error.reason)
            return
        with self._lock:
            confirmed = {partition: self._confirmed[partition] for partition in watermarks if partition in self._confirmed}
            if not watermarks or confirmed.keys() != watermarks.keys():
                self._health_failure = ("kafka", "intake_uninitialized")
                return
            self._health_failure = None
            self._high = watermarks
            self._previous, self._latest = self._latest, Sample(
                self.clock(), self._instance, dict(self._counts), confirmed, watermarks, self._last_success,
            )

    def request_stop(self) -> None:
        with self._lock:
            if not self._stopping.is_set():
                self._stop_at = monotonic() + self.config.shutdown_timeout_ms / 1000
                self._stopping.set()

    def _limit(self) -> float:
        return self._stop_at - 0.15

    def _increment(self, name: str) -> None:
        with self._lock:
            self._counts[name] += 1

    def _observe_commit(self, partition: int, offset: int) -> None:
        with self._lock:
            self._confirmed[partition] = offset

    def _position(self, partition: int, broker: int, low: int, high: int) -> int:
        try:
            local = self.store.position(self.generation, partition)
            gap: tuple[int, int, str] | None = None
            if local is None:
                if low <= broker <= high:
                    raise TransportError("assignment", "checkpoint_ahead_of_storage")
                initial = high if self.config.start_from == "end" else low
                if initial > low:
                    gap = (low, initial, "intentional_start_at_end")
            elif low <= broker <= high:
                if broker > local or local > high:
                    raise TransportError("assignment", "checkpoint_ahead_of_storage")
                initial = broker
            elif local > high:
                raise TransportError("assignment", "source_generation_mismatch")
            else:
                initial = max(low, local)
                if local < low:
                    gap = (local, low, "source_history_expired")
            self.store.baseline(self.generation, partition, initial, gap=gap, now=self.clock(),
                                retention_seconds=self.retention["operational"])
        except StorageError as error:
            raise TransportError("storage", error.code) from None
        if gap:
            _LOG.warning("operator_coverage_gap partition=%d first=%d last=%d reason=%s", partition, *gap)
        with self._lock:
            self._high[partition] = high
        return initial

    def _report_failure(self, stage: str, code: str) -> None:
        with self._lock:
            self.failure = stage, code
            self._counts["failures"] += 1
            self._counts[f"{stage}_failures"] += 1
        _LOG.error("operator_failure stage=%s category=%s disposition=unconfirmed", stage, code)
        try:
            if self._disk_budget is None or self.store.footprint() < self._disk_budget:
                self.store.record_failure(stage, code, self.clock(), self.retention["operational"])
        except StorageError as error:
            _LOG.warning("operator_failure stage=operational_record category=%s", error.code)

    def _quarantine(self, transport: KafkaTransport, incoming: Incoming, reason: str) -> str:
        _LOG.warning("operator_invalid_input partition=%d offset=%d reason=%s", incoming.partition, incoming.offset, reason)
        self._increment("invalid")
        if not (topic := self.config.error_topic):
            return "skip"
        payload = encode_quarantine(incoming.value, reason, incoming.topic, incoming.partition, incoming.offset)
        for attempt in range(self.config.retry_attempts + 1):
            try:
                transport.publish(incoming, topic, incoming.key, payload,
                                  monotonic() + self.config.delivery_timeout_ms / 1000, self._limit)
                self._increment("quarantined")
                return "quarantine"
            except TransportError as error:
                if not error.retryable or attempt == self.config.retry_attempts:
                    raise
                retry_until = min(self._limit(), monotonic() + self.config.retry_backoff_ms / 1000)
                while (duration := retry_until - monotonic()) > 0:
                    transport.service(min(duration, 0.05))
        raise TransportError("delivery", "unconfirmed_quarantine")

    def _handle(self, transport: KafkaTransport, incoming: Incoming) -> None:
        transport.ensure_owned(incoming)
        self._increment("received")
        local = self.store.position(self.generation, incoming.partition)
        if local is None:
            raise TransportError("assignment", "uninitialized_partition")
        if incoming.offset >= local:
            now = self.clock()
            if self._disk_budget is not None and self.store.footprint() >= self._disk_budget:
                self.store.cleanup(now)
                self.store.database.checkpoint()
                if self.store.footprint() >= self._disk_budget:
                    raise StorageError("disk_budget_exceeded")
            try:
                event = project(incoming.value, self.generation, now)
            except InvalidInput as error:
                disposition = self._quarantine(transport, incoming, str(error))
                event = None
            else:
                disposition = "projected"
                for name in event.optional_invalid:
                    self._increment("optional_invalid")
                    _LOG.warning("operator_optional_result_omitted block=%s partition=%d offset=%d",
                                 name, incoming.partition, incoming.offset)
            transport.ensure_owned(incoming)
            self.store.finalize(self.generation, incoming.partition, incoming.offset, event, now, self._policy,
                                disposition=disposition)
            self._increment("completed")
            if event is not None:
                self._increment("projected")
        transport.checkpoint(incoming, monotonic() + self.config.checkpoint_timeout_ms / 1000, self._limit)
        self._increment("checkpointed")
        with self._lock:
            self._last_success = self.clock()

    def run(self) -> int:
        transport: KafkaTransport | None = None
        try:
            if not self._stopping.is_set():
                transport = KafkaTransport(self.config, stage="operator", position_resolver=self._position,
                                           checkpoint_observer=self._observe_commit)
                next_maintenance = monotonic() + 5.0
                next_sample = monotonic()
                while not self._stopping.is_set():
                    incoming = transport.receive(monotonic() + self.config.checkpoint_timeout_ms / 1000)
                    if incoming is not None and not self._stopping.is_set():
                        self._handle(transport, incoming)
                    if monotonic() >= next_sample and not self._stopping.is_set():
                        self._sample(transport)
                        next_sample = monotonic() + 5.0
                    if monotonic() >= next_maintenance:
                        self.store.cleanup(self.clock())
                        self.store.database.checkpoint()
                        next_maintenance = monotonic() + 5.0
        except TransportError as error:
            self._report_failure(error.stage, error.reason)
        except StorageError as error:
            self._report_failure("storage", error.code)
        finally:
            self.request_stop()
            if transport is not None:
                transport.stop_fetching()
                if not transport.close(self._stop_at):
                    self._report_failure("shutdown", "cleanup_unconfirmed")
            self._closed.set()
        return int(self.failure is not None)
