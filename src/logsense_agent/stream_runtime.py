import json
import logging
import sys
from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from queue import Empty, Full, Queue
from threading import Event, Thread
from time import monotonic, time_ns
from typing import Protocol
from uuid import uuid4

from .event_codec import (
    InvalidInput,
    JsonObject,
    encode_enriched,
    encode_quarantine,
    output_key,
)
from .identity.transport import Deadline, Incoming, TransportError
from .stream_config import LiveConfig

type Decoder = Callable[[bytes | None], JsonObject]
type Interpreter = Callable[[JsonObject], StreamDecision]
_TRANSPORT_FAILURES = ("delivery", "checkpoint", "consume", "shutdown")


class StageReport:
    """Keep deployment telemetry outside the analysis worker's delivery path."""

    def __init__(self, path: Path, logger: logging.Logger, limits: Mapping[str, int],
                 revision: str | None = None) -> None:
        self._path = path
        self._temporary = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
        self._logger = logger
        self._limits = dict(limits)
        self._revision = revision
        self._queue: Queue[dict[str, object]] = Queue(maxsize=1)
        self._done = Event()
        self._worker = Thread(target=self._publish, name="stage-reports", daemon=True)
        self._worker.start()

    def submit(self, state: str, counts: Mapping[str, int], last_success: int | None) -> None:
        payload = {"observed": time_ns() // 1000, "state": state, "counts": {**counts, **self._limits},
                   "last_success": last_success, "active_revision": self._revision}
        try:
            self._queue.put_nowait(payload)
        except Full:
            try:
                self._queue.get_nowait()
            except Empty:
                pass
            self._queue.put_nowait(payload)

    def _publish(self) -> None:
        while not self._done.is_set() or not self._queue.empty():
            try:
                report = self._queue.get(timeout=0.05)
            except Empty:
                continue
            try:
                self._temporary.write_text(json.dumps(report, separators=(",", ":")), encoding="utf-8")
                self._temporary.replace(self._path)
            except OSError:
                self._logger.warning("stage_report_failure category=write_unavailable")
        try:
            self._temporary.unlink(missing_ok=True)
        except OSError:
            self._logger.warning("stage_report_failure category=cleanup_unavailable")

    def close(self) -> None:
        self._done.set()
        self._worker.join(0.1)


@dataclass(frozen=True)
class StreamDecision:
    result: JsonObject
    status: str
    extraction_issues: int = 0


def preview_events(path: Path, addition: str, decode: Decoder, interpret: Interpreter) -> int:
    rejected = False
    try:
        with path.open("rb") as stream:
            for number, line in enumerate(stream, start=1):
                try:
                    event = decode(line)
                except InvalidInput as error:
                    print(f"invalid_input line={number} reason={error}", file=sys.stderr)
                    rejected = True
                    continue
                wire = encode_enriched(event, addition, interpret(event).result)
                sys.stdout.buffer.write(wire + b"\n")
        sys.stdout.buffer.flush()
    except (OSError, ValueError, TypeError, RecursionError, OverflowError):
        print(f"{addition}_failure stage=preview category=read_or_write_failed", file=sys.stderr)
        return 1
    return int(rejected)


class Transport(Protocol):
    def receive(self, deadline: float) -> Incoming | None: ...
    def publish(self, incoming: Incoming, topic: str, key: bytes | None, value: bytes,
                deadline: float, limit: Deadline) -> None: ...
    def checkpoint(self, incoming: Incoming, deadline: float, limit: Deadline) -> None: ...
    def service(self, timeout: float) -> None: ...
    def ensure_owned(self, incoming: Incoming) -> None: ...
    def stop_fetching(self) -> None: ...
    def close(self, deadline: float) -> bool: ...


class StreamStage:
    def __init__(self, config: LiveConfig, transport: Transport, *, addition: str,
                 decode: Decoder, interpret: Interpreter, statuses: tuple[str, ...],
                 logger: logging.Logger, report_extraction_issues: bool = False,
                 report_details: Callable[[], Mapping[str, int]] | None = None,
                 stage_report: StageReport | None = None) -> None:
        self.config = config
        self.transport = transport
        self._addition = addition
        self._decode = decode
        self._interpret = interpret
        self._statuses = statuses
        self._logger = logger
        self._report_extraction_issues = report_extraction_issues
        self._report_details = report_details
        self._stage_report = stage_report
        self._last_success: int | None = None
        self._stop_at: float | None = None
        self._counts: Counter[str] = Counter()

    def _notice(self, level: int, message: str, *args: object) -> None:
        # Dispositions must be visible even when routine diagnostics are suppressed.
        self._logger.handle(self._logger.makeRecord(self._logger.name, level, __file__, 0, message, args, None))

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
        self._logger.info("%s_started input=%s output=%s", self._addition,
                          self.config.input_topic, self.config.output_topic)
        try:
            while self._stop_at is None:
                if monotonic() >= next_report:
                    self._report("status")
                    next_report = monotonic() + 5.0
                incoming = self.transport.receive(monotonic() + self.config.checkpoint_timeout_ms / 1000)
                if incoming is not None:
                    self._counts["received"] += 1
                    self._handle(incoming)
                    incoming = None
        except TransportError as error:
            self._counts["failed"] += 1
            if self._report_details is not None and error.stage in _TRANSPORT_FAILURES:
                self._counts[f"{error.stage}_failed"] += 1
            self._notice(logging.ERROR,
                         "%s_failure stage=%s category=%s topic=%s partition=%s offset=%s disposition=unconfirmed",
                         self._addition, error.stage, error.reason,
                         incoming.topic if incoming else self.config.input_topic,
                         incoming.partition if incoming else "-", incoming.offset if incoming else "-")
            status = 1
        finally:
            self.request_stop()
            if not self.transport.close(self._stop_limit()):
                self._counts["failed"] += 1
                if self._report_details is not None:
                    self._counts["shutdown_failed"] += 1
                self._notice(logging.ERROR, "%s_failure stage=shutdown category=cleanup_unconfirmed", self._addition)
                status = 1
            self._report("stopped")
        return status

    def _report(self, label: str) -> None:
        fields = ("received", *self._statuses)
        if self._report_extraction_issues:
            fields += ("extraction_issues",)
        fields += ("invalid", "failed", "published", "quarantined")
        if self._report_details is not None:
            fields += tuple(f"{stage}_failed" for stage in _TRANSPORT_FAILURES)
        counts = {name: self._counts[name] for name in fields}
        if self._report_details is not None:
            counts.update(self._report_details())
        self._logger.info("%s_%s %s", self._addition, label,
                          " ".join(f"{name}={count}" for name, count in counts.items()))
        if self._stage_report is not None:
            self._stage_report.submit("stopped" if label == "stopped" else "running", counts, self._last_success)

    def _handle(self, incoming: Incoming) -> None:
        try:
            event = self._decode(incoming.value)
        except InvalidInput as error:
            self._counts["invalid"] += 1
            error_topic = self.config.error_topic
            self._notice(logging.WARNING, "invalid_input topic=%s partition=%d offset=%d reason=%s disposition=%s",
                         incoming.topic, incoming.partition, incoming.offset, error,
                         "quarantine_pending" if error_topic is not None else "skipped")
            if error_topic is not None:
                payload = encode_quarantine(incoming.value, str(error), incoming.topic,
                                            incoming.partition, incoming.offset)
                self._deliver(incoming, error_topic, incoming.key, payload)
                self._counts["quarantined"] += 1
        else:
            decision = self._interpret(event)
            self._counts[decision.status] += 1
            self._counts["extraction_issues"] += decision.extraction_issues
            try:
                payload = encode_enriched(event, self._addition, decision.result)
            except (TypeError, ValueError, RecursionError, OverflowError):
                raise TransportError("serialization", "enrichment_encoding_failed") from None
            self._deliver(incoming, self.config.output_topic, output_key(event, incoming.key), payload)
            self._counts["published"] += 1
        self.transport.checkpoint(incoming, monotonic() + self.config.checkpoint_timeout_ms / 1000, self._work_limit)
        if self._stage_report is not None:
            self._last_success = time_ns() // 1000

    def _deliver(self, incoming: Incoming, topic: str, key: bytes | None, payload: bytes) -> None:
        for attempt in range(self.config.retry_attempts + 1):
            try:
                self.transport.publish(incoming, topic, key, payload,
                                       monotonic() + self.config.delivery_timeout_ms / 1000, self._work_limit)
                return
            except TransportError as error:
                if not error.retryable or attempt == self.config.retry_attempts:
                    raise
                self._logger.warning("%s_retry stage=%s category=%s topic=%s partition=%d offset=%d attempt=%d",
                                     self._addition, error.stage, error.reason,
                                     incoming.topic, incoming.partition, incoming.offset, attempt + 1)
                end = monotonic() + self.config.retry_backoff_ms / 1000
                while (remaining := min(end, self._work_limit()) - monotonic()) > 0:
                    self.transport.service(min(0.05, remaining))
                    self.transport.ensure_owned(incoming)
