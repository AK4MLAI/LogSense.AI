import logging
from collections import Counter, deque
from collections.abc import Iterator
from dataclasses import dataclass
from time import monotonic
from typing import Protocol

from .assembly import Assembler, AssemblyItem
from .events import Event, EventRef, SerializationError, build_event
from .parsers.base import ParseResult, Parser, ParseStatus
from .publisher import BrokerIssue, PublisherNotice
from .records import Disposition, Issue, RawRecord
from .sources.base import SourceAdapter, SourceError

_LOG = logging.getLogger(__name__)
_POLL_SECONDS = 0.05
_STATUS_SECONDS = 5.0
_DELIVERY_GRACE = 5.0
_SHUTDOWN_DEADLINE = 10.0


class Publisher(Protocol):
    @property
    def topic(self) -> str: ...

    @property
    def pending(self) -> int: ...

    def send(self, event: Event) -> bool: ...

    def poll(self, timeout: float = 0.0) -> list[PublisherNotice]: ...

    def pending_refs(self) -> tuple[EventRef, ...]: ...

    def close(self, deadline: float) -> list[PublisherNotice]: ...


@dataclass
class Input:
    adapter: SourceAdapter
    assembler: Assembler
    parser: Parser | None = None
    next_read: float = 0.0
    items: Iterator[AssemblyItem] | None = None
    problem: str | None = None
    active: bool = False
    read: int = 0
    confirmed: int = 0
    abandoned: int = 0
    unfinalized: bool = False


@dataclass(frozen=True)
class RunResult:
    fatal: bool
    abandoned: int
    unfinalized_sources: int


class Agent:
    def __init__(self, sources: list[Input], publisher: Publisher) -> None:
        self._sources = {source.adapter.source.source_id: source for source in sources}
        self._schedule = deque(sources)
        self._publisher = publisher
        self._staged: Event | None = None
        self._queue_full = False
        self._stop_at: float | None = None
        self._fatal = False
        self._broker_problems: set[str] = set()

    def request_stop(self) -> None:
        if self._stop_at is None:
            self._stop_at = monotonic()

    def run(self) -> RunResult:
        _LOG.info("agent_start topic=%s sources=%d", self._publisher.topic, len(self._sources))
        next_status = monotonic() + _STATUS_SECONDS
        try:
            while self._stop_at is None:
                self._poll()
                if self._stop_at is not None:
                    break
                now = monotonic()
                if now >= next_status:
                    self._status("agent_status")
                    next_status = now + _STATUS_SECONDS
                if not self._send_staged():
                    self._poll(_POLL_SECONDS)
                    continue
                worked = False
                for _ in range(len(self._schedule)):
                    if self._stop_at is not None or self._staged is not None:
                        break
                    source = self._schedule[0]
                    self._schedule.rotate(-1)
                    worked = self._step(source, now) or worked
                if not worked and self._stop_at is None:
                    timeout = min(state.next_read for state in self._sources.values()) - monotonic()
                    self._poll(max(0.0, min(_POLL_SECONDS, timeout)))
        finally:
            self.request_stop()
            self._shutdown()
        return RunResult(self._fatal, sum(state.abandoned for state in self._sources.values()),
                         sum(state.unfinalized for state in self._sources.values()))

    def _step(self, state: Input, now: float) -> bool:
        if state.items is not None:
            item = next(state.items, None)
            if item is not None:
                self._process(state, item)
                return True
            state.items = None
        if now < state.next_read or self._stop_at is not None:
            return False
        source = state.adapter.source
        try:
            reading = state.adapter.read()
        except SourceError as error:
            if state.problem != error.category:
                _LOG.warning("source_waiting stage=source category=%s source=%s disposition=%s",
                             error.category, source.source_id,
                             "restart_required" if error.category == "file_changed_restart_required" else "retrying")
            state.problem = error.category
            state.active = False
            state.next_read = now + state.adapter.poll_interval
            return True
        if reading.ready:
            action = "source_recovered" if state.problem else "source_ready"
            _LOG.info("%s source=%s source_type=%s", action, source.source_id, source.source_type)
        state.problem = None
        state.active = True
        if reading.fragment is None:
            state.items = state.assembler.idle(now)
            state.next_read = now + state.adapter.poll_interval
        else:
            state.items = state.assembler.feed(reading.fragment, monotonic())
        return True

    def _process(self, state: Input, item: AssemblyItem) -> None:
        state.read += 1
        if isinstance(item, Issue):
            self._issue(item)
            return
        result = self._interpret(state, item)
        try:
            self._staged = build_event(item, result)
        except SerializationError as error:
            self._issue(Issue(error.ref.source, "serialization", error.category,
                              Disposition.ABANDONED, error.ref.position, error.ref.event_id))
            return
        self._send_staged()

    def _interpret(self, state: Input, record: RawRecord) -> ParseResult:
        parser = state.parser
        if parser is None:
            return ParseResult(ParseStatus.NOT_ATTEMPTED)
        try:
            return parser.parse(record)
        except (ValueError, TypeError, ArithmeticError, RuntimeError, LookupError, AttributeError):
            self._issue(Issue(record.source, "parser", "unexpected_parse_error", Disposition.PENDING, record.position))
            return ParseResult(ParseStatus.UNSUCCESSFUL, parser=parser.name, version=parser.version)

    def _send_staged(self) -> bool:
        if self._staged is None:
            return True
        if not self._publisher.send(self._staged):
            if not self._queue_full:
                ref = self._staged.ref
                self._issue(Issue(ref.source, "delivery", "queue_backpressure",
                                  Disposition.PENDING, ref.position, ref.event_id))
            self._queue_full = True
            return False
        self._queue_full = False
        self._staged = None
        return True

    def _issue(self, issue: Issue) -> None:
        if issue.disposition == Disposition.ABANDONED:
            self._sources[issue.source.source_id].abandoned += 1
        log = _LOG.error if issue.disposition == Disposition.ABANDONED else _LOG.warning
        position = issue.position
        log("record_problem stage=%s category=%s source=%s event=%s offset_start=%s offset_end=%s disposition=%s",
            issue.stage, issue.category, issue.source.source_id, issue.event_id or "-",
            position.start if position else "-", position.end if position else "-", issue.disposition)

    def _poll(self, timeout: float = 0.0) -> None:
        self._consume_notices(self._publisher.poll(timeout))

    def _consume_notices(self, notices: list[PublisherNotice]) -> None:
        for notice in notices:
            if isinstance(notice, BrokerIssue):
                if notice.fatal or notice.category not in self._broker_problems:
                    log = _LOG.error if notice.fatal else _LOG.warning
                    log("broker_problem stage=delivery category=%s topic=%s disposition=%s",
                        notice.category, self._publisher.topic, "fatal" if notice.fatal else "recovering")
                    if not self._broker_problems and not notice.fatal:
                        for ref in self._publisher.pending_refs():
                            self._issue(Issue(ref.source, "delivery", "client_managed_retry",
                                              Disposition.PENDING, ref.position, ref.event_id))
                self._broker_problems.add(notice.category)
                if notice.fatal:
                    self._fatal = True
                    self.request_stop()
                continue
            ref = notice.ref
            if notice.disposition == Disposition.CONFIRMED:
                self._sources[ref.source.source_id].confirmed += 1
                if self._broker_problems and not self._fatal:
                    self._broker_problems.clear()
                    _LOG.info("broker_recovered topic=%s", self._publisher.topic)
                _LOG.debug("delivery_confirmed source=%s event=%s topic=%s partition=%s offset=%s",
                           ref.source.source_id, ref.event_id, self._publisher.topic, notice.partition, notice.offset)
            elif notice.disposition == Disposition.PENDING:
                _LOG.debug("delivery_enqueued source=%s event=%s topic=%s",
                           ref.source.source_id, ref.event_id, self._publisher.topic)
                if self._broker_problems and not self._fatal:
                    self._issue(Issue(ref.source, "delivery", "client_managed_retry",
                                      Disposition.PENDING, ref.position, ref.event_id))
            else:
                self._issue(Issue(ref.source, "delivery", notice.category, notice.disposition,
                                  ref.position, ref.event_id))

    def _status(self, label: str, *, stopped: bool = False) -> None:
        pending = Counter(ref.source.source_id for ref in self._publisher.pending_refs())
        if self._staged is not None:
            pending[self._staged.ref.source.source_id] += 1
        for source_id, state in self._sources.items():
            status = "stopped" if stopped else "active" if state.active else "waiting"
            _LOG.info("%s source=%s state=%s read=%d confirmed=%d pending=%d abandoned=%d unfinalized=%s",
                      label, source_id, status, state.read, state.confirmed, pending[source_id],
                      state.abandoned, state.unfinalized)
        _LOG.info("%s topic=%s pending=%d", label, self._publisher.topic, pending.total())

    def _shutdown(self) -> None:
        stop_at = self._stop_at
        if stop_at is None:
            raise RuntimeError("shutdown requested without a stop time")
        grace = stop_at + _DELIVERY_GRACE
        deadline = stop_at + _SHUTDOWN_DEADLINE
        _LOG.info("agent_stopping topic=%s", self._publisher.topic)
        for state in self._sources.values():
            try:
                state.adapter.close()
            except SourceError as error:
                self._fatal = True
                _LOG.error("source_close_failed stage=source category=%s source=%s",
                           error.category, state.adapter.source.source_id)

        for state in self._sources.values():
            buffered, state.items = state.items, None
            for items in (buffered, state.assembler.finish()):
                if items is None:
                    continue
                while monotonic() < deadline:
                    item = next(items, None)
                    if item is None:
                        break
                    self._poll()
                    if self._can_deliver(grace):
                        self._process(state, item)
                    else:
                        if isinstance(item, RawRecord):
                            self._issue(Issue(item.source, "delivery", "shutdown_unconfirmed",
                                              Disposition.ABANDONED, item.position))
                        else:
                            self._issue(item)
                else:
                    state.unfinalized = True
                    _LOG.error("source_buffer_unfinished stage=delivery source=%s disposition=abandoned",
                               state.adapter.source.source_id)
                    break

        self._can_deliver(grace)
        if self._staged is not None:
            ref = self._staged.ref
            self._staged = None
            self._issue(Issue(ref.source, "delivery", "shutdown_unconfirmed",
                              Disposition.ABANDONED, ref.position, ref.event_id))
        while not self._fatal and self._publisher.pending and (remaining := grace - monotonic()) > 0:
            self._poll(min(_POLL_SECONDS, remaining))
        self._consume_notices(self._publisher.close(deadline))
        self._status("agent_stopped", stopped=True)

    def _can_deliver(self, grace: float) -> bool:
        while not self._fatal and (remaining := grace - monotonic()) > 0:
            if self._send_staged():
                return True
            self._poll(min(_POLL_SECONDS, remaining))
        return False
