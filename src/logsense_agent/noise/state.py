from collections import OrderedDict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from fractions import Fraction
from typing import Literal

from ..event_codec import parse_utc_timestamp
from .config import NoiseConfig

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
type TimeSource = Literal["event", "ingestion"]
type StateIssue = Literal["invalid_time", "late_window", "capacity_limit"]


def select_time(value: object, ingested: datetime | None, config: NoiseConfig) -> tuple[datetime | None, TimeSource]:
    event_time = parse_utc_timestamp(value)
    if event_time is not None and (ingested is None or
                                   event_time - ingested <= timedelta(seconds=config.future_skew_seconds)):
        return event_time, "event"
    return (ingested if config.fallback_to_ingested_at else None), "ingestion"


@dataclass(frozen=True)
class WindowMetrics:
    start: datetime
    end: datetime
    first: datetime
    last: datetime
    count: int
    threshold_met: bool

    def rate(self, seconds: int) -> Fraction:
        return Fraction(self.count, seconds)

    def displayed_rate(self, seconds: int) -> Decimal:
        scaled = round(self.rate(seconds) * 10**12)
        integer, fraction = divmod(scaled, 10**12)
        return Decimal(f"{integer}.{fraction:012d}")


@dataclass(frozen=True)
class _Group:
    metrics: WindowMetrics
    last_activity: datetime


class RepetitionState:
    def __init__(self, config: NoiseConfig) -> None:
        self._width = timedelta(seconds=config.window_seconds)
        self._expiry = timedelta(seconds=config.expiry_seconds)
        self._max_groups = config.max_groups
        self._threshold = config.repetition_threshold
        self._groups: OrderedDict[str, _Group] = OrderedDict()
        self._clock: datetime | None = None

    @property
    def active_groups(self) -> int:
        return len(self._groups)

    def advance(self, ingested: datetime | None) -> int:
        if ingested is None:
            return 0
        clock = ingested if self._clock is None else max(self._clock, ingested)
        self._clock = clock
        expired = 0
        while self._groups:
            oldest = next(iter(self._groups.values()))
            if clock - oldest.last_activity < self._expiry:
                break
            self._groups.popitem(last=False)
            expired += 1
        return expired

    def observe(self, group_id: str, time: datetime) -> WindowMetrics | StateIssue:
        start_index = (time - _EPOCH) // self._width
        try:
            start = _EPOCH + start_index * self._width
            end = start + self._width
        except OverflowError:
            return "invalid_time"
        previous = self._groups.get(group_id)
        if previous is None and len(self._groups) >= self._max_groups:
            return "capacity_limit"
        if previous is not None and start < previous.metrics.start:
            return "late_window"
        if previous is not None and start == previous.metrics.start:
            first = min(previous.metrics.first, time)
            last = max(previous.metrics.last, time)
            count = previous.metrics.count + 1
        else:
            first = last = time
            count = 1
        metrics = WindowMetrics(start, end, first, last, count, count >= self._threshold)
        self._groups[group_id] = _Group(metrics, self._clock if self._clock is not None else time)
        self._groups.move_to_end(group_id)
        return metrics
