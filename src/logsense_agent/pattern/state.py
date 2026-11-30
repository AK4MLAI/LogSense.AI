from collections import OrderedDict
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Literal

from ..event_codec import JsonObject, parse_utc_timestamp
from ..event_evidence import object_or_empty
from ..records import utc_text
from .config import (
    CoOccurrenceRule,
    DistributionRule,
    Selector,
    StateConfig,
    TimeConfig,
)
from .events import Key

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
SECOND = 1_000_000
type Basis = Literal["event", "ingestion"]


def micros(time: datetime) -> int:
    return (time - _EPOCH) // timedelta(microseconds=1)


def timestamp(value: int) -> str:
    return utc_text(_EPOCH + timedelta(microseconds=value))


@dataclass(frozen=True)
class Observation:
    time: int
    basis: Basis
    window: int


def select_time(event: JsonObject, ingested: datetime, config: TimeConfig) -> Observation | None:
    application = parse_utc_timestamp(object_or_empty(event.get("parsed")).get("event_timestamp"))
    if application is not None and application - ingested <= timedelta(seconds=config.future_skew):
        time, basis = micros(application), "event"
    elif config.fallback:
        time, basis = micros(ingested), "ingestion"
    else:
        return None
    start = time // (config.width * SECOND) * config.width
    try:
        timestamp(start * SECOND)
        timestamp((start + config.width) * SECOND)
    except OverflowError:
        return None
    return Observation(time, basis, start)


def frontier(time: int, config: TimeConfig) -> int:
    return (time - config.lateness * SECOND) // (config.width * SECOND) * config.width


@dataclass(frozen=True)
class Scope[T]:
    progress: int
    closed: int
    coverage: int
    activity: int
    data: T


def coverage_start(obs: Observation, time: TimeConfig) -> int:
    return obs.window if obs.time == obs.window * SECOND else obs.window + time.width


@dataclass(frozen=True)
class ScopeStep[T]:
    key: str | None
    previous: Scope[T] | None
    retired: int | None
    expired: tuple[str, ...]
    remaining: int
    weight: int
    reclaimed: tuple[tuple[str, Scope[T]], ...] = ()


class ScopeStore[T]:
    def __init__(self, measure: Callable[[T], int]) -> None:
        self._scopes: OrderedDict[str, Scope[T]] = OrderedDict()
        self._measure = measure
        self._weight = 0
        self._retired: int | None = None

    @property
    def scopes(self) -> int:
        return len(self._scopes)

    @property
    def weight(self) -> int:
        return self._weight

    def data(self) -> Iterator[T]:
        return (scope.data for scope in self._scopes.values())

    def begin(self, key: str | None, clock: int, retention: int) -> ScopeStep[T]:
        cutoff = clock - retention * SECOND
        expired: list[str] = []
        retired = self._retired
        kept_weight = self._weight
        for name, scope in self._scopes.items():
            if scope.activity > cutoff:
                break
            expired.append(name)
            kept_weight -= self._measure(scope.data)
            retired = scope.closed if retired is None else max(retired, scope.closed)
        current = self._scopes.get(key) if key is not None else None
        previous = current if current is not None and current.activity > cutoff else None
        return ScopeStep(key, previous, retired, tuple(expired), len(self._scopes) - len(expired), kept_weight)

    def commit(self, step: ScopeStep[T], scope: Scope[T] | None = None) -> None:
        self._retired = step.retired
        self._weight = step.weight
        for name in step.expired:
            del self._scopes[name]
        for name, result in step.reclaimed:
            self._scopes[name] = result
        if scope is not None and step.key is not None:
            if step.previous is not None:
                self._weight -= self._measure(step.previous.data)
            self._scopes[step.key] = scope
            self._scopes.move_to_end(step.key)
            self._weight += self._measure(scope.data)

    def reclaim(self, step: ScopeStep[T], prune: Callable[[T], tuple[T, int]]) -> tuple[ScopeStep[T], int]:
        excluded = set(step.expired)
        replacements: list[tuple[str, Scope[T]]] = []
        expired = 0
        weight = step.weight
        for key, scope in self._scopes.items():
            if key == step.key or key in excluded:
                continue
            data, removed = prune(scope.data)
            if removed:
                expired += removed
                weight += self._measure(data) - self._measure(scope.data)
                replacements.append((key, replace(scope, data=data)))
        return replace(step, weight=weight, reclaimed=tuple(replacements)), expired


def scope_issue[T](step: ScopeStep[T], obs: Observation, time: TimeConfig, limits: StateConfig) -> str | None:
    if step.previous is not None:
        return "late_input" if obs.window + time.width <= step.previous.closed else None
    if step.retired is not None and obs.window + time.width <= step.retired:
        return "history_unavailable"
    return "capacity_limit" if step.remaining >= limits.scopes else None


def advance_scope[T](previous: Scope[T] | None, obs: Observation, clock: int, time: TimeConfig, data: T) -> Scope[T]:
    if previous is None:
        return Scope(obs.time, frontier(obs.time, time), coverage_start(obs, time), clock, data)
    progress = max(previous.progress, obs.time)
    return Scope(progress, frontier(progress, time), previous.coverage, clock, data)


@dataclass(frozen=True)
class FrequencyGroup:
    key: Key
    coverage: int
    activity: int
    expected: bool
    history: tuple[tuple[int, int], ...] = ()
    trained: bool = False


@dataclass(frozen=True)
class Count:
    count: int = 0
    sources: frozenset[Basis] = frozenset()

    def add(self, basis: Basis) -> "Count":
        return Count(self.count + 1, self.sources | {basis})


@dataclass
class FrequencyWindow:
    counts: dict[str, Count] = field(default_factory=dict)
    tainted: bool = False


@dataclass
class FrequencyState:
    groups: dict[str, FrequencyGroup] = field(default_factory=dict)
    windows: dict[int, FrequencyWindow] = field(default_factory=dict)

    def copy(self, clock: int, retention: int) -> tuple["FrequencyState", int]:
        cutoff = clock - retention * SECOND
        groups = {key: item for key, item in self.groups.items() if item.expected or item.activity > cutoff}
        expired = len(self.groups) - len(groups)
        if not expired:
            return FrequencyState(groups, self.windows.copy()), 0
        windows = {start: FrequencyWindow({key: count for key, count in row.counts.items() if key in groups},
                                          row.tainted) for start, row in self.windows.items()}
        return FrequencyState(groups, windows), expired


def closing_windows(populated: dict[int, FrequencyWindow], old: int, new: int, coverage: int,
                    width: int, cap: int) -> tuple[list[int], int]:
    ready = {start for start in populated if start < new}
    begin = max(old, coverage)
    empty = max(0, (new - begin) // width) - sum(start >= begin for start in ready)
    skipped = max(0, empty - cap)
    newest: list[int] = []
    start = new - width
    while start >= begin and len(newest) < min(cap, empty):
        if start not in ready:
            newest.append(start)
        start -= width
    return sorted(ready.union(newest)), skipped


@dataclass(frozen=True)
class Signature:
    first_event_id: str
    last_seen: int


@dataclass(frozen=True)
class NoveltyState:
    signatures: dict[str, Signature] = field(default_factory=dict)

    def retained(self, progress: int, retention: int) -> dict[str, Signature]:
        cutoff = progress - retention * SECOND
        return {key: value for key, value in self.signatures.items() if value.last_seen > cutoff}


@dataclass(frozen=True)
class DistributionWindow:
    totals: dict[str, Count] = field(default_factory=dict)
    selected: dict[tuple[str, str], int] = field(default_factory=dict)

    def observe(self, obs: Observation, rules: tuple[DistributionRule, ...],
                values: dict[str, str]) -> "DistributionWindow":
        totals, selected = self.totals.copy(), self.selected.copy()
        for name in {rule.field for rule in rules}:
            if name in values:
                totals[name] = totals.get(name, Count()).add(obs.basis)
        for name, value in {(rule.field, rule.value) for rule in rules}:
            if values.get(name) == value:
                key = (name, value)
                selected[key] = selected.get(key, 0) + 1
        return DistributionWindow(totals, selected)


@dataclass(frozen=True)
class CoOccurrenceWindow:
    selected: dict[Selector, Count] = field(default_factory=dict)
    indeterminate: frozenset[Selector] = frozenset()

    def observe(self, obs: Observation, rules: tuple[CoOccurrenceRule, ...],
                values: dict[str, str]) -> "CoOccurrenceWindow":
        selected, indeterminate = self.selected.copy(), set(self.indeterminate)
        for selector in {member.match for rule in rules for member in rule.members}:
            if any(field in values and values[field] != expected for field, expected in selector):
                continue
            if any(field not in values for field, _ in selector):
                indeterminate.add(selector)
            else:
                selected[selector] = selected.get(selector, Count()).add(obs.basis)
        return CoOccurrenceWindow(selected, frozenset(indeterminate))
