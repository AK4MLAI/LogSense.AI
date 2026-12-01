from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from types import MappingProxyType

from .config import Limits
from .events import Observation


class StateFailure(RuntimeError):
    """A rejected state operation that has not mutated the running state."""


class StateInvariantError(RuntimeError):
    """The stage cannot safely keep using its analysis state."""


@dataclass(frozen=True)
class Window:
    start: datetime
    last: datetime
    observations: tuple[Observation, ...] = ()
    facts: int = 0
    count_high: int = 0
    retention_gap: bool = False

    @property
    def partial(self) -> bool:
        positions = {row.assignment.count for row in self.observations}
        return self.retention_gap or len(positions) != self.count_high or len(positions) != len(self.observations)


@dataclass(frozen=True)
class StateView:
    windows: Mapping[str, Window]
    progress: datetime | None


@dataclass(frozen=True)
class Projection:
    before: StateView
    after: StateView
    window: Window | None
    carrier: Observation | None
    issues: tuple[str, ...] = ()
    expired: int = 0
    evicted: int = 0


class AnalysisState:
    def __init__(self, limits: Limits) -> None:
        self._limits = limits
        self._view = StateView(MappingProxyType({}), None)
        self._lifetime = timedelta(seconds=limits.scope_lifetime_seconds)
        self._lateness = timedelta(seconds=limits.allowed_lateness_seconds)

    @property
    def progress(self) -> datetime | None:
        return self._view.progress

    def project(self, observation: Observation) -> Projection:
        before = self._view
        stamp = observation.ingested_at
        progress = before.progress
        if progress is not None and progress - stamp > self._lateness:
            return Projection(before, before, None, None, ("late",))
        latest = max(progress, stamp) if progress is not None else stamp
        windows = {key: window for key, window in before.windows.items() if latest - window.start < self._lifetime}
        expired = len(before.windows) - len(windows)
        ref = observation.assignment.ref
        window = windows.get(ref)
        if window is None and latest - stamp >= self._lifetime:
            return Projection(before, StateView(MappingProxyType(windows), latest), None, None, ("history_gap",),
                              expired)
        evicted = 0
        fresh = window is None
        if window is None:
            window = Window(stamp, stamp)
        existing = next((row for row in window.observations if row.event_id == observation.event_id), None)
        count_high = max(window.count_high, observation.assignment.count)
        issues: tuple[str, ...] = ()
        if existing is not None:
            carrier = existing
            window = replace(window, count_high=count_high)
        elif len(window.observations) >= self._limits.max_events_per_scope:
            carrier = None
            issues = ("event_limit",)
            window = replace(window, count_high=count_high, retention_gap=True)
        elif window.facts + len(observation.facts) > self._limits.max_retained_facts_per_scope:
            carrier = None
            issues = ("fact_limit",)
            window = replace(window, count_high=count_high, retention_gap=True)
        else:
            carrier = observation
            window = Window(window.start, max(window.last, stamp), (*window.observations, observation),
                            window.facts + len(observation.facts), count_high, window.retention_gap)
        if not fresh or carrier is not None:
            if fresh and len(windows) >= self._limits.max_active_scopes:
                victim = min(windows, key=lambda group: (windows[group].last, group))
                del windows[victim]
                evicted = 1
            windows[ref] = window
        return Projection(before, StateView(MappingProxyType(windows), latest), window, carrier, issues,
                          expired, evicted)

    def commit(self, projection: Projection) -> None:
        if projection.before is not self._view:
            raise StateInvariantError("analysis state projection is stale")
        self._view = projection.after

    def report(self) -> dict[str, int]:
        windows = self._view.windows.values()
        return {"active_scopes": len(windows), "retained_events": sum(len(w.observations) for w in windows),
                "retained_facts": sum(w.facts for w in windows)}
