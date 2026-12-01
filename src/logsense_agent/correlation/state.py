import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime

from .config import StateConfig
from .events import VERSION, Observation, ObservedTime, Participants, Provenance, Scope

type RuleKey = tuple[str, tuple[str, ...]]


class StateFailure(RuntimeError):
    """A correlation transition could not safely be committed."""


class StateInvariantError(RuntimeError):
    """The stage cannot continue safely with the current observed state."""


@dataclass(frozen=True)
class Witness:
    event_id: str
    sources: tuple[Provenance, ...]


@dataclass(frozen=True)
class Group:
    ref: str
    scope: Scope
    first: ObservedTime
    last: ObservedTime
    count: int
    trace: str | None
    trace_witness: Witness | None
    keys: Mapping[RuleKey, Witness]
    members: tuple[str, ...]
    participants: tuple[Participants, ...]
    detail_limited: bool


@dataclass(frozen=True)
class ScopeState:
    progress: datetime
    refs: frozenset[str]
    history_truncated: bool = False


@dataclass(frozen=True)
class Projection:
    revision: int
    scope: Scope
    current: ScopeState | None
    progress: datetime
    expired: frozenset[str]


@dataclass(frozen=True)
class Admission:
    group: Group | None = None
    opening: bool = False
    evicted: str | None = None
    reason: str | None = None


class CorrelationState:
    def __init__(self, config: StateConfig) -> None:
        self.config = config
        self._scopes: dict[Scope, ScopeState] = {}
        self._groups: dict[str, Group] = {}
        self._postings: dict[tuple[Scope, RuleKey], set[str]] = {}
        self._next_generation = 1
        self._revision = 0

    def gauges(self) -> dict[str, int]:
        return {
            "active_scopes": len(self._scopes),
            "active_groups": len(self._groups),
            "retained_identifiers": sum(len(group.keys) for group in self._groups.values()),
            "retained_member_refs": sum(len(group.members) for group in self._groups.values()),
        }

    def history_truncated(self, scope: Scope | None) -> bool:
        current = self._scopes.get(scope) if scope is not None else None
        return bool(current and current.history_truncated)

    def project(self, scope: Scope, time: ObservedTime, allowed_lateness: int) -> Projection | None:
        current = self._scopes.get(scope)
        if current is None:
            return Projection(self._revision, scope, None, time.value, frozenset())
        if (current.progress - time.value).total_seconds() > allowed_lateness:
            return None
        progress = max(current.progress, time.value)
        expired = frozenset(ref for ref in current.refs
                            if (progress - self._groups[ref].last.value).total_seconds()
                            >= self.config.retention_seconds)
        return Projection(self._revision, scope, current, progress, expired)

    def candidates(self, view: Projection, key: RuleKey) -> tuple[tuple[Group, Witness], ...]:
        refs = self._postings.get((view.scope, key))
        if not refs:
            return ()
        matches: list[tuple[Group, Witness]] = []
        for ref in sorted(refs - view.expired):
            group = self._groups.get(ref)
            witness = group.keys.get(key) if group is not None else None
            if group is None or group.scope != view.scope or witness is None:
                raise StateInvariantError("invalid_candidate_index")
            matches.append((group, witness))
        return tuple(matches)

    def plan_admission(
        self, view: Projection, obs: Observation, keys: Mapping[RuleKey, Witness],
        *, existing: Group | None = None, extend_identifiers: bool = True,
    ) -> Admission:
        if existing is None and view.current is None and len(self._scopes) >= self.config.max_scopes:
            return Admission(reason="scope_limit")
        previous_keys = existing.keys if existing else {}
        acquired = {key: witness for key, witness in keys.items() if key not in previous_keys}
        if extend_identifiers and len(previous_keys) + len(acquired) > self.config.max_identifiers_per_group:
            return Admission(reason="identifier_limit")
        trace = obs.identifiers.get("trace_id") if extend_identifiers else None
        stamp = obs.time
        if stamp is None:
            raise StateFailure("admission_without_time")
        victim: str | None = None
        if existing is None:
            encoded = json.dumps([VERSION, obs.event_id, self._next_generation],
                                 separators=(",", ":"), ensure_ascii=False).encode("utf-8")
            ref = "cg-" + hashlib.sha256(encoded).hexdigest()
            if len(self._groups) - len(view.expired) >= self.config.max_active_groups:
                victim = min((group for group in self._groups.values() if group.ref not in view.expired),
                             key=lambda group: (group.last.value, group.ref)).ref
        else:
            ref = existing.ref
        members, limited_members = self._append(existing.members if existing else (), obs.event_id)
        people: tuple[Participants, ...] = existing.participants if existing else ()
        limited_people = False
        if any(obs.participants):
            people, limited_people = self._append(people, obs.participants)
        group = Group(
            ref, view.scope, existing.first if existing and existing.first.value <= stamp.value else stamp,
            existing.last if existing and existing.last.value >= stamp.value else stamp,
            (existing.count if existing else 0) + 1,
            existing.trace if existing and existing.trace is not None else trace.value if trace else None,
            (existing.trace_witness if existing and existing.trace is not None
             else Witness(obs.event_id, trace.sources) if trace else None),
            {**previous_keys, **acquired} if extend_identifiers else previous_keys,
            members, people, limited_members or limited_people or bool(existing and existing.detail_limited),
        )
        return Admission(group, existing is None, victim)

    def _append[T](self, items: tuple[T, ...], item: T) -> tuple[tuple[T, ...], bool]:
        if item in items:
            return items, False
        if len(items) >= self.config.max_member_refs_per_group:
            return items, True
        return (*items, item), False

    def commit(self, view: Projection, admission: Admission) -> None:
        if view.revision != self._revision:
            raise StateFailure("stale_transition")
        group = admission.group
        if view.current is None and group is None:
            return
        removed = view.expired | ({admission.evicted} if admission.evicted else set())
        posting_updates: dict[tuple[Scope, RuleKey], set[str]] = {}
        scope_updates: dict[Scope, ScopeState] = {}

        def posting(scope: Scope, key: RuleKey) -> set[str]:
            index = scope, key
            if index not in posting_updates:
                posting_updates[index] = set(self._postings.get(index, ()))
            return posting_updates[index]

        for ref in sorted(removed):
            old = self._groups.get(ref)
            if old is None:
                raise StateInvariantError("missing_group")
            old_scope = scope_updates.get(old.scope) or self._scopes.get(old.scope)
            if old_scope is None or ref not in old_scope.refs:
                raise StateInvariantError("invalid_scope_index")
            scope_updates[old.scope] = ScopeState(old_scope.progress, old_scope.refs - {ref}, True)
            for key in old.keys:
                watched = posting(old.scope, key)
                if ref not in watched:
                    raise StateInvariantError("missing_posting")
                watched.remove(ref)
        current = scope_updates.get(view.scope, view.current)
        refs = current.refs if current else frozenset()
        if group:
            previous = self._groups.get(group.ref)
            if (group.scope != view.scope or group.ref in removed
                    or (admission.opening and previous is not None)
                    or (not admission.opening and previous is None)):
                raise StateInvariantError("invalid_admission")
            for key in group.keys:
                if previous is None or key not in previous.keys:
                    posting(group.scope, key).add(group.ref)
            refs |= {group.ref}
        scope_updates[view.scope] = ScopeState(view.progress, refs, bool(current and current.history_truncated))
        # All potentially rejected changes are prepared before the live indexes change.
        for index, values in posting_updates.items():
            if values:
                self._postings[index] = values
            else:
                self._postings.pop(index, None)
        for ref in removed:
            del self._groups[ref]
        self._scopes.update(scope_updates)
        if group:
            self._groups[group.ref] = group
            if admission.opening:
                self._next_generation += 1
        self._revision += 1
