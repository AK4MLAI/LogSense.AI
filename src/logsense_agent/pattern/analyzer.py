from bisect import insort
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import TypedDict

from ..event_codec import JsonObject, parse_utc_timestamp
from ..records import utc_text
from . import detectors
from .config import DETECTORS, AggregateConfig, PatternConfig, Rule, Selector
from .events import (
    KEY_VERSION,
    Key,
    combination_key,
    distribution_key,
    evidence,
    identifier,
    make_key,
)
from .state import (
    SECOND,
    Basis,
    CoOccurrenceWindow,
    Count,
    DistributionWindow,
    FrequencyGroup,
    FrequencyState,
    FrequencyWindow,
    NoveltyState,
    Observation,
    ScopeStore,
    Signature,
    advance_scope,
    closing_windows,
    coverage_start,
    micros,
    scope_issue,
    select_time,
    timestamp,
)

_VERSION = "0.1.0"
_KINDS = ("frequency_increase", "frequency_decrease", "first_seen", "distribution_change", "co_occurrence")


class DetectorFailure(Exception):
    """An expected detector failure whose internal details must not be published."""


def _now() -> datetime:
    return datetime.now(UTC)


def observed_values(key: Key) -> dict[str, str]:
    return {entry[0]: entry[2] for entry in key.entries if len(entry) == 3 and entry[1] == "value"}


def matches(selector: Selector, actual: dict[str, str]) -> bool:
    return all(actual.get(key) == value for key, value in selector)


class PatternResult(TypedDict):
    pattern_analysis_version: str
    analyzer_version: str
    analyzed_at: str
    status: str
    detectors: dict[str, JsonObject]
    omitted_findings: int
    findings: list[JsonObject]


@dataclass
class Decision:
    enabled: bool = True
    scope: Key | None = None
    group: Key | None = None
    reasons: set[str] = field(default_factory=set)
    count: int = 0
    windows: int = 0
    skipped: int = 0
    expired: int = 0

    def summary(self) -> JsonObject:
        if not self.enabled:
            return {"status": "not_evaluated", "decision_count": 0, "evaluated_windows": 0, "reasons": ["disabled"]}
        status = "unknown" if not self.count else "partial" if self.reasons else "analyzed"
        result: JsonObject = {"status": status, "decision_count": self.count,
                              "evaluated_windows": self.windows, "reasons": sorted(self.reasons)}
        if self.scope is not None:
            result["scope_id"] = self.scope.id
        if self.group is not None:
            result["group_id"] = self.group.id
        if self.skipped:
            result["empty_windows_skipped"] = self.skipped
        return result


type SortKey = tuple[bool, int, int, str, str, str, str]


class Findings:
    def __init__(self, limit: int, width: int) -> None:
        self.limit = limit
        self.width = width
        self.total = 0
        self.by_type: Counter[str] = Counter()
        self.items: list[tuple[SortKey, JsonObject]] = []

    def add(
        self, detector: str, kind: str, scope: Key, group: Key, rule: Rule,
        start: int, detail: JsonObject, sources: frozenset[Basis], carrier: Basis,
        *, episode: str | None = None,
    ) -> None:
        end = start + self.width
        start_text, end_text = timestamp(start * SECOND), timestamp(end * SECOND)
        parts = [KEY_VERSION, detector, rule.id, rule.version, scope.id, group.id, start_text, end_text]
        if episode is not None:
            parts.append(episode)
        finding_id = identifier("pf-", parts)
        self.total += 1
        self.by_type[kind] += 1
        key: SortKey = (detector != "novelty", end, DETECTORS.index(detector),
                        rule.id, scope.id, group.id, finding_id)
        if len(self.items) == self.limit and key >= self.items[-1][0]:
            return
        basis = "mixed" if len(sources) == 2 else next(iter(sources), carrier)
        result: JsonObject = {
            "finding_id": finding_id, "detector": detector, "finding_type": kind, "key_version": KEY_VERSION,
            "scope_id": scope.id, "scope": [list(entry) for entry in scope.entries],
            "group_id": group.id, "rule_id": rule.id, "rule_version": rule.version,
            "window": {"start": start_text, "end": end_text, "basis": basis,
                       "provenance": "observations" if sources else "carrier"},
            "detail": detail,
        }
        if detector != "co_occurrence":
            result["group"] = [list(entry) for entry in group.entries]
        self._retain(key, result)

    def _retain(self, key: SortKey, item: JsonObject) -> None:
        insort(self.items, (key, item), key=lambda entry: entry[0])
        if len(self.items) > self.limit:
            self.items.pop()

    def merge(self, other: "Findings") -> None:
        self.total += other.total
        self.by_type.update(other.by_type)
        for key, item in other.items:
            self._retain(key, item)


class PatternAnalyzer:
    def __init__(self, config: PatternConfig, *, clock: Callable[[], datetime] = _now) -> None:
        self.config = config
        self._clock = clock
        self._ingestion_clock: int | None = None
        self._frequency: ScopeStore[FrequencyState] = ScopeStore(lambda item: len(item.groups))
        self._novelty: ScopeStore[NoveltyState] = ScopeStore(lambda item: len(item.signatures))
        self._distribution: ScopeStore[dict[int, DistributionWindow]] = ScopeStore(len)
        self._co_occurrence: ScopeStore[dict[int, CoOccurrenceWindow]] = ScopeStore(len)
        self._novelty_history_lost = False
        self._counts: Counter[str] = Counter()

    def report(self) -> dict[str, int]:
        windows = sum(len(item.windows) for item in self._frequency.data())
        baseline_samples = sum(len(group.history) for item in self._frequency.data() for group in item.groups.values())
        return {
            **self._counts,
            "frequency_scopes": self._frequency.scopes, "frequency_groups": self._frequency.weight,
            "frequency_windows": windows, "baseline_samples": baseline_samples,
            "novelty_scopes": self._novelty.scopes, "novelty_signatures": self._novelty.weight,
            "distribution_scopes": self._distribution.scopes, "distribution_windows": self._distribution.weight,
            "co_occurrence_scopes": self._co_occurrence.scopes, "co_occurrence_windows": self._co_occurrence.weight,
        }

    def _isolated(self, findings: Findings, evaluate: Callable[[Findings], Decision]) -> Decision:
        staged = Findings(findings.limit, findings.width)
        try:
            decision = evaluate(staged)
        except DetectorFailure:
            return Decision(reasons={"detector_failed"})
        findings.merge(staged)
        return decision

    def analyze(self, event: JsonObject) -> PatternResult:
        results = {name: Decision(enabled=False) for name in DETECTORS}
        config = self.config
        findings = Findings(config.max_findings, config.time.width)
        enabled = (config.frequency.enabled, config.novelty.enabled, config.distribution.enabled,
                   config.co_occurrence.enabled)
        if config.enabled and any(enabled):
            ingested = parse_utc_timestamp(event.get("ingested_at"))
            if ingested is None:
                for name, active_detector in zip(DETECTORS, enabled, strict=True):
                    if active_detector:
                        results[name] = Decision(reasons={"time_unavailable"})
            else:
                current = micros(ingested)
                self._ingestion_clock = current if self._ingestion_clock is None else max(self._ingestion_clock, current)
                obs = select_time(event, ingested, config.time)
                values = evidence(event)
                now = self._ingestion_clock
                if config.frequency.enabled:
                    results["frequency"] = self._isolated(
                        findings, lambda local: self._observe_frequency(values, obs, now, local))
                if config.novelty.enabled:
                    event_id = event.get("event_id")
                    if not isinstance(event_id, str):
                        raise ValueError("validated pattern input must have an event identifier")
                    results["novelty"] = self._isolated(
                        findings, lambda local: self._observe_novelty(values, obs, now, local, event_id))
                if config.distribution.enabled:
                    results["distribution"] = self._isolated(findings, lambda local: self._observe_aggregate(
                        "distribution", "distribution_change", config.distribution, self._distribution,
                        DistributionWindow, DistributionWindow.observe, detectors.distribution, distribution_key,
                        values, obs, now, local,
                    ))
                if config.co_occurrence.enabled:
                    results["co_occurrence"] = self._isolated(findings, lambda local: self._observe_aggregate(
                        "co_occurrence", "co_occurrence", config.co_occurrence, self._co_occurrence,
                        CoOccurrenceWindow, CoOccurrenceWindow.observe, detectors.co_occurrence, combination_key,
                        values, obs, now, local,
                    ))
        active = [decision for decision in results.values() if decision.enabled]
        if not active:
            status = "not_evaluated"
        elif not any(decision.count for decision in active):
            status = "unknown"
        elif all(decision.count and not decision.reasons for decision in active):
            status = "analyzed"
        else:
            status = "partial"
        retained = [item for _, item in findings.items]
        for (_, _, detector, rule, *_), finding in findings.items:
            if (level := config.severity.get((DETECTORS[detector], rule))) is not None:
                finding["severity"] = level
        summaries = {name: item.summary() for name, item in results.items()}
        for name, decision in results.items():
            self._counts[f"{name}_attempts"] += int(decision.enabled)
            self._counts[f"{name}_decisions"] += decision.count
            self._counts[f"{name}_status_{summaries[name]['status']}"] += 1
            self._counts[f"{name}_expired"] += decision.expired
            self._counts[f"{name}_empty_windows_skipped"] += decision.skipped
            for reason in decision.reasons:
                self._counts[f"{name}_reason_{reason}"] += 1
        for kind in _KINDS:
            self._counts[f"findings_{kind}"] += findings.by_type[kind]
        self._counts["findings_attached"] += len(retained)
        self._counts["findings_omitted"] += findings.total - len(retained)
        return {"pattern_analysis_version": "1.0", "analyzer_version": _VERSION,
                "analyzed_at": utc_text(self._clock()), "status": status,
                "detectors": summaries,
                "omitted_findings": findings.total - len(findings.items),
                "findings": retained}

    def _observe_frequency(self, values: dict[str, str], obs: Observation | None, clock: int,
                           findings: Findings) -> Decision:
        config = self.config.frequency
        time, limits = self.config.time, self.config.state
        scope = make_key(config.scope, values, "scope")
        key = make_key(config.grouping, values, "group") if scope is not None else None
        result = Decision(scope=scope, group=key)
        step = self._frequency.begin(scope.id if scope is not None else None, clock, limits.retention)
        result.expired = len(step.expired)
        if scope is None or obs is None:
            result.reasons.add("missing_scope" if scope is None else "time_unavailable")
            self._frequency.commit(step)
            return result
        scope_values = observed_values(scope)
        rules = tuple(rule for rule in config.rules if matches(rule.scope_match, scope_values))
        issue = scope_issue(step, obs, time, limits) if rules else "scope_not_selected"
        if issue is not None:
            result.reasons.add(issue)
            self._frequency.commit(step)
            return result

        previous = step.previous
        data, expired = previous.data.copy(clock, limits.retention) if previous is not None else (FrequencyState(), 0)
        result.expired += expired
        if previous is None:
            for rule in rules:
                if rule.group_match and (expected := make_key(config.grouping, dict(rule.group_match), "group")):
                    data.groups[expected.id] = FrequencyGroup(expected, coverage_start(obs, time), clock, True)
        group_matches = key is not None and any(matches(rule.group_match, observed_values(key)) for rule in rules)
        demand = len(data.groups) + int(group_matches and key is not None and key.id not in data.groups)
        prior_groups = len(previous.data.groups) if previous is not None else 0
        if (len(data.groups) <= limits.groups_per_scope
                and step.weight - prior_groups + min(demand, limits.groups_per_scope) > limits.frequency_groups):
            step, removed = self._frequency.reclaim(step, lambda item: item.copy(clock, limits.retention))
            result.expired += removed
        group_limit = min(limits.groups_per_scope, limits.frequency_groups - (step.weight - prior_groups))
        if len(data.groups) > group_limit:
            result.reasons.add("capacity_limit")
            self._frequency.commit(step)
            return result

        count_window = data.windows.get(obs.window, FrequencyWindow())
        counts = count_window.counts.copy()
        data.windows[obs.window] = FrequencyWindow(counts, count_window.tainted or key is None)
        if key is None:
            result.reasons.add("missing_evidence")
        elif group_matches:
            group = data.groups.get(key.id)
            if group is None and len(data.groups) == group_limit:
                result.reasons.add("capacity_limit")
            else:
                data.groups[key.id] = (FrequencyGroup(key, coverage_start(obs, time), clock, False)
                                       if group is None else replace(group, activity=clock))
                counts[key.id] = counts.get(key.id, Count()).add(obs.basis)
        new_scope = advance_scope(previous, obs, clock, time, data)
        starts, result.skipped = closing_windows(data.windows, previous.closed if previous else new_scope.closed,
                                                 new_scope.closed, new_scope.coverage, time.width,
                                                 limits.empty_windows)
        if result.skipped:
            result.reasons.add("coverage_gap")
        for start in starts:
            row = data.windows.pop(start, FrequencyWindow())
            if start < new_scope.coverage:
                result.reasons.add("incomplete_coverage")
                continue
            if row.tainted:
                result.reasons.add("missing_evidence")
                continue
            prior_count = result.count
            for group_id, group in data.groups.items():
                if start < group.coverage:
                    result.reasons.add("incomplete_coverage")
                    continue
                group_values = observed_values(group.key)
                applicable = tuple(rule for rule in rules if matches(rule.group_match, group_values))
                rolling = config.rolling if any(rule.baseline is not None and rule.baseline.kind == "rolling"
                                               for rule in applicable) else None
                end = start + time.width
                history = tuple(row for row in group.history if rolling is not None and row[0] + rolling.age > end)
                metric = row.counts.get(group_id, Count())
                flagged = False
                for rule in applicable:
                    detail, reason = detectors.frequency(rule, metric.count, time.width, history, rolling, group.trained)
                    if reason is not None:
                        result.reasons.add(reason)
                        continue
                    result.count += 1
                    if detail is not None:
                        flagged = True
                        findings.add("frequency", f"frequency_{rule.direction}", scope, group.key, rule,
                                     start, detail, metric.sources, obs.basis)
                if rolling is not None:
                    if not flagged or rolling.include_anomalous:
                        history = (*history, (end, metric.count))[-rolling.history:]
                    data.groups[group_id] = replace(group, history=history, trained=group.trained or bool(history))
            result.windows += result.count > prior_count
        if not result.count and not result.reasons:
            result.reasons.add("awaiting_window")
        self._frequency.commit(step, new_scope)
        return result

    def _observe_novelty(self, values: dict[str, str], obs: Observation | None, clock: int,
                         findings: Findings, event_id: str) -> Decision:
        config = self.config.novelty
        time, limits = self.config.time, self.config.state
        scope = make_key(config.scope, values, "scope")
        key = make_key(config.grouping, values, "group") if scope is not None else None
        result = Decision(scope=scope, group=key)
        step = self._novelty.begin(scope.id if scope is not None else None, clock,
                                   max(limits.retention, config.retention + time.lateness))
        result.expired = len(step.expired)
        lost = self._novelty_history_lost or step.weight < self._novelty.weight
        if scope is None:
            issue = "missing_scope"
        elif obs is None:
            issue = "time_unavailable"
        elif not matches(config.rule.scope_match, observed_values(scope)):
            issue = "scope_not_selected"
        else:
            issue = scope_issue(step, obs, time, limits)
        if issue is not None or scope is None or obs is None:
            result.reasons.add(issue or "missing_evidence")
            self._novelty.commit(step)
            self._novelty_history_lost = lost or (issue == "capacity_limit" and key is not None)
            return result

        prior = step.previous
        old = prior.data if prior is not None else NoveltyState()
        progress = max(prior.progress, obs.time) if prior is not None else obs.time
        kept = old.retained(progress, config.retention)
        removed = len(old.signatures) - len(kept)
        lost |= removed > 0
        result.expired += removed
        if key is None:
            result.reasons.add("missing_evidence")
        elif obs.time + config.retention * SECOND <= progress:
            result.reasons.add("history_unavailable")
            lost = True
        else:
            known = kept.get(key.id)
            if known is None and step.weight - len(old.signatures) + len(kept) >= limits.signatures:
                result.reasons.add("capacity_limit")
                lost = True
            else:
                detail, reason = detectors.novelty(event_id, obs.time, config.retention,
                                                   repeated=known is not None,
                                                   history_lost=lost and not config.redetect)
                if reason is not None:
                    result.reasons.add(reason)
                else:
                    result.count = 1
                if detail is not None:
                    findings.add("novelty", "first_seen", scope, key, config.rule, obs.window, detail,
                                 frozenset({obs.basis}), obs.basis, episode=event_id)
                kept[key.id] = (Signature(event_id, obs.time) if known is None
                                else replace(known, last_seen=max(known.last_seen, obs.time)))
        self._novelty.commit(step, advance_scope(prior, obs, clock, time, NoveltyState(kept)))
        self._novelty_history_lost = lost
        return result

    def _observe_aggregate[R: Rule, W](
        self, name: str, kind: str, config: AggregateConfig[R], store: ScopeStore[dict[int, W]],
        empty: Callable[[], W], update: Callable[[W, Observation, tuple[R, ...], dict[str, str]], W],
        compare: Callable[[R, W], detectors.AggregateDecision], group_key: Callable[[R], Key],
        values: dict[str, str], obs: Observation | None, clock: int, findings: Findings,
    ) -> Decision:
        time, limits = self.config.time, self.config.state
        scope = make_key(config.scope, values, "scope")
        result = Decision(scope=scope)
        step = store.begin(scope.id if scope is not None else None, clock, limits.retention)
        result.expired = len(step.expired)
        if scope is None or obs is None:
            result.reasons.add("missing_scope" if scope is None else "time_unavailable")
            store.commit(step)
            return result
        scope_values = observed_values(scope)
        rules = tuple(rule for rule in config.rules if matches(rule.scope_match, scope_values))
        issue = scope_issue(step, obs, time, limits) if rules else "scope_not_selected"
        if issue is not None:
            result.reasons.add(issue)
            store.commit(step)
            return result
        windows = step.previous.data.copy() if step.previous is not None else {}
        windows[obs.window] = update(windows.get(obs.window, empty()), obs, rules, values)
        updated = advance_scope(step.previous, obs, clock, time, windows)
        for start in sorted(start for start in windows if start < updated.closed):
            row = windows.pop(start)
            if start < updated.coverage:
                result.reasons.add("incomplete_coverage")
                continue
            prior_count = result.count
            for rule in rules:
                detail, reason, sources = compare(rule, row)
                if reason is not None:
                    result.reasons.add(reason)
                    continue
                result.count += 1
                if detail is not None:
                    findings.add(name, kind, scope, group_key(rule), rule, start, detail, sources, obs.basis)
            result.windows += result.count > prior_count
        if not result.count and not result.reasons:
            result.reasons.add("awaiting_window")
        store.commit(step, updated)
        return result
