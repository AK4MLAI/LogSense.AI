import logging
from collections import Counter

from ..event_codec import JsonObject
from ..event_evidence import object_or_empty
from ..identity.transport import TransportError
from . import rules
from .config import FINDING_TYPES, RootCauseConfig
from .events import (
    Assignment,
    Recovery,
    fit_findings,
    observe,
    read_assignment,
    snapshot,
)
from .state import AnalysisState, Projection, StateFailure, StateInvariantError

_LOG = logging.getLogger(__name__)
_RECOVERY_OUTCOMES = ("recovered", "failed", "ongoing", "unknown", "not_assessed")
_METRICS = (
    "processed_scopes", "evidence_collections", "rules_evaluated", "rule_failures", "state_failures",
    "expired_scopes", "evicted_scopes", "omitted_findings", "history_gaps", "event_limit", "fact_limit",
    "evidence_limit", "work_limit", "late", "membership_conflict",
    *(f"recovery_{status}" for status in _RECOVERY_OUTCOMES),
    *(f"findings_{kind}" for kind in FINDING_TYPES),
)


class RootCauseAnalyzer:
    def __init__(self, config: RootCauseConfig) -> None:
        self.config = config
        limits = config.limits
        if config.enabled and limits is None:
            raise ValueError("enabled root-cause analysis requires state limits")
        self._state = AnalysisState(limits) if config.enabled and limits is not None else None
        self._counts: Counter[str] = Counter(dict.fromkeys(_METRICS, 0))

    def report(self) -> dict[str, int]:
        gauges = self._state.report() if self._state is not None else {
            "active_scopes": 0, "retained_events": 0, "retained_facts": 0,
        }
        return {**self._counts, **gauges}

    def _unavailable(self, reason: str) -> Recovery:
        if not self.config.recovery_enabled or not self.config.enabled:
            return Recovery("not_assessed", "disabled")
        return Recovery("unknown", reason)

    def analyze(self, event: JsonObject) -> JsonObject:
        assignment, issue = read_assignment(event)
        if not self.config.enabled:
            return self._record(snapshot("not_analyzed", "disabled", self._unavailable("disabled"),
                                         assignment=assignment))
        if assignment is None:
            return self._record(snapshot("insufficient_evidence", "missing_scope", self._unavailable("missing_scope"),
                                         limitations={issue} if issue is not None else None))
        state = self._state
        if state is None:
            raise TransportError("state", "state_invariant_failure")
        self._counts["processed_scopes"] += 1
        try:
            self._counts["evidence_collections"] += 1
            observation = observe(event, assignment, self.config)
            projected = state.project(observation)
            block = self._decide(assignment, projected)
            state.commit(projected)
        except rules.RuleFailure:
            block = self._failed("rule", assignment)
        except StateFailure:
            block = self._failed("state", assignment)
        except StateInvariantError:
            self._counts["state_failures"] += 1
            raise TransportError("state", "state_invariant_failure") from None
        return self._record(block)

    def _failed(self, stage: str, assignment: Assignment) -> JsonObject:
        reason = f"{stage}_failure"
        self._counts[f"{reason}s"] += 1
        _LOG.warning("root_cause_analysis_failure stage=%s category=%s", stage, reason)
        return snapshot("not_analyzed", reason, self._unavailable("analysis_failure"), assignment=assignment,
                        limitations={"membership_conflict"} if assignment.conflict else None)

    def _record(self, block: JsonObject) -> JsonObject:
        lifecycle = object_or_empty(block["lifecycle"])
        for key in ("expired_scopes", "evicted_scopes"):
            delta = lifecycle[key]
            if isinstance(delta, int):
                self._counts[key] += delta
        omitted = block["omitted_findings"]
        if isinstance(omitted, int):
            self._counts["omitted_findings"] += omitted
        limitations = block["limitations"]
        if isinstance(limitations, list):
            for issue in ("event_limit", "fact_limit", "evidence_limit", "work_limit", "late", "membership_conflict"):
                self._counts[issue] += int(issue in limitations)
        self._counts["history_gaps"] += int(block["history_partial"] is True)
        recovery = object_or_empty(block["recovery"])
        self._counts[f"recovery_{recovery['status']}"] += 1
        findings = block["findings"]
        if isinstance(findings, list):
            for item in findings:
                self._counts[f"findings_{object_or_empty(item)['type']}"] += 1
        return block

    def _decide(self, assignment: Assignment, projected: Projection) -> JsonObject:
        limitations = set(projected.issues)
        if assignment.conflict:
            limitations.add("membership_conflict")
        if assignment.detail_limited:
            limitations.add("upstream_detail_limited")
        partial = (projected.window.partial if projected.window is not None else "history_gap" in limitations)
        if partial:
            limitations.add("history_gap")
        if projected.carrier is None:
            reason = ("late" if "late" in limitations else "evidence_limit"
                      if limitations & {"event_limit", "fact_limit"} else "history_gap")
            return snapshot("insufficient_evidence", reason, self._unavailable(reason), assignment=assignment,
                            limitations=limitations, history_partial=partial, expired=projected.expired,
                            evicted=projected.evicted)
        window, limits = projected.window, self.config.limits
        if window is None or limits is None:
            raise StateInvariantError("eligible analysis requires a bounded observation window")
        rows = tuple(sorted(window.observations, key=lambda row: row.event_id))
        carrier = projected.carrier
        operation_basis: str | None = None
        if self.config.operation_field is None:
            operation_basis, operation_rows = "group", rows
        elif carrier.operation is not None:
            operation_basis = "mapped"
            operation_rows = tuple(row for row in rows if row.operation == carrier.operation)
        else:
            operation_rows = None
            limitations.add("missing_operation")
        budget = rules.Budget(limits.max_comparisons_per_event)
        recovery = rules.assess_recovery(self.config, carrier, rows, budget, partial=partial)
        recovery = recovery.with_budget(limits.max_evidence_per_result)
        if recovery.reason in {"work_limit", "evidence_limit", "missing_operation", "missing_evidence"}:
            limitations.add(recovery.reason)
        evaluated = rules.find_causes(self.config.findings, rows, operation_rows, budget, partial=partial,
                                      unmapped=tuple(row for row in rows if row.operation is None)
                                      if operation_basis == "mapped" else ())
        findings, omitted = fit_findings(evaluated.rows, limits.max_evidence_per_result - len(recovery.evidence))
        self._counts["rules_evaluated"] += budget.rules_evaluated
        if evaluated.work_exhausted:
            limitations.add("work_limit")
        if omitted:
            limitations.add("evidence_limit")
        if evaluated.missing:
            limitations.add("missing_evidence")
        if findings:
            status, reason = "analyzed", "matched"
        elif evaluated.work_exhausted:
            status, reason = "insufficient_evidence", "work_limit"
        elif omitted:
            status, reason = "insufficient_evidence", "evidence_limit"
        elif partial and self.config.findings:
            status, reason = "insufficient_evidence", "history_gap"
        elif evaluated.missing:
            status, reason = "insufficient_evidence", "missing_evidence"
        else:
            status, reason = "no_findings", "no_rule_match"
        return snapshot(status, reason, recovery, assignment=assignment,
                        operation_basis=operation_basis, limitations=limitations, history_partial=partial,
                        expired=projected.expired, evicted=projected.evicted, findings=findings, omitted=omitted)
