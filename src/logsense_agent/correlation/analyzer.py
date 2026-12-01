import logging
from collections import Counter

from ..event_codec import JsonObject
from . import rules
from .config import CorrelationConfig
from .events import VERSION, Observation, Provenance, observe, result, time_condition, timestamp
from .rules import Match
from .state import Admission, CorrelationState, Group, Projection, StateFailure

_LOG = logging.getLogger(__name__)


def _sources(sources: tuple[Provenance, ...]) -> list[JsonObject]:
    return [source.as_json() for source in sources]


def _match_evidence(obs: Observation, match: Match, *, rejected: bool = False) -> JsonObject:
    block: JsonObject = {
        "kind": "rejected_candidate" if rejected else match.rule.kind,
        "rule_id": match.rule.id, "rule_version": VERSION, "group_ref": match.group.ref,
        "witness_event_id": match.witness.event_id, "identifiers": _sources(match.sources),
        "witness_identifiers": _sources(match.witness.sources),
    }
    if match.rule.max_difference_seconds is not None and obs.time is not None:
        block["time_condition"] = time_condition(obs.time, match.group.last, match.rule.max_difference_seconds)
    if match.incompatible_trace and (trace := match.group.trace_witness) is not None:
        block["trace_witness_event_id"] = trace.event_id
        block["trace_witness_identifiers"] = _sources(trace.sources)
    return block


def _decision_evidence(obs: Observation, matches: tuple[Match, ...], selected: Match | None,
                       maximum: int) -> list[JsonObject]:
    if selected is None:
        first = next((match for match in matches if match.incompatible_trace), matches[0])
        other = next((match for match in matches if match.group.ref != first.group.ref), None)
        front = (first, other) if other else (first,)
    else:
        parent = next((match for match in matches if match is not selected
                       and match.group.ref == selected.group.ref and match.rule.kind == "parent_child"), None)
        other = next((match for match in matches if match.group.ref != selected.group.ref), None)
        front = tuple(match for match in (selected, parent, other) if match is not None)
    priority = {id(match) for match in front}
    ordered = (*front, *(match for match in matches if id(match) not in priority))
    return [_match_evidence(obs, match, rejected=match.incompatible_trace or
                           (selected is not None and match.group.ref != selected.group.ref))
            for match in ordered[:maximum]]


class CorrelationAnalyzer:
    def __init__(self, config: CorrelationConfig) -> None:
        self.config = config
        self._state = CorrelationState(config.state) if config.enabled and config.state is not None else None
        self._counts: Counter[str] = Counter()

    def report(self) -> dict[str, int]:
        gauges = self._state.gauges() if self._state is not None else {
            "active_scopes": 0, "active_groups": 0, "retained_identifiers": 0, "retained_member_refs": 0,
        }
        return {**self._counts, **gauges}

    def analyze(self, event: JsonObject) -> JsonObject:
        if not self.config.enabled:
            return self._record(result("not_analyzed", "disabled"))
        state, time = self._state, self.config.time
        if state is None or time is None:
            raise ValueError("enabled correlation requires state and time settings")
        obs = observe(event, self.config, time)
        try:
            block = self._apply(state, obs, time.allowed_lateness_seconds)
        except rules.RuleFailure:
            _LOG.warning("correlation_failure stage=rule category=rule_failure")
            block = self._finish(obs, result("not_analyzed", "rule_failure"), state)
        except StateFailure:
            _LOG.warning("correlation_failure stage=state category=state_failure")
            block = self._finish(obs, result("not_analyzed", "state_failure"), state)
        return self._record(block)

    def _record(self, block: JsonObject) -> JsonObject:
        reason = block["reason"]
        if not isinstance(reason, str):
            raise TypeError("correlation reason must be text")
        self._counts[f"reason_{reason}"] += 1
        self._counts["conflicts"] += int(block["conflict"] is True)
        for field in ("expired_groups", "evicted_groups", "omitted_evidence"):
            count = block[field]
            if not isinstance(count, int):
                raise TypeError("correlation count must be an integer")
            self._counts[field] += count
        return block

    def _apply(self, state: CorrelationState, obs: Observation, allowed_lateness: int) -> JsonObject:
        if obs.time is None:
            return self._finish(obs, result("incomplete", "missing_time"), state)
        if obs.scope is None:
            return self._finish(obs, result("incomplete", "missing_scope") if obs.identifiers or obs.conflicts
                                else result("uncorrelated", "no_usable_identifier"))
        view = state.project(obs.scope, obs.time, allowed_lateness)
        if view is None:
            return self._finish(obs, result("incomplete", "late"), state)
        block, admission = self._evaluate(state, view, obs)
        return self._finish(obs, block, state, view, admission)

    def _evaluate(self, state: CorrelationState, view: Projection, obs: Observation) -> tuple[JsonObject, Admission]:
        if obs.conflicts:
            block = result("ambiguous", "identifier_conflict")
            block["conflict"] = True
            block["evidence"] = [{"kind": "identifier_conflict", "identifiers": _sources(sources)}
                                 for sources in obs.conflicts]
            return block, Admission()
        matches = rules.matches_for(self.config.rules, state, view, obs)
        if matches:
            return self._associate(state, view, obs, matches)
        if obs.parent_supplied and any(rule.kind == "parent_child" for rule in self.config.rules):
            return result("incomplete", "unresolved_parent"), Admission()
        if qualified := rules.matches_for(self.config.rules, state, view, obs, qualified=True):
            return self._associate(state, view, obs, qualified)
        if (opening := rules.opening_rule(self.config.rules, obs)) is not None:
            rule, witness = opening
            admission = state.plan_admission(view, obs, rules.admission_keys(self.config.rules, obs))
            group = admission.group
            if group is None:
                return self._refused(admission), admission
            block = result("incomplete", "awaiting_peer")
            block["group"] = self._group(group, "opening_member", state.config.retention_seconds)
            block["evidence"] = [{"kind": "opening", "rule_id": rule.id, "rule_version": VERSION,
                                  "group_ref": group.ref, "identifiers": _sources(witness.sources)}]
            return block, admission
        if rules.has_partial_rule(self.config.rules, obs):
            return result("incomplete", "missing_rule_evidence"), Admission()
        return result("uncorrelated", "no_matching_rule" if obs.identifiers else "no_usable_identifier"), Admission()

    @staticmethod
    def _refused(admission: Admission) -> JsonObject:
        if admission.reason is None:
            raise StateFailure("admission_without_disposition")
        return result("incomplete", admission.reason)

    def _associate(self, state: CorrelationState, view: Projection, obs: Observation,
                   matches: tuple[Match, ...]) -> tuple[JsonObject, Admission]:
        winner, conflict = rules.choose(matches, self.config.conflict_policy)
        admission = Admission()
        if winner is None:
            if conflict is None:
                raise rules.RuleFailure("match_without_disposition")
            block = result("ambiguous", conflict)
        elif winner.rule.kind == "time_bounded":
            block = result("probable", "qualified_match")
            block["group"] = {"ref": winner.group.ref, "relation": "probable_reference"}
        else:
            keys = rules.admission_keys(self.config.rules, obs) if conflict is None else {}
            admission = state.plan_admission(view, obs, keys, existing=winner.group,
                                             extend_identifiers=conflict is None)
            if admission.group is None:
                return self._refused(admission), admission
            block = result("confirmed", "confirmed_match")
            block["group"] = self._group(admission.group, "member", state.config.retention_seconds)
        block["conflict"] = conflict is not None
        if conflict is not None and winner is not None:
            block["conflict_policy"] = self.config.conflict_policy
        maximum = state.config.max_evidence_per_event
        block["omitted_evidence"] = max(0, len(matches) - maximum)
        block["evidence"] = _decision_evidence(obs, matches, winner, maximum)
        return block, admission

    @staticmethod
    def _group(group: Group, relation: str, retention: int) -> JsonObject:
        return {"ref": group.ref, "relation": relation, "first_observed_at": timestamp(group.first),
                "last_observed_at": timestamp(group.last), "member_count": group.count,
                "retention_seconds": retention, "detail_limited": group.detail_limited}

    @staticmethod
    def _finish(obs: Observation, block: JsonObject, state: CorrelationState | None = None,
                view: Projection | None = None, admission: Admission = Admission()) -> JsonObject:
        if obs.time is not None:
            block["time_basis"] = obs.time.basis
        if obs.issues and block["status"] in ("incomplete", "uncorrelated"):
            block["evidence_issues"] = list(obs.issues)
        if state is not None and view is None:
            block["history_truncated"] = state.history_truncated(obs.scope)
        elif state is not None and view is not None:
            block["expired_groups"] = len(view.expired)
            block["evicted_groups"] = int(admission.evicted is not None)
            block["history_truncated"] = bool(
                view.expired or (view.current and (view.current.history_truncated or
                                                   admission.evicted in view.current.refs))
            )
            evidence = block["evidence"]
            if isinstance(evidence, list) and len(evidence) > state.config.max_evidence_per_event:
                maximum = state.config.max_evidence_per_event
                block["omitted_evidence"] = len(evidence) - maximum
                block["evidence"] = evidence[:maximum]
            state.commit(view, admission)
        return block
