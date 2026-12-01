from dataclasses import dataclass
from decimal import Decimal

from .config import (
    Clause,
    Condition,
    FindingRule,
    Indicator,
    Relation,
    RootCauseConfig,
    Scalar,
)
from .events import Evidence, Fact, Finding, Observation, Recovery


class WorkLimit(RuntimeError):
    """The configured budget cannot complete the current search."""


class RuleFailure(RuntimeError):
    """A rule cannot produce a safe decision for the current observation."""


@dataclass
class Budget:
    limit: int
    spent: int = 0
    rules_evaluated: int = 0

    def check(self) -> None:
        if self.spent >= self.limit:
            raise WorkLimit()
        self.spent += 1


def _compare(actual: Scalar, condition: Condition) -> bool:
    expected = condition.value
    if condition.op == "eq":
        return type(actual) is type(expected) and actual == expected
    if condition.op == "ne":
        return type(actual) is type(expected) and actual != expected
    if isinstance(actual, Decimal) and isinstance(expected, Decimal):
        match condition.op:
            case "lt":
                return actual < expected
            case "le":
                return actual <= expected
            case "gt":
                return actual > expected
            case "ge":
                return actual >= expected
    raise RuleFailure("invalid typed predicate")


def predicate_result(observation: Observation, predicates: tuple[Condition, ...], budget: Budget) -> bool | None:
    missing = False
    for condition in predicates:
        budget.check()
        fact = observation.facts.get(condition.field)
        if fact is None:
            missing = True
        elif not _compare(fact.value, condition):
            return False
    return None if missing else True


def _proof(observation: Observation, rule: FindingRule | Indicator, condition: str, role: str,
           fact: Fact) -> Evidence:
    return Evidence(observation.event_id, fact.source, fact.reference, condition, rule.id, rule.version, role,
                    observation.assignment.conflict)


def _predicate_proof(observation: Observation, predicates: tuple[Condition, ...], rule: FindingRule | Indicator,
                     label: str, role: str) -> tuple[Evidence, ...]:
    return tuple(_proof(observation, rule, f"{label}.{i}", role, observation.facts[predicate.field])
                 for i, predicate in enumerate(predicates, 1))


def _relation_result(anchor: Observation, related: Observation, relation: Relation) -> bool | None:
    match relation.kind:
        case "correlation_parent":
            if related.event_id in anchor.assignment.parents:
                return True
            return None if anchor.assignment.detail_limited else False
        case "application_before":
            left, right = anchor.application_at, related.application_at
            return right < left if left is not None and right is not None else None
        case "same_value" | "declared_dependency":
            first, second = anchor.facts.get(relation.anchor_field), related.facts.get(relation.related_field)
            if first is None or second is None:
                return None
            if relation.kind == "same_value":
                return type(first.value) is type(second.value) and first.value == second.value
            return (isinstance(first.value, str) and isinstance(second.value, str)
                    and (first.value, second.value) in relation.pairs)
        case _:
            raise RuleFailure("unsupported relationship")


def _relations_result(anchor: Observation, related: Observation, clause: Clause, budget: Budget) -> bool | None:
    missing = False
    for relation in clause.relations:
        budget.check()
        result = _relation_result(anchor, related, relation)
        if result is False:
            return False
        missing |= result is None
    return None if missing else True


def _relations_proof(anchor: Observation, related: Observation, rule: FindingRule,
                     clause: Clause, role: str) -> tuple[Evidence, ...]:
    result: list[Evidence] = []
    for i, relation in enumerate(clause.relations, 1):
        condition = f"{clause.id}.relation.{i}"
        if relation.kind in ("same_value", "declared_dependency"):
            result.extend((_proof(anchor, rule, condition, role, anchor.facts[relation.anchor_field]),
                           _proof(related, rule, condition, role, related.facts[relation.related_field])))
        if relation.kind != "same_value":
            source = {"declared_dependency": "configuration", "correlation_parent": "correlation",
                      "application_before": "event"}[relation.kind]
            reference = "event_timestamp" if relation.kind == "application_before" else relation.kind
            marker = Fact(True, source, reference)
            result.extend((_proof(anchor, rule, condition, role, marker), _proof(related, rule, condition, role, marker)))
    return tuple(result)


@dataclass(frozen=True)
class Match:
    anchor: Observation
    proof: tuple[Evidence, ...]


def _related_for(anchor: Observation, rows: tuple[Observation, ...], clause: Clause,
                 budget: Budget) -> tuple[Observation | None, bool]:
    missing = False
    for related in rows:
        budget.check()
        if related.event_id == anchor.event_id:
            continue
        selected = predicate_result(related, clause.related, budget)
        if selected is False:
            continue
        relation = _relations_result(anchor, related, clause, budget)
        if relation is True and selected is True:
            return related, missing
        if relation is not False:
            missing = True
    return None, missing


def _matches(rows: tuple[Observation, ...], rule: FindingRule, clause: Clause, budget: Budget, *,
             wanted: set[str] | None = None, opposing: bool = False) -> tuple[dict[str, list[Match]], bool]:
    hits: dict[str, list[Match]] = {}
    missing = False
    role = "contradicting" if opposing else "supporting"
    for anchor in rows:
        budget.check()
        subject = anchor.facts.get(rule.subject)
        key = subject.value if subject is not None else None
        if isinstance(key, str) and ((wanted is not None and key not in wanted) or (key in hits and not opposing)):
            continue
        selected = predicate_result(anchor, clause.anchor, budget)
        if selected is False:
            continue
        if selected is None or subject is None or not isinstance(key, str):
            missing = True
            continue
        related: Observation | None = None
        if clause.related:
            related, uncertain = _related_for(anchor, rows, clause, budget)
            if related is None:
                missing |= uncertain
                continue
        proof = (*_predicate_proof(anchor, clause.anchor, rule, f"{clause.id}.anchor", role),
                 _proof(anchor, rule, f"{clause.id}.subject", role, subject))
        if related is not None:
            proof += (*_predicate_proof(related, clause.related, rule, f"{clause.id}.related", role),
                      *_relations_proof(anchor, related, rule, clause, role))
        hits.setdefault(key, []).append(Match(anchor, tuple(dict.fromkeys(proof))))
    return hits, missing


def _find_rule(rows: tuple[Observation, ...], rule: FindingRule, budget: Budget, *,
               incomplete_view: bool) -> tuple[list[Finding], bool]:
    supported, missing = _matches(rows, rule, rule.support, budget)
    if not supported:
        return [], missing
    proof: dict[str, list[Evidence]] = {key: list(matches[0].proof) for key, matches in supported.items()}
    levels = dict.fromkeys(supported, 0)
    bases = {key: [rule.support.id] for key in supported}
    opposing: dict[str, list[Evidence]] = {key: [] for key in supported}
    wanted = set(supported)
    for level, clause in enumerate((rule.moderate_when, rule.strong_when), 1):
        if clause is None:
            continue
        matched, uncertain = _matches(rows, rule, clause, budget, wanted=wanted)
        missing |= uncertain
        for key, matches in matched.items():
            levels[key] = level
            bases[key].append(clause.id)
            proof[key].extend(matches[0].proof)
    opposition_unknown = False
    for clause in rule.contradicts:
        matched, uncertain = _matches(rows, rule, clause, budget, wanted=wanted, opposing=True)
        opposition_unknown |= uncertain
        for key, matches in matched.items():
            bases[key].append(clause.id)
            opposing[key].extend(item for match in matches for item in match.proof)
    findings: list[Finding] = []
    for key, matches in supported.items():
        contradiction = tuple(dict.fromkeys(opposing[key]))
        support = tuple(dict.fromkeys(proof[key]))
        incomplete = incomplete_view or opposition_unknown
        level = max(0, levels[key] - bool(contradiction))
        if incomplete:
            level = min(level, 1)
        qualified = incomplete or bool(contradiction) or any(row.membership_conflict for row in support)
        strength = ("limited", "moderate", "strong")[level] if rule.kind != "symptom" else None
        findings.append(Finding(rule.kind, rule.scope, matches[0].anchor.event_id, rule.id, rule.version, support,
                                contradiction, qualified, strength, tuple(bases[key])))
    return findings, missing or opposition_unknown


@dataclass(frozen=True)
class Findings:
    rows: tuple[Finding, ...]
    missing: bool
    work_exhausted: bool


def _unmapped_may_affect(rule: FindingRule, unmapped: tuple[Observation, ...], budget: Budget) -> bool:
    for row in unmapped:
        for clause in (rule.support, rule.moderate_when, rule.strong_when, *rule.contradicts):
            if clause is None:
                continue
            if predicate_result(row, clause.anchor, budget) is not False:
                return True
            if clause.related and predicate_result(row, clause.related, budget) is not False:
                return True
    return False


def find_causes(rules: tuple[FindingRule, ...], rows: tuple[Observation, ...],
                operation_rows: tuple[Observation, ...] | None, budget: Budget, *,
                partial: bool, unmapped: tuple[Observation, ...]) -> Findings:
    findings: list[Finding] = []
    missing = False
    for rule in rules:
        in_operation = rule.scope == "operation"
        candidates = operation_rows if in_operation else rows
        if candidates is None:
            missing = True
            continue
        budget.rules_evaluated += 1
        try:
            uncertain_operation = in_operation and _unmapped_may_affect(rule, unmapped, budget)
            results, maybe_missing = _find_rule(candidates, rule, budget,
                                               incomplete_view=partial or uncertain_operation)
        except WorkLimit:
            return Findings(tuple(findings), missing, True)
        findings.extend(results)
        missing |= maybe_missing or uncertain_operation
    return Findings(tuple(findings), missing, False)


@dataclass(frozen=True)
class ObservedIndicator:
    rule: Indicator
    observation: Observation

    def evidence(self, role: str) -> tuple[Evidence, ...]:
        return _predicate_proof(self.observation, self.rule.when, self.rule, "when", role)

    def order_evidence(self, role: str) -> Evidence:
        return _proof(self.observation, self.rule, "supersedes.application_before", role,
                      Fact(True, "event", "event_timestamp"))


def _superseding_successes(successes: list[ObservedIndicator], failures: list[ObservedIndicator],
                           budget: Budget) -> tuple[list[ObservedIndicator], tuple[Evidence, ...]]:
    unresolved: list[ObservedIndicator] = []
    proof: list[Evidence] = []
    eligible = [hit for hit in successes if hit.rule.supersedes and hit.observation.application_at is not None]
    for failure in failures:
        succeeds = None
        earlier = failure.observation.application_at
        if earlier is not None:
            for hit in eligible:
                budget.check()
                later = hit.observation.application_at
                if failure.rule.id in hit.rule.supersedes and later is not None and earlier < later:
                    succeeds = hit
                    break
        if succeeds is None:
            unresolved.append(failure)
        else:
            proof.extend((*succeeds.evidence("success"), succeeds.order_evidence("success"),
                          *failure.evidence("superseded"), failure.order_evidence("superseded")))
    return unresolved, tuple(dict.fromkeys(proof))


def assess_recovery(config: RootCauseConfig, carrier: Observation, rows: tuple[Observation, ...],
                    budget: Budget, *, partial: bool) -> Recovery:
    if not config.recovery_enabled:
        return Recovery("not_assessed", "disabled")
    try:
        return _recover(config, carrier, rows, budget, partial=partial)
    except WorkLimit:
        return Recovery("unknown", "work_limit")


def _recover(config: RootCauseConfig, carrier: Observation, rows: tuple[Observation, ...],
             budget: Budget, *, partial: bool) -> Recovery:
    applicable = predicate_result(carrier, config.applicable_when, budget)
    if applicable is False:
        return Recovery("not_assessed", "not_applicable")
    if applicable is None:
        return Recovery("unknown", "missing_evidence")
    mapped = config.operation_field is not None
    if mapped and carrier.operation is None:
        return Recovery("unknown", "missing_operation")
    successes: list[ObservedIndicator] = []
    failures: list[ObservedIndicator] = []
    active: list[ObservedIndicator] = []
    missing_terminal = False
    missing_active = False
    for indicator in config.indicators:
        budget.rules_evaluated += 1
        for row in rows:
            budget.check()
            if mapped and row.operation is not None and row.operation != carrier.operation:
                continue
            matched = predicate_result(row, indicator.when, budget)
            if matched is False:
                continue
            if matched is None or (mapped and row.operation is None):
                if indicator.kind == "active":
                    missing_active = True
                else:
                    missing_terminal = True
                continue
            item = ObservedIndicator(indicator, row)
            if indicator.kind == "recovery_success":
                successes.append(item)
            elif indicator.kind == "terminal_failure":
                failures.append(item)
            else:
                active.append(item)
    unresolved, superseded = _superseding_successes(successes, failures, budget)
    if unresolved and successes:
        return Recovery("unknown", "terminal_conflict",
                        (*successes[0].evidence("success"), *unresolved[0].evidence("failure")))
    if partial:
        return Recovery("unknown", "history_gap")
    if missing_terminal:
        return Recovery("unknown", "missing_evidence")
    if superseded:
        return Recovery("recovered", "superseding_success", superseded)
    if successes:
        return Recovery("recovered", "success_indicator", successes[0].evidence("success"))
    if unresolved:
        return Recovery("failed", "terminal_failure", unresolved[0].evidence("failure"))
    if active:
        return Recovery("ongoing", "active_indicator", active[0].evidence("active"))
    return Recovery("unknown", "missing_evidence" if missing_active else "no_indicator")
