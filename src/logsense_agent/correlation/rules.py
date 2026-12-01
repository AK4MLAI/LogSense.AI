from dataclasses import dataclass

from .config import Rule
from .events import Observation, Provenance
from .state import CorrelationState, Group, Projection, RuleKey, Witness


class RuleFailure(RuntimeError):
    """A rule evaluation failed without a safe decision."""


@dataclass(frozen=True)
class Match:
    rule: Rule
    group: Group
    witness: Witness
    sources: tuple[Provenance, ...]
    incompatible_trace: bool


def _key(rule: Rule, obs: Observation, kinds: tuple[str, ...]) -> tuple[RuleKey, Witness] | None:
    if any(kind not in obs.identifiers for kind in kinds):
        return None
    values = tuple(obs.identifiers[kind] for kind in kinds)
    return ((rule.id, tuple(value.value for value in values)),
            Witness(obs.event_id, tuple(source for value in values for source in value.sources)))


def admission_keys(rules: tuple[Rule, ...], obs: Observation) -> dict[RuleKey, Witness]:
    keys: dict[RuleKey, Witness] = {}
    for rule in rules:
        kinds = ("trace_id", "span_id") if rule.kind == "parent_child" else rule.identifiers
        if (item := _key(rule, obs, kinds)) is not None:
            key, witness = item
            keys[key] = witness
    return keys


def opening_rule(rules: tuple[Rule, ...], obs: Observation) -> tuple[Rule, Witness] | None:
    for rule in rules:
        if rule.opens_group and (item := _key(rule, obs, rule.identifiers)) is not None:
            return rule, item[1]
    return None


def matches_for(
    rules: tuple[Rule, ...], state: CorrelationState, view: Projection, obs: Observation,
    *, qualified: bool = False,
) -> tuple[Match, ...]:
    matches: list[Match] = []
    for rule in rules:
        if (rule.kind == "time_bounded") != qualified:
            continue
        kinds = rule.identifiers
        if rule.kind == "parent_child":
            child, parent = obs.identifiers.get("span_id"), obs.identifiers.get("parent_span_id")
            if child is None or parent is None or child.value == parent.value:
                continue
            kinds = ("trace_id", "parent_span_id")
        if (item := _key(rule, obs, kinds)) is None:
            continue
        key, input_witness = item
        sources = input_witness.sources
        if rule.kind == "parent_child":
            sources = (*sources, *obs.identifiers["span_id"].sources)
        trace = obs.identifiers.get("trace_id")
        for group, witness in state.candidates(view, key):
            if qualified:
                stamp, limit = obs.time, rule.max_difference_seconds
                if stamp is None or limit is None:
                    raise RuleFailure("missing_time_condition")
                if abs((stamp.value - group.last.value).total_seconds()) >= limit:
                    continue
            mismatch = trace is not None and group.trace is not None and trace.value != group.trace
            if mismatch and trace is not None:
                extra_sources = tuple(dict.fromkeys((*sources, *trace.sources)))
                matches.append(Match(rule, group, witness, extra_sources, True))
            else:
                matches.append(Match(rule, group, witness, sources, False))
    return tuple(matches)


def choose(matches: tuple[Match, ...], policy: str) -> tuple[Match | None, str | None]:
    if not matches:
        return None, None
    has_disqualified = any(match.incompatible_trace for match in matches)
    if not has_disqualified and len({match.group.ref for match in matches}) == 1:
        return matches[0], None
    conflict = "trace_conflict" if has_disqualified else "competing_candidates"
    if policy == "prefer_precedence":
        top = matches[0].rule.priority
        eligible = {match.group.ref: match for match in matches
                    if match.rule.priority == top and not match.incompatible_trace}
        if len(eligible) == 1:
            return next(iter(eligible.values())), conflict
    return None, conflict


def has_partial_rule(rules: tuple[Rule, ...], obs: Observation) -> bool:
    known = set(obs.identifiers)
    return any(rule.kind == "composite" and bool(known.intersection(rule.identifiers))
               and not known.issuperset(rule.identifiers) for rule in rules)
