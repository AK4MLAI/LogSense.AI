import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType

from .. import event_codec
from ..event_codec import InvalidInput, JsonObject, parse_utc_timestamp
from ..event_evidence import OUTCOMES, _excluded_fields, object_or_empty
from .config import ADDITION, RootCauseConfig, Scalar, bounded_text, scalar

VERSION = "1.0"
STATUSES = ("analyzed", "no_findings", "insufficient_evidence", "not_analyzed")
_GROUP_REF = re.compile(r"cg-[0-9a-f]{64}")
_UPSTREAM_RULE_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")
_FINDING_REF = re.compile(r"pf-[0-9a-f]{64}")
_UUID = re.compile(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", re.IGNORECASE | re.ASCII)


@dataclass(frozen=True)
class Assignment:
    ref: str
    relation: str
    count: int
    conflict: bool
    detail_limited: bool
    parents: frozenset[str]

    def as_json(self, operation_basis: str | None) -> JsonObject:
        scope: JsonObject = {"group_ref": self.ref, "membership": self.relation,
                             "membership_conflict": self.conflict}
        if operation_basis is not None:
            scope["operation_basis"] = operation_basis
        return scope


@dataclass(frozen=True)
class Fact:
    value: Scalar
    source: str
    reference: str


@dataclass(frozen=True)
class Observation:
    event_id: str
    assignment: Assignment
    ingested_at: datetime
    application_at: datetime | None
    operation: str | None
    facts: Mapping[str, Fact]


@dataclass(frozen=True)
class Evidence:
    event_id: str
    source: str
    reference: str
    condition_id: str
    rule_id: str
    rule_version: str
    role: str
    membership_conflict: bool

    def as_json(self) -> JsonObject:
        return {"event_id": self.event_id, "source": self.source, "reference": self.reference,
                "condition_id": self.condition_id, "rule_id": self.rule_id, "rule_version": self.rule_version,
                "role": self.role, "membership_conflict": self.membership_conflict}


@dataclass(frozen=True)
class Finding:
    kind: str
    scope: str
    subject_event_id: str
    rule_id: str
    rule_version: str
    supporting: tuple[Evidence, ...]
    contradicting: tuple[Evidence, ...]
    qualified: bool
    strength: str | None = None
    basis: tuple[str, ...] = ()

    def as_json(self) -> JsonObject:
        block: JsonObject = {
            "type": self.kind, "scope": self.scope, "subject_event_id": self.subject_event_id,
            "rule_id": self.rule_id, "rule_version": self.rule_version, "qualified": self.qualified,
            "supporting_evidence": [item.as_json() for item in self.supporting],
            "contradicting_evidence": [item.as_json() for item in self.contradicting],
        }
        if self.strength is not None:
            block["strength"] = {"level": self.strength, "basis": list(self.basis)}
        return block


@dataclass(frozen=True)
class Recovery:
    status: str
    reason: str
    evidence: tuple[Evidence, ...] = ()

    def with_budget(self, slots: int) -> "Recovery":
        if len(self.evidence) <= slots:
            return self
        return Recovery("unknown", "evidence_limit")


def decode_event(wire: bytes | None) -> JsonObject:
    return event_codec.decode_event(wire, addition=ADDITION, base_only=True)


def _uuid(value: object) -> str | None:
    return value.lower() if isinstance(value, str) and _UUID.fullmatch(value) else None


def read_assignment(event: JsonObject) -> tuple[Assignment | None, str | None]:
    raw = event.get("correlation")
    if raw is None:
        return None, "correlation_missing"
    block = object_or_empty(raw)
    if block.get("correlation_version") != VERSION:
        return None, "correlation_unsupported"
    status, reason = block.get("status"), block.get("reason")
    opening = (status, reason) == ("incomplete", "awaiting_peer")
    if not opening and (status, reason) != ("confirmed", "confirmed_match"):
        return None, "correlation_unassigned"
    group = object_or_empty(block.get("group"))
    ref, relation, count = group.get("ref"), group.get("relation"), group.get("member_count")
    first = parse_utc_timestamp(group.get("first_observed_at"))
    last = parse_utc_timestamp(group.get("last_observed_at"))
    retention, limited, conflict = group.get("retention_seconds"), group.get("detail_limited"), block.get("conflict")
    omitted, evidence = block.get("omitted_evidence"), block.get("evidence")
    expected_relation = "opening_member" if opening else "member"
    if (not isinstance(ref, str) or not _GROUP_REF.fullmatch(ref) or relation != expected_relation
            or type(count) is not int or (count != 1 if opening else count < 2)
            or first is None or last is None or last < first or type(retention) is not int or retention < 1
            or not isinstance(limited, bool) or not isinstance(conflict, bool)
            or type(omitted) is not int or omitted < 0 or not isinstance(evidence, list)
            or (conflict and (opening or block.get("conflict_policy") != "prefer_precedence"))):
        return None, "correlation_unsupported"
    parents: set[str] = set()
    invalid_detail = False
    assigned = False
    # Bound relationship extraction; a larger upstream list is not complete in this view.
    for raw_item in evidence[:64]:
        item = object_or_empty(raw_item)
        kind, rule_id = item.get("kind"), item.get("rule_id")
        witness = _uuid(item.get("witness_event_id"))
        usable = (item.get("group_ref") == ref and item.get("rule_version") == VERSION
                  and isinstance(rule_id, str) and _UPSTREAM_RULE_ID.fullmatch(rule_id) is not None)
        if usable and ((opening and kind == "opening")
                       or (not opening and kind in ("exact", "composite", "parent_child") and witness is not None)):
            assigned = True
        if kind == "parent_child":
            if usable and not opening and witness is not None:
                parents.add(witness)
            else:
                invalid_detail = True
    if not assigned:
        return None, "correlation_unsupported"
    return Assignment(ref, expected_relation, count, conflict,
                      limited or omitted > 0 or len(evidence) > 64 or invalid_detail, frozenset(parents)), None


def _novelty(event: JsonObject, event_id: str) -> str | None:
    pattern = object_or_empty(event.get("pattern_analysis"))
    findings = pattern.get("findings")
    if pattern.get("pattern_analysis_version") != VERSION or not isinstance(findings, list):
        return None
    candidates: list[str] = []
    for raw in findings:
        item = object_or_empty(raw)
        detail = object_or_empty(item.get("detail"))
        ref = item.get("finding_id")
        if (item.get("detector") == "novelty" and item.get("finding_type") == "first_seen"
                and item.get("key_version") == VERSION and _uuid(detail.get("first_event_id")) == event_id
                and isinstance(ref, str) and _FINDING_REF.fullmatch(ref)):
            candidates.append(ref)
    return min(candidates, default=None)


def observe(event: JsonObject, assignment: Assignment, config: RootCauseConfig) -> Observation:
    event_id = _uuid(event.get("event_id"))
    ingested = parse_utc_timestamp(event.get("ingested_at"))
    if event_id is None or ingested is None:
        raise InvalidInput("invalid_envelope")
    parsed = object_or_empty(event.get("parsed"))
    attributes = object_or_empty(event.get("attributes"))
    identity = object_or_empty(event.get("identity"))
    dimensions = object_or_empty(identity.get("dimensions")) if identity.get("identity_version") == VERSION else {}
    semantic = object_or_empty(event.get("semantic"))
    if semantic.get("semantic_version") != VERSION:
        semantic = {}
    extracted = object_or_empty(semantic.get("attributes"))
    disputes = _excluded_fields(semantic.get("conflicts"), "field")
    errors = _excluded_fields(semantic.get("extraction_issues"), "attribute", only_errors=True)
    novelty = _novelty(event, event_id) if any(spec.path[0] == "pattern" for spec in config.facts) else None
    facts: dict[str, Fact] = {}
    for spec in config.facts:
        family, name, *rest = spec.path
        value: object = None
        origin, reference = family, spec.alias
        if family == "identity":
            dimension = object_or_empty(dimensions.get(name))
            if dimension.get("status") == "resolved":
                value = dimension.get("value")
        elif family == "semantic":
            if rest:
                if rest[0] not in disputes and rest[0] not in errors:
                    value = extracted.get(rest[0])
            elif name not in disputes:
                value = semantic.get(name)
                if name == "outcome" and value not in OUTCOMES:
                    value = None
            if value == "unknown":
                value = None
        elif family == "attributes":
            origin = "event"
            value = attributes.get(name)
        elif family == "parsed" and spec.capture is not None and spec.group is not None:
            origin = "event"
            text = bounded_text(parsed.get(name), 4096)
            if text is not None and (match := spec.capture.search(text)) is not None:
                value = match.group(spec.group)
        elif family == "pattern" and novelty is not None:
            origin, reference, value = "pattern_analysis", novelty, True
        typed = scalar(value, spec.kind)
        if typed is not None:
            facts[spec.alias] = Fact(typed, origin, reference)
    operation_fact = facts.get(config.operation_field) if config.operation_field is not None else None
    operation = operation_fact.value if operation_fact is not None else None
    return Observation(event_id, assignment, ingested, parse_utc_timestamp(parsed.get("event_timestamp")),
                       operation if isinstance(operation, str) else None, MappingProxyType(facts))


def snapshot(status: str, reason: str, recovery: Recovery, *, assignment: Assignment | None = None,
             operation_basis: str | None = None, limitations: set[str] | None = None,
             history_partial: bool = False, expired: int = 0, evicted: int = 0,
             findings: tuple[Finding, ...] = (), omitted: int = 0) -> JsonObject:
    block: JsonObject = {
        "root_cause_analysis_version": VERSION, "status": status, "reason": reason,
        "findings": [item.as_json() for item in findings],
        "recovery": {"status": recovery.status, "reason": recovery.reason,
                     "evidence": [item.as_json() for item in recovery.evidence]},
        "limitations": sorted(limitations or ()), "history_partial": history_partial,
        "lifecycle": {"expired_scopes": expired, "evicted_scopes": evicted}, "omitted_findings": omitted,
    }
    if assignment is not None:
        block["scope"] = assignment.as_json(operation_basis)
    return block


def fit_findings(findings: tuple[Finding, ...], slots: int) -> tuple[tuple[Finding, ...], int]:
    kept: list[Finding] = []
    for finding in findings:
        required = len(finding.supporting) + len(finding.contradicting)
        if required <= slots:
            kept.append(finding)
            slots -= required
    return tuple(kept), len(findings) - len(kept)
