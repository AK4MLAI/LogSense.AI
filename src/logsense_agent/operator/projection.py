import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from uuid import UUID

import simplejson

from ..event_codec import InvalidInput, JsonObject, decode_event, parse_utc_timestamp

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,95}\Z")
_GROUP_REF = re.compile(r"cg-[a-f0-9]{64}\Z")
_FINDING_REF = re.compile(r"pf-[a-f0-9]{64}\Z")
_DIMENSIONS = ("application", "service", "component", "environment")
_SEMANTIC = ("event_type", "category", "action", "outcome")
_ROLES = ("supporting", "contradicting", "success", "failure", "superseded", "active")
_ROOT_REASONS = {
    "analyzed": ("matched",),
    "no_findings": ("no_rule_match",),
    "insufficient_evidence": ("missing_scope", "missing_evidence", "late", "history_gap", "evidence_limit", "work_limit"),
    "not_analyzed": ("disabled", "rule_failure", "state_failure"),
}
_RECOVERY_REASONS = {
    "recovered": ("success_indicator", "superseding_success"),
    "failed": ("terminal_failure",),
    "ongoing": ("active_indicator",),
    "unknown": ("terminal_conflict", "no_indicator", "missing_scope", "missing_operation", "missing_evidence",
                "late", "history_gap", "evidence_limit", "work_limit", "analysis_failure"),
    "not_assessed": ("disabled", "not_applicable"),
}
_CORRELATION_REASONS = {
    "confirmed": ("confirmed_match",),
    "probable": ("qualified_match",),
    "ambiguous": ("competing_candidates", "identifier_conflict", "trace_conflict"),
    "incomplete": ("awaiting_peer", "missing_scope", "missing_time", "late", "unresolved_parent",
                   "missing_rule_evidence", "scope_limit", "identifier_limit"),
    "uncorrelated": ("no_usable_identifier", "no_matching_rule"),
    "not_analyzed": ("disabled", "rule_failure", "state_failure"),
}
_PATTERN_TYPES = {
    "frequency": ("frequency_increase", "frequency_decrease"),
    "novelty": ("first_seen",),
    "distribution": ("distribution_change",),
    "co_occurrence": ("co_occurrence",),
}
_KNOWN_FACTS = frozenset({"collected_at", "ingested_at", "parsed.event_timestamp", "correlation.group",
                          *(f"semantic.{name}" for name in _SEMANTIC), *(f"identity.{name}" for name in _DIMENSIONS)})


@dataclass(frozen=True)
class Link:
    event_id: str
    field: str | None
    role: str
    finding_ref: str | None = None


@dataclass(frozen=True)
class Finding:
    id: str
    kind: str
    type: str
    time: int
    anchor: int
    environment: str | None
    filters: dict[str, str]
    detail: JsonObject
    links: tuple[Link, ...]


@dataclass(frozen=True)
class Projection:
    generation: str
    event_id: str
    anchor: int
    environment: str | None
    fields: JsonObject
    findings: tuple[Finding, ...]
    optional_invalid: tuple[str, ...]


def utc_micros(value: object) -> int:
    parsed = parse_utc_timestamp(value)
    if parsed is None:
        raise InvalidInput("invalid_timestamp")
    delta = parsed - _EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def format_utc(value: int) -> str:
    return (_EPOCH + timedelta(microseconds=value)).isoformat().replace("+00:00", "Z")


def _object(value: object) -> JsonObject:
    if not isinstance(value, dict):
        raise InvalidInput("invalid_result")
    return value


def _optional_object(value: object) -> JsonObject:
    return value if isinstance(value, dict) else {}


def _array(value: object, max_items: int) -> list[object]:
    if not isinstance(value, list) or len(value) > max_items:
        raise InvalidInput("invalid_result")
    return value


def _text(value: object, pattern: re.Pattern[str] = _IDENTIFIER) -> str:
    if not isinstance(value, str) or not pattern.fullmatch(value):
        raise InvalidInput("invalid_result")
    return value


def _safe_label(value: object) -> str | None:
    if isinstance(value, str) and 0 < len(value) <= 256 and value.isprintable():
        return value
    return None


def _uuid(value: object) -> str:
    if isinstance(value, str):
        try:
            result = str(UUID(value))
        except ValueError:
            pass
        else:
            if result == value.lower():
                return result
    raise InvalidInput("invalid_result")


def _choice(value: object, options: tuple[str, ...]) -> str:
    if not isinstance(value, str) or value not in options:
        raise InvalidInput("invalid_result")
    return value


def _decision(block: JsonObject, reasons: dict[str, tuple[str, ...]]) -> tuple[str, str]:
    state = _choice(block.get("status"), tuple(reasons))
    return state, _choice(block.get("reason"), reasons[state])


def _flag(value: object) -> bool:
    if not isinstance(value, bool):
        raise InvalidInput("invalid_result")
    return value


def _count(value: object) -> int:
    if type(value) is not int or value < 0:
        raise InvalidInput("invalid_result")
    return value


def _digest(*value: object) -> str:
    encoded = simplejson.dumps(value, use_decimal=True, sort_keys=True, ensure_ascii=False,
                               allow_nan=False, separators=(",", ":")).encode("utf-8")
    return sha256(encoded).hexdigest()


def pattern_key(generation: str, reference: str) -> str:
    return _digest(generation, "pattern_analysis", "1.0", reference)


def _identity(event: JsonObject) -> dict[str, str]:
    identity = _optional_object(event.get("identity"))
    if identity.get("identity_version") != "1.0":
        return {}
    dimensions = _optional_object(identity.get("dimensions"))
    result: dict[str, str] = {}
    for name in _DIMENSIONS:
        dimension = _optional_object(dimensions.get(name))
        if dimension.get("status") == "resolved" and (value := _safe_label(dimension.get("value"))) is not None:
            result[name] = value
    return result


def _facts(event: JsonObject, dims: dict[str, str]) -> JsonObject:
    result: JsonObject = {f"identity.{key}": value for key, value in dims.items()}
    for key in ("collected_at", "ingested_at"):
        result[key] = event[key]
    observed = _optional_object(event.get("parsed")).get("event_timestamp")
    if parse_utc_timestamp(observed) is not None:
        result["parsed.event_timestamp"] = observed
    semantic = _optional_object(event.get("semantic"))
    if semantic.get("semantic_version") == "1.0":
        for key in _SEMANTIC:
            if (value := _safe_label(semantic.get(key))) is not None:
                result[f"semantic.{key}"] = value
    return result


def _row(kind: str, subtype: str, key: str, moment: int, anchor: int, dims: dict[str, str],
         detail: JsonObject, links: tuple[Link, ...]) -> Finding:
    public = {"id": key, "kind": kind, "type": subtype, "time": format_utc(moment), **detail}
    if dims:
        scope = _optional_object(public.get("scope"))
        public["scope"] = {**dims, **scope}
    filters = {**dims, "type": subtype}
    for name in ("status", "severity", "correlation_group", "root_cause_status", "recovery_status"):
        if isinstance(value := detail.get(name), str):
            filters[name] = value
    return Finding(key, kind, subtype, moment, anchor, dims.get("environment"), filters, public, links)


def _links(value: object, roles: tuple[str, ...]) -> tuple[Link, ...]:
    result = []
    for raw in _array(value, 64):
        item = _object(raw)
        role = _choice(item.get("role"), roles)
        source = _choice(item.get("source"), ("event", "identity", "semantic", "pattern_analysis", "correlation", "configuration"))
        ref = _text(item.get("reference"))
        for name in ("rule_id", "rule_version", "condition_id"):
            _text(item.get(name))
        _flag(item.get("membership_conflict"))
        target = _uuid(item.get("event_id"))
        explicit_pattern = ref if source == "pattern_analysis" and _FINDING_REF.fullmatch(ref) else None
        aliases = {"event.ingested_at": "ingested_at", "event.collected_at": "collected_at",
                   "event.event_timestamp": "parsed.event_timestamp", "correlation.group_ref": "correlation.group"}
        field = aliases.get(ref, ref)
        if explicit_pattern:
            field = "pattern.finding"
        result.append(Link(target, field if explicit_pattern or field in _KNOWN_FACTS else None, role, explicit_pattern))
    return tuple(result)


def _root_rows(value: object, generation: str, carrier: str, moment: int, anchor: int,
               dims: dict[str, str]) -> tuple[Finding, ...]:
    block = _object(value)
    if block.get("root_cause_analysis_version") != "1.0":
        raise InvalidInput("unsupported_analysis_result")
    state, reason = _decision(block, _ROOT_REASONS)
    causes = _array(block.get("findings"), 64)
    if bool(causes) != (state == "analyzed") or ("scope" not in block and state in ("analyzed", "no_findings")):
        raise InvalidInput("invalid_result")
    recovery = _object(block.get("recovery"))
    recovery_state, recovery_reason = _decision(recovery, _RECOVERY_REASONS)
    links = _links(recovery.get("evidence"), _ROLES[2:])
    required = {"success_indicator": {"success"}, "superseding_success": {"success", "superseded"},
                "terminal_failure": {"failure"}, "active_indicator": {"active"}, "terminal_conflict": {"success", "failure"}}
    if not required.get(recovery_reason, set()) <= {link.role for link in links} or (recovery_state == "not_assessed" and links):
        raise InvalidInput("invalid_result")
    limitations = [_text(label) for label in _array(block.get("limitations"), 32)]
    lifecycle = _object(block.get("lifecycle"))
    detail: JsonObject = {
        "version": "1.0", "root_cause_status": state, "analysis_reason": reason, "recovery_status": recovery_state,
        "limitations": limitations, "history_partial": _flag(block.get("history_partial")),
        "omitted_findings": _count(block.get("omitted_findings")),
        "lifecycle": {key: _count(lifecycle.get(key)) for key in ("expired_scopes", "evicted_scopes")},
    }
    if "scope" in block:
        scope = _object(block["scope"])
        ref = _text(scope.get("group_ref"), _GROUP_REF)
        group: JsonObject = {"group_ref": ref, "membership": _choice(scope.get("membership"), ("opening_member", "member")),
                             "membership_conflict": _flag(scope.get("membership_conflict"))}
        if "operation_basis" in scope:
            group["operation_basis"] = _choice(scope["operation_basis"], ("group", "mapped"))
        detail.update(correlation_group=ref, scope=group)
    elif recovery_state not in ("unknown", "not_assessed"):
        raise InvalidInput("invalid_result")

    snapshot = _digest(generation, carrier, "root_cause_analysis", block)
    rows = [_row("recovery", "recovery_assessment", _digest(snapshot, "recovery"), moment, anchor, dims,
                 {**detail, "status": recovery_state, "reason": recovery_reason}, links)]
    evidence_count = len(links)
    for raw in causes:
        finding = _object(raw)
        subtype = _choice(finding.get("type"), ("candidate_cause", "contributing_condition", "symptom"))
        scope_kind = _choice(finding.get("scope"), ("group", "operation"))
        witness = _uuid(finding.get("subject_event_id"))
        rule, version = (_text(finding.get(k)) for k in ("rule_id", "rule_version"))
        safe: JsonObject = {**detail, "status": state, "scope_kind": scope_kind, "rule_id": rule,
                            "rule_version": version, "qualified": _flag(finding.get("qualified"))}
        if subtype != "symptom":
            strength = _object(finding.get("strength"))
            basis = [_text(item) for item in _array(strength.get("basis"), 9)]
            if not basis:
                raise InvalidInput("invalid_result")
            safe["strength"] = {"level": _choice(strength.get("level"), ("limited", "moderate", "strong")), "basis": basis}
        support = _links(finding.get("supporting_evidence"), ("supporting",))
        contradiction = _links(finding.get("contradicting_evidence"), ("contradicting",))
        evidence_count += len(support) + len(contradiction)
        if not support or evidence_count > 64:
            raise InvalidInput("invalid_result")
        key = _digest(snapshot, subtype, scope_kind, witness, rule, version)
        rows.append(_row("cause", subtype, key, moment, anchor, dims, safe, (*support, *contradiction)))
    if len({row.id for row in rows}) != len(rows):
        raise InvalidInput("invalid_result")
    return tuple(rows)


def _correlation(value: object, generation: str, carrier: str, moment: int, anchor: int,
                 dims: dict[str, str]) -> Finding | None:
    block = _object(value)
    if block.get("correlation_version") != "1.0":
        raise InvalidInput("unsupported_analysis_result")
    status, reason = _decision(block, _CORRELATION_REASONS)
    evidence_items = _array(block.get("evidence"), 1024)
    raw_group = _optional_object(block.get("group"))
    detail: JsonObject = {"version": "1.0", "status": status, "reason": reason, "conflict": _flag(block.get("conflict")),
                          "history_truncated": _flag(block.get("history_truncated")),
                          "omitted_evidence": _count(block.get("omitted_evidence"))}
    relation = {"confirmed": "member", "probable": "probable_reference"}.get(status)
    if reason == "awaiting_peer":
        relation = "opening_member"
    if relation is not None:
        if raw_group.get("relation") != relation or not evidence_items:
            raise InvalidInput("invalid_result")
        ref = _text(raw_group.get("ref"), _GROUP_REF)
        detail.update(correlation_group=ref, relation=relation)
        if relation != "probable_reference":
            start = utc_micros(raw_group.get("first_observed_at"))
            stop = utc_micros(raw_group.get("last_observed_at"))
            if stop < start:
                raise InvalidInput("invalid_result")
            detail["window"] = {"start": format_utc(start), "end": format_utc(stop)}
            detail["member_count"] = _count(raw_group.get("member_count"))
            detail["detail_limited"] = _flag(raw_group.get("detail_limited"))
            moment = stop
    elif "group" in block:
        raise InvalidInput("invalid_result")
    links = []
    relationships = []
    for raw in evidence_items:
        item = _object(raw)
        kind = _choice(item.get("kind"), ("opening", "exact", "composite", "parent_child", "time_bounded",
                                         "identifier_conflict", "rejected_candidate"))
        relationships.append(kind)
        if "witness_event_id" in item:
            links.append(Link(_uuid(item["witness_event_id"]), "correlation.group", kind))
        if "trace_witness_event_id" in item:
            links.append(Link(_uuid(item["trace_witness_event_id"]), "correlation.group", "trace_witness"))
    if not relation and not relationships:
        return None
    detail["relationships"] = relationships
    return _row("correlation", "correlation", _digest(generation, carrier, "correlation", block),
                moment, anchor, dims, detail, tuple(links))


def _pattern(value: object, generation: str, now: int) -> tuple[Finding, ...]:
    block = _object(value)
    if block.get("pattern_analysis_version") != "1.0":
        raise InvalidInput("unsupported_analysis_result")
    status = _choice(block.get("status"), ("analyzed", "partial", "unknown", "not_evaluated"))
    rows = []
    for raw in _array(block.get("findings"), 64):
        item = _object(raw)
        ref = _text(item.get("finding_id"), _FINDING_REF)
        detector = _choice(item.get("detector"), tuple(_PATTERN_TYPES))
        subtype = _choice(item.get("finding_type"), _PATTERN_TYPES[detector])
        window = _object(item.get("window"))
        start, stop = utc_micros(window.get("start")), utc_micros(window.get("end"))
        if stop < start:
            raise InvalidInput("invalid_result")
        dims: dict[str, str] = {}
        for raw_scope in _array(item.get("scope"), 8):
            scope = _array(raw_scope, 3)
            if len(scope) == 3 and scope[0] in _DIMENSIONS and scope[1] == "value":
                key = _choice(scope[0], _DIMENSIONS)
                if key in dims or (label := _safe_label(scope[2])) is None:
                    raise InvalidInput("invalid_result")
                dims[key] = label
        detail: JsonObject = {
            "version": "1.0", "upstream_finding": ref, "detector": detector, "status": status,
            "rule_id": _text(item.get("rule_id")), "rule_version": _text(item.get("rule_version")),
            "window": {"start": format_utc(start), "end": format_utc(stop),
                       "basis": _choice(window.get("basis"), ("event", "ingestion", "mixed")),
                       "provenance": _choice(window.get("provenance"), ("observations", "carrier"))},
        }
        if "severity" in item:
            detail["severity"] = _choice(item["severity"], ("info", "low", "medium", "high", "critical"))
        metrics = _object(item.get("detail"))
        links: tuple[Link, ...] = ()
        anchor = stop
        if detector == "novelty":
            anchor = utc_micros(metrics.get("first_seen"))
            links = (Link(_uuid(metrics.get("first_event_id")), "ingested_at", "first_seen"),)
            detail["first_seen"] = format_utc(anchor)
            detail["retention_seconds"] = _count(metrics.get("retention_seconds"))
        elif detector == "frequency":
            detail["count"] = _count(metrics.get("count"))
            detail["measure"] = _choice(metrics.get("measure"), ("count", "rate_per_second"))
        if anchor > now + 300_000_000:
            raise InvalidInput("invalid_timestamp")
        rows.append(_row("pattern", subtype, pattern_key(generation, ref),
                         anchor, anchor, dims, detail, links))
    return tuple(rows)


def project(wire: bytes | None, generation: str, now: int) -> Projection:
    if wire is not None and len(wire) > 4 * 1024 * 1024:
        raise InvalidInput("input_too_large")
    event = decode_event(wire, addition=None, base_only=True)
    carrier = _uuid(event.get("event_id"))
    anchor = utc_micros(event.get("ingested_at"))
    if anchor > now + 300_000_000:
        raise InvalidInput("invalid_timestamp")
    dims = _identity(event)
    fields = _facts(event, dims)
    moment = utc_micros(fields["parsed.event_timestamp"]) if "parsed.event_timestamp" in fields else anchor
    findings = list(_root_rows(event.get("root_cause_analysis"), generation, carrier, moment, anchor, dims))
    invalid = []
    if "pattern_analysis" in event:
        try:
            findings.extend(_pattern(event["pattern_analysis"], generation, now))
        except InvalidInput:
            invalid.append("pattern_analysis")
    if "correlation" in event:
        try:
            correlation = _correlation(event["correlation"], generation, carrier, moment, anchor, dims)
            if correlation is not None:
                findings.append(correlation)
                if correlation.detail.get("relation") in ("member", "opening_member"):
                    fields["correlation.group"] = correlation.detail["correlation_group"]
        except InvalidInput:
            invalid.append("correlation")
    return Projection(generation, carrier, anchor, dims.get("environment"), fields, tuple(findings), tuple(invalid))
