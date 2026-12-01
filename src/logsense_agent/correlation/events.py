from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from .. import event_codec
from ..event_codec import InvalidInput, JsonObject
from ..event_evidence import object_or_empty, upstream_evidence
from .config import CorrelationConfig, FieldPath, Normalization, TimeConfig, valid_text

ADDITION = "correlation"
VERSION = "1.0"
STATUSES = ("confirmed", "probable", "ambiguous", "incomplete", "uncorrelated", "not_analyzed")
type Scope = tuple[str, ...]
type Basis = Literal["event", "ingestion"]
type Participants = tuple[str | None, str | None]


@dataclass(frozen=True)
class ObservedTime:
    value: datetime
    basis: Basis


@dataclass(frozen=True)
class Provenance:
    kind: str
    field: FieldPath
    operations: tuple[str, ...]

    def as_json(self) -> JsonObject:
        return {"type": self.kind, "field": list(self.field), "operations": list(self.operations)}


@dataclass(frozen=True)
class Identifier:
    value: str
    sources: tuple[Provenance, ...]


@dataclass(frozen=True)
class Observation:
    event_id: str
    scope: Scope | None
    time: ObservedTime | None
    identifiers: dict[str, Identifier]
    conflicts: tuple[tuple[Provenance, ...], ...]
    issues: tuple[JsonObject, ...]
    participants: Participants
    parent_supplied: bool = False


def decode_event(wire: bytes | None) -> JsonObject:
    event = event_codec.decode_event(wire, addition=ADDITION)
    for name in ("semantic", "noise_analysis", "pattern_analysis"):
        part = event.get(name)
        if part is not None and not isinstance(part, dict):
            raise InvalidInput("invalid_envelope")
    return event


def result(status: str, reason: str) -> JsonObject:
    return {
        "correlation_version": VERSION, "status": status, "reason": reason, "evidence": [],
        "conflict": False, "history_truncated": False, "omitted_evidence": 0,
        "expired_groups": 0, "evicted_groups": 0,
    }


def _read(event: JsonObject, path: FieldPath, upstream: dict[str, str]) -> tuple[object, str | None]:
    root = path[0]
    top = object_or_empty(event.get(root))
    if root in ("identity", "semantic") and top and top.get(f"{root}_version") != VERSION:
        return None, "unsupported_enrichment"
    value: object = event
    for member in path:
        if not isinstance(value, dict) or member not in value:
            return None, "missing_field"
        value = value[member]
    if root == "identity":
        if path[2] not in upstream:
            return None, "unresolved_value"
    elif root == "semantic":
        key = f"semantic.{path[1]}" if len(path) == 2 else f"semantic.attr:{path[2]}"
        if key not in upstream:
            return None, "unresolved_value"
    return value, None


def _normalize(text: str, policy: Normalization) -> tuple[str, tuple[str, ...]] | None:
    operations: list[str] = []
    if policy.trim:
        text = text.strip()
        operations.append("trim")
    prefix, suffix = policy.prefix, policy.suffix
    if prefix or suffix:
        start, end = len(prefix or ""), len(text) - len(suffix or "")
        if (start > end or (prefix and not text.startswith(prefix))
                or (suffix and not text.endswith(suffix))):
            return None
        text = text[start:end]
        if prefix:
            operations.append("remove_prefix")
        if suffix:
            operations.append("remove_suffix")
    if policy.case == "lower":
        text = text.lower()
        operations.append("lower")
    elif policy.case == "upper":
        text = text.upper()
        operations.append("upper")
    if valid_text(text) is None:
        return None
    if policy.format is not None:
        if policy.format.fullmatch(text) is None:
            return None
        operations.append("validate_format")
    return text, tuple(operations)


def _time(event: JsonObject, config: TimeConfig) -> ObservedTime | None:
    parsed = object_or_empty(event.get("parsed"))
    reported = event_codec.parse_utc_timestamp(parsed.get("event_timestamp"))
    ingested = event_codec.parse_utc_timestamp(event.get("ingested_at"))
    if (reported is not None and ingested is not None
            and (reported - ingested).total_seconds() <= config.max_future_skew_seconds):
        return ObservedTime(reported, "event")
    if ingested is not None and config.ingestion_fallback:
        return ObservedTime(ingested, "ingestion")
    return None


def observe(event: JsonObject, config: CorrelationConfig, time: TimeConfig) -> Observation:
    event_id = event["event_id"]
    if not isinstance(event_id, str):
        raise InvalidInput("invalid_envelope")
    paths = (*config.scope_fields, *(mapping.field for mapping in config.identifiers))
    attributes = {f"attr:{path[2]}": path[2] for path in paths if path[:2] == ("semantic", "attributes")}
    upstream = upstream_evidence(event, limit=1024, attributes=attributes)
    scope_values: list[str] = []
    for path in config.scope_fields:
        value, issue = _read(event, path, upstream)
        if issue or (text := valid_text(value)) is None:
            break
        scope_values.append(text)
    scope = tuple(scope_values) if len(scope_values) == len(config.scope_fields) else None
    source_id = object_or_empty(event.get("source")).get("source_id")
    observed: dict[str, dict[str, list[Provenance]]] = {}
    issues: list[JsonObject] = []
    parent_supplied = False
    for mapping in config.identifiers:
        if mapping.source_id is not None and mapping.source_id != source_id:
            continue
        value, issue = _read(event, mapping.field, upstream)
        if mapping.kind == "parent_span_id":
            if issue is None and value is None:
                continue  # An explicit null parent is also a root span.
            if value is not None or issue == "unresolved_value":
                parent_supplied = True
        if issue is None:
            text = valid_text(value)
            if text is None:
                issue = "invalid_value"
            elif (normalized := _normalize(text, mapping.normalization)) is None:
                issue = "normalization_failed"
            else:
                key, operations = normalized
                source = Provenance(mapping.kind, mapping.field, operations)
                observed.setdefault(mapping.kind, {}).setdefault(key, []).append(source)
        if issue is not None:
            issues.append({"type": mapping.kind, "field": list(mapping.field), "reason": issue})
    identifiers: dict[str, Identifier] = {}
    conflicts: list[tuple[Provenance, ...]] = []
    for kind, values in observed.items():
        if len(values) == 1:
            text, sources = next(iter(values.items()))
            identifiers[kind] = Identifier(text, tuple(sources))
        else:
            conflicts.append(tuple(source for sources in values.values() for source in sources))
    return Observation(
        event_id, scope, _time(event, time), identifiers, tuple(conflicts), tuple(issues),
        (valid_text(upstream.get("service")), valid_text(upstream.get("component"))), parent_supplied,
    )


def timestamp(stamp: ObservedTime) -> str:
    return stamp.value.isoformat().replace("+00:00", "Z")


def time_condition(observed: ObservedTime, last: ObservedTime, limit: int) -> JsonObject:
    return {"observed_at": timestamp(observed), "candidate_last_observed_at": timestamp(last),
            "observed_basis": observed.basis, "candidate_basis": last.basis,
            "max_difference_seconds": limit}
