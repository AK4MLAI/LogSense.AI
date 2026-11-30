from collections.abc import Callable
from datetime import UTC, datetime
from importlib.metadata import version
from typing import Literal, NotRequired, TypedDict

from ..records import utc_text
from .config import DIMENSIONS, Dimension, EvidenceKind, Normalization, Profile, RuleConfig
from .events import JsonObject

_VERSION = version("logsense-agent")
_NORMAL = Normalization()
type DimensionStatus = Literal["resolved", "unknown", "conflict"]


class Evidence(TypedDict):
    kind: EvidenceKind
    rule_id: str
    field_path: NotRequired[str]
    profile_id: NotRequired[str]
    original_value: str
    normalized_value: str
    normalization: list[str]
    disposition: NotRequired[str]


class Decision(TypedDict):
    status: DimensionStatus
    value: str | None
    rule_id: NotRequired[str]
    evidence: list[Evidence]


class IdentityResult(TypedDict):
    identity_version: str
    resolver_version: str
    resolved_at: str
    identity_status: str
    dimensions: dict[Dimension, Decision]


def _get(event: JsonObject, path: tuple[str, ...]) -> object:
    value: object = event
    for member in path:
        if not isinstance(value, dict):
            return None
        value = value.get(member)
    return value


def _decide(candidates: list[Evidence], order: tuple[EvidenceKind, ...]) -> Decision:
    if not candidates:
        return {"status": "unknown", "value": None, "evidence": []}
    candidates.sort(key=lambda item: (order.index(item["kind"]), item["rule_id"],
                                      item.get("field_path", item.get("profile_id", "")), item["original_value"]))
    first = candidates[0]
    highest = {item["normalized_value"] for item in candidates if item["kind"] == first["kind"]}
    if len(highest) != 1:
        for item in candidates:
            item["disposition"] = "conflicting" if item["kind"] == first["kind"] else "lower_rank"
        return {"status": "conflict", "value": None, "evidence": candidates}
    winner = first["normalized_value"]
    for item in candidates:
        item["disposition"] = "supporting" if item["normalized_value"] == winner else "lower_rank"
    return {"status": "resolved", "value": winner, "rule_id": first["rule_id"], "evidence": candidates}


def _matches(event: JsonObject, profile: Profile) -> bool:
    for key, expected in profile.predicates:
        if key == "source_location_prefix":
            location = _get(event, ("source", "source_location"))
            if not isinstance(location, str) or not location.startswith(expected):
                return False
        elif _get(event, ("source", key)) != expected:
            return False
    return True


def _candidate(config: RuleConfig, dimension: Dimension, original: object, kind: EvidenceKind,
               rule_id: str) -> Evidence | None:
    if not isinstance(original, str) or not original.strip():
        return None
    normal = config.normalization.get(dimension, _NORMAL)
    value, applied = normal.transform(original)
    if not value.strip():
        return None
    if value in normal.aliases:
        value = normal.aliases[value]
        applied.append("alias")
    return Evidence(kind=kind, rule_id=rule_id, original_value=original, normalized_value=value,
                    normalization=applied)


def resolve(event: JsonObject, config: RuleConfig, *,
            clock: Callable[[], datetime] = lambda: datetime.now(UTC)) -> IdentityResult:
    candidates: dict[Dimension, list[Evidence]] = {dimension: [] for dimension in DIMENSIONS}
    for rule in config.fields:
        evidence = _candidate(config, rule.dimension, _get(event, rule.path), rule.kind, rule.id)
        if evidence is not None:
            evidence["field_path"] = ".".join(rule.path)
            candidates[rule.dimension].append(evidence)
    for profile in config.profiles:
        if _matches(event, profile):
            for dimension, value in profile.values:
                evidence = _candidate(config, dimension, value, "source_profile", f"profile:{profile.id}:{dimension}")
                if evidence is not None:
                    evidence["profile_id"] = profile.id
                    candidates[dimension].append(evidence)
    dimensions = {dimension: _decide(items, config.precedence.get(dimension, config.order))
                  for dimension, items in candidates.items()}
    statuses = {item["status"] for item in dimensions.values()}
    status = ("conflict" if "conflict" in statuses else "resolved" if statuses == {"resolved"}
              else "partial" if "resolved" in statuses else "unknown")
    return {"identity_version": "1.0", "resolver_version": _VERSION, "resolved_at": utc_text(clock()),
            "identity_status": status, "dimensions": dimensions}
