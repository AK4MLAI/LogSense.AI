import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Context, Decimal, Inexact, InvalidOperation, Rounded
from importlib.metadata import version
from itertools import groupby
from typing import Literal, NotRequired, TypedDict

from ..event_codec import JsonObject
from ..records import utc_text
from .config import Condition, Extractor, Rule

_VERSION = version("logsense-agent")
_FIELD_LIMIT = 65_536
_EVENT_TEXT_BUDGET = 1_048_576
_DURATION_TEXT = re.compile(r"[0-9]{1,12}(?:\.[0-9]{1,6})?")
_INTEGER_TEXT = re.compile(r"-?[0-9]{1,19}")
_FIELDS = ("action", "category", "event_type", "outcome")

type Attribute = str | int | bool | Decimal
type IssueReason = Literal["missing", "invalid", "conflict", "limit"]


class Evidence(TypedDict):
    kind: Literal["condition", "extraction"]
    rule_id: str
    path: str
    pack_id: NotRequired[str]
    condition_id: NotRequired[str]
    attribute: NotRequired[str]


class ConflictingValue(TypedDict):
    value: str
    rule_ids: list[str]


class Conflict(TypedDict):
    field: str
    candidates: list[ConflictingValue]


class ExtractionIssue(TypedDict):
    attribute: str
    rule_id: str
    path: str
    reason: IssueReason


class SemanticResult(TypedDict):
    semantic_version: str
    resolver_version: str
    resolved_at: str
    status: Literal["classified", "partial", "unknown", "ambiguous"]
    reason: NotRequired[Literal["no_match", "insufficient_evidence", "classification_limit"]]
    category: str
    action: str
    outcome: str
    event_type: NotRequired[str]
    attributes: dict[str, Attribute]
    rule_ids: list[str]
    evidence: list[Evidence]
    conflicts: list[Conflict]
    extraction_issues: list[ExtractionIssue]


class _WorkLimit(Exception):
    pass


class _ExtractionError(Exception):
    def __init__(self, reason: IssueReason) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass
class _Budget:
    remaining: int = _EVENT_TEXT_BUDGET

    def text(self, value: str, *, fold: bool = False) -> str:
        size = len(value)
        limit = min(_FIELD_LIMIT, self.remaining)
        if size > limit:
            raise _WorkLimit
        examined = value.casefold() if fold else value
        cost = max(size, len(examined))
        if cost > limit:
            raise _WorkLimit
        self.remaining -= cost
        return examined


def _lookup(event: JsonObject, path: tuple[str, ...]) -> object:
    if path[0] == "identity":
        identity = event.get("identity")
        if not isinstance(identity, dict) or identity.get("identity_version") != "1.0":
            return None
        dimensions = identity.get("dimensions")
        if not isinstance(dimensions, dict):
            return None
        dimension = dimensions.get(path[2])
        if not isinstance(dimension, dict) or dimension.get("status") != "resolved":
            return None
        value = dimension.get("value")
        return value if isinstance(value, str) else None
    value: object = event
    for member in path:
        if not isinstance(value, dict):
            return None
        value = value.get(member)
    return value


def _matches(event: JsonObject, condition: Condition, budget: _Budget) -> bool:
    actual = _lookup(event, condition.path)
    expected = condition.value
    if isinstance(expected, str):
        if not isinstance(actual, str):
            return False
        text = budget.text(actual, fold=not condition.case_sensitive)
        if not text or text.isspace():
            return False
        literal = expected if condition.case_sensitive else expected.casefold()
        return text == literal if condition.operator == "equals" else literal in text
    return type(actual) is type(expected) and actual == expected


def _winning(event: JsonObject, rules: tuple[Rule, ...]) -> list[tuple[Rule, list[Condition]]]:
    budget = _Budget()
    ordered = sorted(rules, key=lambda rule: (-rule.priority, rule.id))
    for _, group in groupby(ordered, key=lambda rule: rule.priority):
        matches: list[tuple[Rule, list[Condition]]] = []
        for rule in group:
            passed = [condition for condition in sorted(rule.conditions, key=lambda item: item.id)
                      if _matches(event, condition, budget)]
            if (rule.mode != "all" or len(passed) == len(rule.conditions)) and any(
                not condition.context_only for condition in passed
            ):
                matches.append((rule, passed))
        if matches:
            return matches
    return []


def _evidence(rule: Rule, target: Condition | Extractor) -> Evidence:
    result: Evidence = {
        "kind": "condition" if isinstance(target, Condition) else "extraction",
        "rule_id": rule.id,
        "path": ".".join(target.path),
    }
    if rule.pack_id is not None:
        result["pack_id"] = rule.pack_id
    if isinstance(target, Condition):
        result["condition_id"] = target.id
    else:
        result["attribute"] = target.attribute
    return result


def _capture(text: str, extractor: Extractor) -> str:
    prefix, suffix = extractor.prefix, extractor.suffix
    if prefix is None or suffix is None:
        raise _ExtractionError("invalid")
    start = text.find(prefix)
    if start < 0:
        raise _ExtractionError("missing")
    if text.find(prefix, start + 1) >= 0:
        raise _ExtractionError("invalid")
    start += len(prefix)
    end = text.find(suffix, start)
    if end < 0:
        raise _ExtractionError("missing")
    if end == start:
        raise _ExtractionError("invalid")
    if extractor.unit is not None:
        unit_end = end + len(suffix) - len(suffix.lstrip(" ")) + len(extractor.unit)
        following = text[unit_end:unit_end + 1]
        if following and (following.isalnum() or following == "_"):
            raise _ExtractionError("invalid")
    return text[start:end]


def _duration(value: object, unit: str | None, *, captured: bool) -> Decimal:
    if ((captured and isinstance(value, str) and _DURATION_TEXT.fullmatch(value))
            or (not captured and type(value) is int and 0 <= value < 10**12)):
        number = Decimal(value)
    elif not captured and isinstance(value, Decimal):
        exponent = value.as_tuple().exponent
        if (not value.is_finite() or not isinstance(exponent, int) or exponent < -6 or
                not 0 <= value < 10**12):
            raise _ExtractionError("invalid")
        number = value
    else:
        raise _ExtractionError("invalid")
    if number.is_zero() and unit in ("s", "ms"):
        return Decimal(0)
    if unit == "s":
        return number.scaleb(3, context=Context(prec=24, traps=[Inexact, Rounded, InvalidOperation]))
    if unit == "ms":
        return number
    raise _ExtractionError("invalid")


def _extract(event: JsonObject, extractor: Extractor, budget: _Budget) -> Attribute:
    value = _lookup(event, extractor.path)
    if value is None:
        raise _ExtractionError("missing")
    captured = extractor.prefix is not None
    if isinstance(value, str):
        value = budget.text(value)
        if captured:
            value = _capture(value, extractor)
    elif captured:
        raise _ExtractionError("invalid")
    if extractor.type == "duration":
        return _duration(value, extractor.unit, captured=captured)
    if extractor.type == "text" and isinstance(value, str):
        text = value.strip()
        if text and len(text) <= 256:
            return text
    if extractor.type == "integer":
        if captured and isinstance(value, str) and _INTEGER_TEXT.fullmatch(value):
            value = int(value)
        if type(value) is int and -(2**63) <= value < 2**63:
            return value
    if extractor.type == "boolean":
        if captured and isinstance(value, str) and value in ("true", "false"):
            return value == "true"
        if isinstance(value, bool):
            return value
    raise _ExtractionError("invalid")


def _issue(rule: Rule, extractor: Extractor, reason: IssueReason) -> ExtractionIssue:
    return {"rule_id": rule.id, "path": ".".join(extractor.path), "attribute": extractor.attribute, "reason": reason}


def _attributes(event: JsonObject, rules: list[Rule], result: SemanticResult) -> None:
    budget = _Budget()
    ordered = sorted(((rule, extractor) for rule in rules for extractor in rule.extractors),
                     key=lambda item: (item[1].attribute, item[0].id))
    for attribute, group in groupby(ordered, key=lambda item: item[1].attribute):
        values: list[tuple[Rule, Extractor, Attribute]] = []
        for rule, extractor in group:
            try:
                values.append((rule, extractor, _extract(event, extractor, budget)))
            except _WorkLimit:
                result["extraction_issues"].append(_issue(rule, extractor, "limit"))
            except _ExtractionError as error:
                result["extraction_issues"].append(_issue(rule, extractor, error.reason))
        if not values:
            continue
        if len({(type(value), value) for _, _, value in values}) > 1:
            result["extraction_issues"].extend(_issue(rule, extractor, "conflict") for rule, extractor, _ in values)
        else:
            result["attributes"][attribute] = values[0][2]
            result["evidence"].extend(_evidence(rule, extractor) for rule, extractor, _ in values)


def resolve(event: JsonObject, rules: tuple[Rule, ...], *,
            clock: Callable[[], datetime] = lambda: datetime.now(UTC)) -> SemanticResult:
    result: SemanticResult = {
        "semantic_version": "1.0", "resolver_version": _VERSION, "resolved_at": utc_text(clock()),
        "status": "unknown", "category": "unknown", "action": "unknown", "outcome": "unknown", "attributes": {},
        "rule_ids": [], "evidence": [], "conflicts": [], "extraction_issues": [],
    }
    try:
        winning = _winning(event, rules)
    except _WorkLimit:
        result["reason"] = "classification_limit"
        return result
    if not winning:
        result["reason"] = "no_match"
        return result
    result["rule_ids"] = [rule.id for rule, _ in winning]
    result["evidence"] = [_evidence(rule, clause) for rule, clauses in winning for clause in clauses]
    claims: dict[str, dict[str, list[str]]] = {name: {} for name in _FIELDS}
    for rule, _ in winning:
        for field, value in rule.claims:
            if value != "unknown":
                claims[field].setdefault(value, []).append(rule.id)
    selected: dict[str, str] = {}
    for field, values in claims.items():
        if len(values) == 1:
            selected[field] = next(iter(values))
        elif len(values) > 1:
            result["conflicts"].append({"field": field, "candidates": [
                {"value": value, "rule_ids": ids} for value, ids in sorted(values.items())
            ]})
    result["category"] = selected.get("category", "unknown")
    result["action"] = selected.get("action", "unknown")
    result["outcome"] = selected.get("outcome", "unknown")
    if "event_type" in selected:
        result["event_type"] = selected["event_type"]

    if result["conflicts"]:
        result["status"] = "ambiguous"
    else:
        _attributes(event, [rule for rule, _ in winning], result)
        if all(name in selected for name in ("category", "action", "outcome")):
            result["status"] = "classified"
        elif selected or result["attributes"]:
            result["status"] = "partial"
        else:
            result["reason"] = "insufficient_evidence"
    result["evidence"].sort(key=lambda item: (item["rule_id"], item["kind"],
                                              item.get("condition_id", item.get("attribute", "")), item["path"]))
    result["extraction_issues"].sort(key=lambda item: (item["attribute"], item["rule_id"], item["path"], item["reason"]))
    return result
