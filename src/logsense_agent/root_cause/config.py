import re
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Protocol

import re2

from ..config import ConfigError, _mapping, agent_log_level, load_yaml
from ..event_evidence import IDENTITY_FIELDS, SEMANTIC_FIELDS
from ..stream_config import LiveConfig, load_live_config

ADDITION = "root_cause_analysis"
COMMAND = "logsense-root-cause"
INPUT_TOPIC = "logs-correlated"
OUTPUT_TOPIC = "logs-root-cause-analyzed"
FINDING_TYPES = ("candidate_cause", "contributing_condition", "symptom")
INDICATOR_TYPES = ("recovery_success", "terminal_failure", "active")
SAFE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
_DECIMAL = re.compile(r"[+-]?[0-9]+(?:\.[0-9]+)?")
_BOUNDS = {
    "max_active_scopes": (1, 1000), "max_events_per_scope": (1, 5000),
    "scope_lifetime_seconds": (1, 86400), "allowed_lateness_seconds": (0, 86400),
    "max_retained_facts_per_scope": (1, 20000), "max_evidence_per_result": (2, 64),
    "max_comparisons_per_event": (1, 100000),
}
type Scalar = str | Decimal | bool


class CaptureMatch(Protocol):
    def group(self, name: str, /) -> str | None: ...


class CapturePattern(Protocol):
    def search(self, text: str, /) -> CaptureMatch | None: ...


@dataclass(frozen=True)
class Limits:
    max_active_scopes: int
    max_events_per_scope: int
    scope_lifetime_seconds: int
    allowed_lateness_seconds: int
    max_retained_facts_per_scope: int
    max_evidence_per_result: int
    max_comparisons_per_event: int


@dataclass(frozen=True)
class FactSpec:
    alias: str
    path: tuple[str, ...]
    kind: str
    capture: CapturePattern | None = None
    group: str | None = None


@dataclass(frozen=True)
class Condition:
    field: str
    op: str
    value: Scalar


@dataclass(frozen=True)
class Relation:
    kind: str
    anchor_field: str = ""
    related_field: str = ""
    pairs: frozenset[tuple[str, str]] = frozenset()


@dataclass(frozen=True)
class Clause:
    id: str
    anchor: tuple[Condition, ...]
    related: tuple[Condition, ...]
    relations: tuple[Relation, ...]


@dataclass(frozen=True)
class FindingRule:
    id: str
    version: str
    kind: str
    scope: str
    subject: str
    support: Clause
    moderate_when: Clause | None
    strong_when: Clause | None
    contradicts: tuple[Clause, ...]


@dataclass(frozen=True)
class Indicator:
    id: str
    version: str
    kind: str
    when: tuple[Condition, ...]
    supersedes: tuple[str, ...]


@dataclass(frozen=True)
class RootCauseConfig:
    enabled: bool
    limits: Limits | None
    operation_field: str | None
    facts: tuple[FactSpec, ...]
    findings: tuple[FindingRule, ...]
    indicators: tuple[Indicator, ...]
    recovery_enabled: bool
    applicable_when: tuple[Condition, ...]
    live: LiveConfig | None
    log_level: str


def bounded_text(value: object, max_bytes: int = 256) -> str | None:
    if not isinstance(value, str) or not 0 < len(value) <= max_bytes or not value.strip():
        return None
    try:
        return value if len(value.encode("utf-8")) <= max_bytes else None
    except UnicodeEncodeError:
        return None


def scalar(value: object, kind: str, *, configured: bool = False) -> Scalar | None:
    if kind == "text":
        return bounded_text(value)
    if kind == "boolean":
        return value if isinstance(value, bool) else None
    if kind != "number":
        return None
    if isinstance(value, int) and not isinstance(value, bool) and value.bit_length() <= 107 or configured and isinstance(value, str) and len(value) <= 34 and _DECIMAL.fullmatch(value):
        value = Decimal(value)
    elif configured or not isinstance(value, Decimal):
        return None
    if isinstance(value, Decimal) and value.is_finite():
        parts = value.as_tuple()
        exponent = parts.exponent
        if isinstance(exponent, int):
            digits = len(parts.digits)
            if max(1, digits + exponent) + max(0, -exponent) <= 32:
                return value
    return None


def _id(value: object, label: str) -> str:
    if isinstance(value, str) and SAFE_ID.fullmatch(value):
        return value
    raise ConfigError(f"{label}: expected a safe identifier")


def _boolean(value: object, label: str) -> bool:
    if isinstance(value, bool):
        return value
    raise ConfigError(f"{label}: expected a boolean")


def _choice(value: object, label: str, choices: tuple[str, ...]) -> str:
    if isinstance(value, str) and value in choices:
        return value
    raise ConfigError(f"{label}: unsupported value")


def _items(value: object, label: str, maximum: int, minimum: int = 0) -> list[object]:
    if not isinstance(value, list) or not minimum <= len(value) <= maximum:
        raise ConfigError(f"{label}: expected a list of {minimum} to {maximum} items")
    return list(value)


def _limits(value: object) -> Limits:
    data = _mapping(value, "limits", *_BOUNDS)
    values: dict[str, int] = {}
    for key, (low, high) in _BOUNDS.items():
        number = data.get(key)
        if not isinstance(number, int) or isinstance(number, bool) or not low <= number <= high:
            raise ConfigError(f"limits.{key}: expected an integer from {low} to {high}")
        values[key] = number
    limits = Limits(**values)
    if (limits.max_active_scopes * limits.max_events_per_scope > 100_000
            or limits.max_active_scopes * limits.max_retained_facts_per_scope > 250_000):
        raise ConfigError("limits: combined retention exceeds the permitted capacity")
    return limits


def _facts(value: object) -> dict[str, FactSpec]:
    if not isinstance(value, dict) or len(value) > 64:
        raise ConfigError("facts: expected a mapping with at most 64 aliases")
    result: dict[str, FactSpec] = {}
    for alias_value, raw in value.items():
        alias = _id(alias_value, "facts alias")
        label = f"facts.{alias}"
        data = _mapping(raw, label, "source", "type", "extract")
        kind = _choice(data.get("type"), f"{label}.type", ("text", "number", "boolean"))
        source = bounded_text(data.get("source"))
        if source is None:
            raise ConfigError(f"{label}.source: unsupported fact source")
        path = tuple(source.split("."))
        fixed_kind: str | None = None
        if (len(path) == 2 and ((path[0] == "identity" and path[1] in IDENTITY_FIELDS)
                                or (path[0] == "semantic" and path[1] in SEMANTIC_FIELDS))):
            fixed_kind = "text"
        elif path == ("pattern", "novelty"):
            fixed_kind = "boolean"
        elif path == ("parsed", "message"):
            fixed_kind = "text"
        elif not ((len(path) == 2 and path[0] == "attributes" and SAFE_ID.fullmatch(path[1]))
                  or (len(path) == 3 and path[:2] == ("semantic", "attributes") and SAFE_ID.fullmatch(path[2]))):
            raise ConfigError(f"{label}.source: unsupported fact source")
        if fixed_kind is not None and kind != fixed_kind:
            raise ConfigError(f"{label}.type: incompatible with its source")
        if path != ("parsed", "message"):
            if "extract" in data:
                raise ConfigError(f"{label}.extract: only parsed.message supports extraction")
            result[alias] = FactSpec(alias, path, kind)
            continue
        if "extract" not in data:
            raise ConfigError(f"{label}: parsed.message requires extract")
        extract = _mapping(data["extract"], f"{label}.extract", "pattern", "group")
        group = _id(extract.get("group"), f"{label}.extract.group")
        pattern = bounded_text(extract.get("pattern"), 1024)
        if pattern is None:
            raise ConfigError(f"{label}.extract.pattern: expected a bounded RE2 pattern")
        options = re2.Options()
        options.log_errors = False
        try:
            compiled = re2.compile(pattern, options=options)
        except re2.error:
            raise ConfigError(f"{label}.extract.pattern: invalid RE2 pattern") from None
        if compiled.groups != 1 or group not in compiled.groupindex:
            raise ConfigError(f"{label}.extract.group: expected exactly one named capture")
        result[alias] = FactSpec(alias, path, kind, compiled, group)
    return result


def _field(value: object, label: str, facts: Mapping[str, FactSpec], *, text: bool = False) -> str:
    field = _id(value, label)
    if field not in facts or (text and facts[field].kind != "text"):
        raise ConfigError(f"{label}: expected a compatible mapped field")
    return field


def _conditions(value: object, label: str, facts: Mapping[str, FactSpec]) -> tuple[Condition, ...]:
    result: list[Condition] = []
    for index, raw in enumerate(_items(value, label, 8, 1)):
        loc = f"{label}[{index}]"
        row = _mapping(raw, loc, "field", "op", "value")
        field = _field(row.get("field"), f"{loc}.field", facts)
        kind = facts[field].kind
        choices = ("eq", "ne", "lt", "le", "gt", "ge") if kind == "number" else ("eq", "ne")
        op = _choice(row.get("op"), f"{loc}.op", choices)
        operand = scalar(row.get("value"), kind, configured=True)
        if operand is None:
            raise ConfigError(f"{loc}.value: expected a bounded value of the field's type")
        result.append(Condition(field, op, operand))
    return tuple(result)


def _relation(value: object, label: str, facts: Mapping[str, FactSpec]) -> Relation:
    data = _mapping(value, label, "kind", "anchor_field", "related_field", "pairs")
    kind = _choice(data.get("kind"), f"{label}.kind",
                   ("same_value", "correlation_parent", "declared_dependency", "application_before"))
    if kind in ("correlation_parent", "application_before"):
        _mapping(data, label, "kind")
        return Relation(kind)
    declared = kind == "declared_dependency"
    anchor = _field(data.get("anchor_field"), f"{label}.anchor_field", facts, text=declared)
    related = _field(data.get("related_field"), f"{label}.related_field", facts, text=declared)
    if facts[anchor].kind != facts[related].kind:
        raise ConfigError(f"{label}: incompatible relation fields")
    if not declared:
        _mapping(data, label, "kind", "anchor_field", "related_field")
        return Relation(kind, anchor, related)
    pairs: set[tuple[str, str]] = set()
    for raw in _items(data.get("pairs"), f"{label}.pairs", 64, 1):
        pair = _mapping(raw, f"{label}.pairs", "anchor", "related")
        left, right = bounded_text(pair.get("anchor")), bounded_text(pair.get("related"))
        if left is None or right is None or (left, right) in pairs:
            raise ConfigError(f"{label}.pairs: expected distinct bounded text pairs")
        pairs.add((left, right))
    return Relation(kind, anchor, related, frozenset(pairs))


def _clause(value: object, label: str, facts: Mapping[str, FactSpec]) -> Clause:
    data = _mapping(value, label, "id", "anchor", "related", "relations")
    cid = _id(data.get("id"), f"{label}.id")
    anchor = _conditions(data.get("anchor"), f"{label}.anchor", facts)
    related = _conditions(data["related"], f"{label}.related", facts) if "related" in data else ()
    relations = tuple(_relation(raw, f"{label}.relations[{i}]", facts)
                      for i, raw in enumerate(_items(data.get("relations", []), f"{label}.relations", 4)))
    if related and not any(relation.kind != "application_before" for relation in relations):
        raise ConfigError(f"{label}: a related witness requires a non-time relationship")
    if not related and "relations" in data:
        raise ConfigError(f"{label}: relations require a related witness")
    return Clause(cid, anchor, related, relations)


def _rule(value: object, label: str, facts: Mapping[str, FactSpec]) -> tuple[FindingRule | Indicator, bool]:
    data = _mapping(value, label, "id", "version", "type", "enabled", "scope", "subject", "support",
                    "moderate_when", "strong_when", "contradicts", "when", "supersedes")
    rule_id = _id(data.get("id"), f"{label}.id")
    version = _id(data.get("version"), f"{label}.version")
    kind = _choice(data.get("type"), f"{label}.type", FINDING_TYPES + INDICATOR_TYPES)
    enabled = _boolean(data.get("enabled", True), f"{label}.enabled")
    if kind in INDICATOR_TYPES:
        _mapping(data, label, "id", "version", "type", "enabled", "when", "supersedes")
        when = _conditions(data.get("when"), f"{label}.when", facts)
        targets = tuple(_id(x, f"{label}.supersedes") for x in
                        _items(data.get("supersedes", []), f"{label}.supersedes", 64))
        if ("supersedes" in data and kind != "recovery_success") or len(set(targets)) != len(targets):
            raise ConfigError(f"{label}.supersedes: invalid supersession declaration")
        return Indicator(rule_id, version, kind, when, targets), enabled
    _mapping(data, label, "id", "version", "type", "enabled", "scope", "subject", "support",
             "moderate_when", "strong_when", "contradicts")
    scope = _choice(data.get("scope"), f"{label}.scope", ("group", "operation"))
    subject = _field(data.get("subject"), f"{label}.subject", facts, text=True)
    support = _clause(data.get("support"), f"{label}.support", facts)
    moderate = _clause(data["moderate_when"], f"{label}.moderate_when", facts) if "moderate_when" in data else None
    strong = _clause(data["strong_when"], f"{label}.strong_when", facts) if "strong_when" in data else None
    contradicts = tuple(_clause(raw, f"{label}.contradicts[{i}]", facts)
                        for i, raw in enumerate(_items(data.get("contradicts", []), f"{label}.contradicts", 6)))
    clauses = [entry.id for entry in (support, moderate, strong, *contradicts) if entry is not None]
    if len(set(clauses)) != len(clauses):
        raise ConfigError(f"{label}: duplicate clause ID")
    if kind == "symptom" and (not support.related or moderate is not None or strong is not None):
        raise ConfigError(f"{label}: a symptom requires related support and cannot have a strength tier")
    return FindingRule(rule_id, version, kind, scope, subject, support, moderate, strong, contradicts), enabled


def _packs(value: object, facts: Mapping[str, FactSpec]) -> tuple[tuple[FindingRule, ...], tuple[Indicator, ...]]:
    packs: set[str] = set()
    rules: set[str] = set()
    findings: list[FindingRule] = []
    indicators: list[Indicator] = []
    all_indicators: list[Indicator] = []
    for i, raw in enumerate(_items(value, "packs", 64)):
        label = f"packs[{i}]"
        pack = _mapping(raw, label, "id", "enabled", "rules")
        pack_id = _id(pack.get("id"), f"{label}.id")
        if pack_id in packs:
            raise ConfigError(f"{label}: duplicate pack ID")
        packs.add(pack_id)
        enabled = _boolean(pack.get("enabled", True), f"{label}.enabled")
        for j, rule_value in enumerate(_items(pack.get("rules"), f"{label}.rules", 64)):
            rule, active = _rule(rule_value, f"{label}.rules[{j}]", facts)
            if rule.id in rules:
                raise ConfigError(f"{label}: duplicate rule ID")
            rules.add(rule.id)
            if len(rules) > 64:
                raise ConfigError("packs: at most 64 rules are allowed")
            if isinstance(rule, Indicator):
                all_indicators.append(rule)
                if enabled and active:
                    indicators.append(rule)
            elif enabled and active:
                findings.append(rule)
    terminals = {rule.id for rule in all_indicators if rule.kind == "terminal_failure"}
    if any(not set(item.supersedes) <= terminals for item in all_indicators):
        raise ConfigError("indicator.supersedes: targets must name terminal failure indicators")
    enabled_terminals = terminals.intersection(rule.id for rule in indicators)
    if any(not set(item.supersedes) <= enabled_terminals for item in indicators):
        raise ConfigError("indicator.supersedes: targets must be enabled terminal failure indicators")
    return tuple(findings), tuple(indicators)


def load_root_cause_config(path: Path, *, preview: bool = False) -> RootCauseConfig:
    top = _mapping(load_yaml(path), "configuration", "kafka", "log_level", ADDITION)
    data = _mapping(top.get(ADDITION), ADDITION, "enabled", "limits", "operation", "facts", "packs", "recovery")
    enabled = _boolean(data.get("enabled", True), f"{ADDITION}.enabled")
    limits = _limits(data.get("limits")) if enabled or "limits" in data else None
    facts = _facts(data.get("facts")) if enabled or "facts" in data else {}
    operation_field = None
    if enabled or "operation" in data:
        operation = _mapping(data.get("operation"), "operation", "mode", "field")
        mode = _choice(operation.get("mode"), "operation.mode", ("group", "field"))
        if mode == "field":
            operation_field = _field(operation.get("field"), "operation.field", facts, text=True)
        elif "field" in operation:
            raise ConfigError("operation.field: only supported in field mode")
    recovery = _mapping(data.get("recovery", {}), "recovery", "enabled", "applicable_when")
    recovery_enabled = _boolean(recovery.get("enabled", True), "recovery.enabled")
    applicable = (_conditions(recovery["applicable_when"], "recovery.applicable_when", facts)
                  if "applicable_when" in recovery else ())
    findings, indicators = _packs(data.get("packs", []), facts)
    if enabled and not (findings or (recovery_enabled and indicators)):
        raise ConfigError("packs: enable at least one finding rule or recovery indicator")
    if enabled and recovery_enabled and not indicators:
        raise ConfigError("recovery: enable at least one recovery indicator")
    live = (load_live_config(top.get("kafka"), path.parent, resolve=not preview, input_topic=INPUT_TOPIC,
                             output_topic=OUTPUT_TOPIC, group=COMMAND)
            if not preview or "kafka" in top else None)
    return RootCauseConfig(enabled, limits, operation_field, tuple(facts.values()), findings, indicators,
                           recovery_enabled, applicable, live, agent_log_level({"log_level": top.get("log_level", "INFO")}))
