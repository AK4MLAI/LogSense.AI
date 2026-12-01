import re
from dataclasses import dataclass, fields
from pathlib import Path
from typing import Protocol
from unicodedata import category

import re2

from ..config import ConfigError, _mapping, agent_log_level, load_yaml
from ..event_evidence import IDENTITY_FIELDS, SEMANTIC_FIELDS
from ..stream_config import LiveConfig, load_live_config

_LIMIT = 2**31 - 1
_TYPES = ("request_id", "correlation_id", "transaction_id", "trace_id", "span_id",
          "parent_span_id", "workflow_id")
_SPAN = ("span_id", "parent_span_id")
_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")
type FieldPath = tuple[str, ...]


class FormatPattern(Protocol):
    def fullmatch(self, text: str, /) -> object: ...


@dataclass(frozen=True)
class Normalization:
    trim: bool
    case: str
    prefix: str | None
    suffix: str | None
    format: FormatPattern | None


@dataclass(frozen=True)
class MappingRule:
    kind: str
    field: FieldPath
    normalization: Normalization
    source_id: str | None


@dataclass(frozen=True)
class Rule:
    id: str
    priority: int
    kind: str
    identifiers: tuple[str, ...]
    opens_group: bool = False
    max_difference_seconds: int | None = None


@dataclass(frozen=True)
class TimeConfig:
    allowed_lateness_seconds: int
    max_future_skew_seconds: int
    ingestion_fallback: bool


@dataclass(frozen=True)
class StateConfig:
    retention_seconds: int
    max_scopes: int
    max_active_groups: int
    max_member_refs_per_group: int
    max_identifiers_per_group: int
    max_evidence_per_event: int


@dataclass(frozen=True)
class CorrelationConfig:
    enabled: bool
    scope_fields: tuple[FieldPath, ...] = ()
    identifiers: tuple[MappingRule, ...] = ()
    rules: tuple[Rule, ...] = ()
    time: TimeConfig | None = None
    state: StateConfig | None = None
    conflict_policy: str = "ambiguous"
    live: LiveConfig | None = None
    log_level: str = "INFO"


def valid_text(value: object, limit: int = 256) -> str | None:
    if (isinstance(value, str) and 0 < len(value) <= limit and value.strip()
            and all(category(ch) not in ("Cc", "Cs") for ch in value)):
        return value
    return None


def _text(value: object, label: str, limit: int = 256) -> str:
    if (text := valid_text(value, limit)) is None:
        raise ConfigError(f"{label}: expected a bounded nonempty string without control characters")
    return text


def _integer(value: object, label: str, minimum: int = 1) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or not minimum <= value <= _LIMIT:
        raise ConfigError(f"{label}: expected an integer from {minimum} to {_LIMIT}")
    return value


def _boolean(value: object, label: str) -> bool:
    if not isinstance(value, bool):
        raise ConfigError(f"{label}: expected a boolean")
    return value


def _choice(value: object, label: str, choices: tuple[str, ...]) -> str:
    if isinstance(value, str) and value in choices:
        return value
    raise ConfigError(f"{label}: unsupported value")


def _list(value: object, label: str, maximum: int, minimum: int = 1) -> list[object]:
    if not isinstance(value, list) or not minimum <= len(value) <= maximum:
        raise ConfigError(f"{label}: expected a list of {minimum} to {maximum} items")
    return list(value)


def _path(value: object, label: str) -> FieldPath:
    path = tuple(_text(part, label, 128) for part in _list(value, label, 8, 2))
    if any(part in ("*", "**") for part in path):
        raise ConfigError(f"{label}: wildcard paths are not supported")
    if path[0] in ("attributes", "parsed", "source"):
        return path
    if (len(path) == 4 and path[:2] == ("identity", "dimensions")
            and path[2] in IDENTITY_FIELDS and path[3] == "value"):
        return path
    if path[0] == "semantic" and ((len(path) == 2 and path[1] in SEMANTIC_FIELDS)
                                  or (len(path) == 3 and path[1] == "attributes")):
        return path
    raise ConfigError(f"{label}: unsupported field path")


def _normalization(value: object, label: str) -> Normalization:
    data = _mapping(value, label, "trim", "case", "prefix", "suffix", "format")
    compiled: FormatPattern | None = None
    if "format" in data:
        pattern = _text(data["format"], f"{label}.format")
        options = re2.Options()
        options.log_errors = False
        try:
            compiled = re2.compile(pattern, options=options)
        except re2.error:
            raise ConfigError(f"{label}.format: invalid RE2 pattern") from None
    return Normalization(
        _boolean(data.get("trim", False), f"{label}.trim"),
        _choice(data.get("case", "preserve"), f"{label}.case", ("preserve", "lower", "upper")),
        _text(data["prefix"], f"{label}.prefix") if "prefix" in data else None,
        _text(data["suffix"], f"{label}.suffix") if "suffix" in data else None,
        compiled,
    )


def _mappings(value: object) -> tuple[MappingRule, ...]:
    label = "correlation.identifiers"
    result: list[MappingRule] = []
    seen: set[tuple[str, FieldPath, str | None]] = set()
    for index, value in enumerate(_list(value, label, 64)):
        path = f"{label}[{index}]"
        data = _mapping(value, path, "type", "field", "normalization", "source_id")
        kind = _choice(data.get("type"), f"{path}.type", _TYPES)
        field = _path(data.get("field"), f"{path}.field")
        source = _text(data["source_id"], f"{path}.source_id") if "source_id" in data else None
        key = kind, field, source
        if key in seen:
            raise ConfigError(f"{path}: duplicate identifier mapping")
        seen.add(key)
        result.append(MappingRule(kind, field, _normalization(data.get("normalization"),
                                                              f"{path}.normalization"), source))
    return tuple(result)


def _rule(value: object, label: str) -> Rule:
    if not isinstance(value, dict):
        raise ConfigError(f"{label}: expected a mapping")
    kind = _choice(value.get("kind"), f"{label}.kind", ("exact", "composite", "parent_child", "time_bounded"))
    extras = {
        "exact": ("identifier", "opens_group"), "composite": ("identifiers", "opens_group"),
        "parent_child": (), "time_bounded": ("identifiers", "max_difference_seconds"),
    }
    data = _mapping(value, label, "id", "priority", "kind", *extras[kind])
    name = _text(data.get("id"), f"{label}.id", 64)
    if not _ID.fullmatch(name):
        raise ConfigError(f"{label}.id: unsupported characters")
    priority = _integer(data.get("priority"), f"{label}.priority")
    allowed = tuple(item for item in _TYPES if item not in _SPAN)
    if kind == "parent_child":
        return Rule(name, priority, kind, ("trace_id", *_SPAN))
    if kind == "exact":
        keys = (_choice(data.get("identifier"), f"{label}.identifier", allowed),)
    else:
        path = f"{label}.identifiers"
        keys = tuple(_choice(item, path, allowed) for item in _list(
            data.get("identifiers"), path, len(allowed), 2 if kind == "composite" else 1))
        if len(set(keys)) != len(keys):
            raise ConfigError(f"{path}: expected distinct identifier types")
    if kind == "time_bounded":
        return Rule(name, priority, kind, keys, max_difference_seconds=_integer(
            data.get("max_difference_seconds"), f"{label}.max_difference_seconds"))
    return Rule(name, priority, kind, keys, _boolean(data.get("opens_group", False), f"{label}.opens_group"))


def _rules(value: object, mappings: tuple[MappingRule, ...]) -> tuple[Rule, ...]:
    label = "correlation.rules"
    rules = tuple(_rule(item, f"{label}[{index}]") for index, item in enumerate(_list(value, label, 64)))
    if len({rule.id for rule in rules}) != len(rules) or len({rule.priority for rule in rules}) != len(rules):
        raise ConfigError(f"{label}: duplicate rule ID or priority")
    predicates = {(rule.kind, frozenset(rule.identifiers), rule.max_difference_seconds) for rule in rules}
    if len(predicates) != len(rules):
        raise ConfigError(f"{label}: duplicate rule predicate")
    if not any(rule.opens_group for rule in rules):
        raise ConfigError(f"{label}: at least one opening rule is required")
    available = {item.kind for item in mappings}
    if any(not available.issuperset(rule.identifiers) for rule in rules):
        raise ConfigError(f"{label}: a rule refers to an unmapped identifier type")
    return tuple(sorted(rules, key=lambda rule: rule.priority))


def _time(value: object) -> TimeConfig:
    label = "correlation.time"
    data = _mapping(value, label, "allowed_lateness_seconds", "max_future_skew_seconds", "ingestion_fallback")
    return TimeConfig(
        _integer(data.get("allowed_lateness_seconds"), f"{label}.allowed_lateness_seconds", 0),
        _integer(data.get("max_future_skew_seconds"), f"{label}.max_future_skew_seconds", 0),
        _boolean(data.get("ingestion_fallback"), f"{label}.ingestion_fallback"),
    )


def _state(value: object) -> StateConfig:
    label = "correlation.state"
    keys = tuple(field.name for field in fields(StateConfig))
    data = _mapping(value, label, *keys)
    return StateConfig(*(_integer(data.get(key), f"{label}.{key}", 3 if key == "max_evidence_per_event" else 1)
                         for key in keys))


def load_correlation_config(path: Path, *, preview: bool = False) -> CorrelationConfig:
    top = _mapping(load_yaml(path), "config", "agent", "kafka", "correlation")
    label = "correlation"
    data = _mapping(top.get(label, {"enabled": False}), label, "enabled", "scope", "identifiers",
                    "rules", "conflict_policy", "time", "state")
    enabled = _boolean(data.get("enabled"), f"{label}.enabled")
    scope: tuple[FieldPath, ...] = ()
    if enabled or "scope" in data:
        scope_data = _mapping(data.get("scope"), "correlation.scope", "fields")
        scope = tuple(_path(item, "correlation.scope.fields") for item in
                      _list(scope_data.get("fields"), "correlation.scope.fields", 8))
        if len(scope) != len(set(scope)):
            raise ConfigError("correlation.scope.fields: duplicate scope path")
    mappings = _mappings(data.get("identifiers")) if enabled or "identifiers" in data else ()
    rules = _rules(data.get("rules"), mappings) if enabled or "rules" in data else ()
    time = _time(data.get("time")) if enabled or "time" in data else None
    state = _state(data.get("state")) if enabled or "state" in data else None
    policy = _choice(data.get("conflict_policy", "ambiguous"), "correlation.conflict_policy",
                     ("ambiguous", "prefer_precedence"))
    live = None
    if "kafka" in top:
        live = load_live_config(top["kafka"], path.parent, resolve=not preview, input_topic="logs-pattern-analyzed",
                                output_topic="logs-correlated", group="logsense-correlate")
    elif not preview:
        raise ConfigError("kafka: settings required for live operation")
    return CorrelationConfig(enabled, scope, mappings, rules, time, state, policy, live,
                             agent_log_level(top.get("agent", {})))
