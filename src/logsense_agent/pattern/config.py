import re
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

from ..config import (
    ConfigError,
    DecimalConfigLoader,
    _mapping,
    agent_log_level,
    load_yaml,
)
from ..event_evidence import IDENTITY_FIELDS, OUTCOMES, SEMANTIC_FIELDS
from ..stream_config import LiveConfig, load_live_config

ATTRIBUTE_FIELDS = {"error_code": "error_code", "operation": "operation", "dependency": "dependency",
                    "resource": "resource_type"}
FIELDS = (*IDENTITY_FIELDS, *(f"semantic.{name}" for name in (*SEMANTIC_FIELDS, *ATTRIBUTE_FIELDS)),
          "repetition.group_id")
DETECTORS = ("frequency", "novelty", "distribution", "co_occurrence")
_ID = re.compile(r"[a-z][a-z0-9._-]{0,63}")
_REVISION = re.compile(r"[0-9]{1,4}\.[0-9]{1,4}")
REPETITION_ID = re.compile(r"rep-[0-9a-f]{64}")
_LIMIT = 1_000_000_000
type Selector = tuple[tuple[str, str], ...]


@dataclass(frozen=True)
class Dimension:
    field: str
    missing: str = "skip"
    fallback: str | None = None


SCOPE = (Dimension("service"),)
GROUPING = (Dimension("semantic.event_type"),)


@dataclass(frozen=True)
class TimeConfig:
    width: int
    lateness: int
    future_skew: int
    fallback: bool


@dataclass(frozen=True)
class StateConfig:
    retention: int
    scopes: int
    frequency_groups: int
    groups_per_scope: int
    signatures: int
    empty_windows: int


@dataclass(frozen=True)
class Rule:
    id: str
    version: str
    scope_match: Selector


@dataclass(frozen=True)
class Threshold:
    kind: str
    value: int | Decimal
    min_absolute: Decimal | None


@dataclass(frozen=True)
class Baseline:
    kind: str
    value: Decimal | None


@dataclass(frozen=True)
class FrequencyRule(Rule):
    direction: str
    measure: str
    group_match: Selector
    threshold: Threshold
    minimum: int | None
    baseline: Baseline | None


@dataclass(frozen=True)
class Rolling:
    history: int
    minimum: int
    age: int
    include_anomalous: bool


@dataclass(frozen=True)
class FrequencyConfig:
    enabled: bool
    scope: tuple[Dimension, ...]
    grouping: tuple[Dimension, ...]
    rules: tuple[FrequencyRule, ...]
    rolling: Rolling | None


@dataclass(frozen=True)
class NoveltyConfig:
    enabled: bool
    scope: tuple[Dimension, ...]
    grouping: tuple[Dimension, ...]
    rule: Rule
    retention: int
    redetect: bool


@dataclass(frozen=True)
class DistributionRule(Rule):
    field: str
    value: str
    baseline_share: Decimal
    minimum: int
    points: Decimal


@dataclass(frozen=True)
class Member:
    id: str
    match: Selector
    minimum: int


@dataclass(frozen=True)
class CoOccurrenceRule(Rule):
    members: tuple[Member, ...]


@dataclass(frozen=True)
class AggregateConfig[R: Rule]:
    enabled: bool
    scope: tuple[Dimension, ...]
    rules: tuple[R, ...]


@dataclass(frozen=True)
class PatternConfig:
    live: LiveConfig | None
    log_level: str
    enabled: bool
    time: TimeConfig
    state: StateConfig
    max_findings: int
    frequency: FrequencyConfig
    novelty: NoveltyConfig
    distribution: AggregateConfig[DistributionRule]
    co_occurrence: AggregateConfig[CoOccurrenceRule]
    severity: dict[tuple[str, str], str]


def _integer(value: object, label: str, low: int, high: int) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or not low <= value <= high:
        raise ConfigError(f"{label}: expected an integer from {low} to {high}")
    return value


def _boolean(value: object, label: str) -> bool:
    if not isinstance(value, bool):
        raise ConfigError(f"{label}: expected a boolean")
    return value


def _text(value: object, label: str) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > 256:
        raise ConfigError(f"{label}: expected nonblank text of at most 256 UTF-8 bytes")
    try:
        if len(value.encode("utf-8")) <= 256:
            return value
    except UnicodeError:
        raise ConfigError(f"{label}: invalid UTF-8 text") from None
    raise ConfigError(f"{label}: text exceeds 256 UTF-8 bytes")


def _dimensions(value: object, label: str) -> tuple[Dimension, ...]:
    if not isinstance(value, list) or not 1 <= len(value) <= 8:
        raise ConfigError(f"{label}: expected 1 to 8 distinct dimensions")
    dimensions: list[Dimension] = []
    seen: set[str] = set()
    for index, entry in enumerate(value):
        path = f"{label}[{index}]"
        data = _mapping(entry, path, "field", "missing", "fallback")
        name, missing = data.get("field"), data.get("missing", "skip")
        if not isinstance(name, str) or name not in FIELDS or name in seen:
            raise ConfigError(f"{path}.field: unsupported or duplicate dimension")
        if not isinstance(missing, str) or missing not in ("skip", "unknown", "fallback"):
            raise ConfigError(f"{path}.missing: unsupported missing-value mode")
        if missing != "fallback" and "fallback" in data:
            raise ConfigError(f"{path}.fallback: requires fallback mode")
        fallback = _text(data.get("fallback"), f"{path}.fallback") if missing == "fallback" else None
        seen.add(name)
        dimensions.append(Dimension(name, missing, fallback))
    return tuple(dimensions)


def _time(value: object) -> TimeConfig:
    data = _mapping(value, "pattern.time", "window_seconds", "allowed_lateness_seconds",
                    "future_skew_seconds", "fallback_to_ingested_at")
    width = _integer(data.get("window_seconds", 300), "pattern.time.window_seconds", 1, 86400)
    max_lateness = min(3600, 15 * width)
    return TimeConfig(
        width, _integer(data.get("allowed_lateness_seconds", min(30, max_lateness)),
                        "pattern.time.allowed_lateness_seconds", 0, max_lateness),
        _integer(data.get("future_skew_seconds", 30), "pattern.time.future_skew_seconds", 0, 3600),
        _boolean(data.get("fallback_to_ingested_at", True), "pattern.time.fallback_to_ingested_at"),
    )


def _state(value: object, time: TimeConfig) -> StateConfig:
    data = _mapping(value, "pattern.state", "retention_seconds", "max_scopes_per_detector",
                    "max_frequency_groups", "max_frequency_groups_per_scope", "max_novelty_signatures",
                    "max_empty_windows_per_scope_step")
    minimum = time.width + time.lateness
    groups = _integer(data.get("max_frequency_groups", 1024), "pattern.state.max_frequency_groups", 1, 4096)
    return StateConfig(
        _integer(data.get("retention_seconds", max(3600, minimum)), "pattern.state.retention_seconds", minimum, 604800),
        _integer(data.get("max_scopes_per_detector", 128), "pattern.state.max_scopes_per_detector", 1, 512),
        groups, _integer(data.get("max_frequency_groups_per_scope", min(128, groups)),
                         "pattern.state.max_frequency_groups_per_scope", 1, min(256, groups)),
        _integer(data.get("max_novelty_signatures", 4096), "pattern.state.max_novelty_signatures", 1, 16384),
        _integer(data.get("max_empty_windows_per_scope_step", 4), "pattern.state.max_empty_windows_per_scope_step", 0, 16),
    )


def _choice(value: object, path: str, *allowed: str) -> str:
    if not isinstance(value, str) or value not in allowed:
        raise ConfigError(f"{path}: unsupported value")
    return value


def _decimal(value: object, path: str, *, high: int = _LIMIT, positive: bool = False) -> Decimal:
    if isinstance(value, int) and not isinstance(value, bool):
        value = Decimal(value)
    if isinstance(value, Decimal) and value.is_finite() and 0 <= value <= high and (not positive or value > 0):
        exponent = value.as_tuple().exponent
        if isinstance(exponent, int) and exponent >= -6:
            return value
    raise ConfigError(f"{path}: expected a decimal in range with at most six fractional places")


def _identifier(value: object, path: str, grammar: re.Pattern[str] = _ID) -> str:
    if not isinstance(value, str) or grammar.fullmatch(value) is None:
        raise ConfigError(f"{path}: invalid identifier or version")
    return value


def _options(data: dict[str, object], key: str, default: tuple[Dimension, ...], path: str) -> tuple[Dimension, ...]:
    return _dimensions(data[key], f"{path}.{key}") if key in data else default


def _selector(value: object, path: str, fields: tuple[str, ...], *, complete: bool = False) -> Selector:
    data = _mapping(value, path, *fields)
    if not 1 <= len(data) <= 8 or (complete and len(data) != len(fields)):
        raise ConfigError(f"{path}: invalid selector fields")
    return tuple((key, _selectable_text(data[key], key, f"{path}.{key}")) for key in sorted(data))


def _selectable_text(value: object, name: str, path: str) -> str:
    text = _text(value, path)
    if ((name.startswith("semantic.") and text == "unknown")
            or (name == "semantic.outcome" and text not in OUTCOMES)
            or (name == "repetition.group_id" and not REPETITION_ID.fullmatch(text))):
        raise ConfigError(f"{path}: not a supported evidence value")
    return text


def _rule(data: dict[str, object], path: str, scope: tuple[Dimension, ...]) -> Rule:
    return Rule(_identifier(data.get("id"), f"{path}.id"),
                _identifier(data.get("version"), f"{path}.version", _REVISION),
                _selector(data["scope_match"], f"{path}.scope_match", tuple(item.field for item in scope))
                if "scope_match" in data else ())


def _rules_list(value: object, path: str) -> list[object]:
    if not isinstance(value, list) or len(value) > 16:
        raise ConfigError(f"{path}.rules: expected at most 16 rules")
    return value


def _unique(rules: list[Rule], path: str) -> None:
    if len({rule.id for rule in rules}) != len(rules):
        raise ConfigError(f"{path}.rules: duplicate rule identifier")


def _frequency(value: object, time: TimeConfig, state: StateConfig) -> FrequencyConfig:
    path = "pattern.detectors.frequency"
    data = _mapping(value, path, "enabled", "scope", "grouping", "rules", "rolling_baseline")
    scope = _options(data, "scope", SCOPE, path)
    grouping = _options(data, "grouping", GROUPING, path)
    rules: list[FrequencyRule] = []
    for index, entry in enumerate(_rules_list(data.get("rules", []), path)):
        label = f"{path}.rules[{index}]"
        row = _mapping(entry, label, "id", "version", "scope_match", "group_match", "direction",
                       "measure", "threshold", "min_observed_count", "baseline")
        base = _rule(row, label, scope)
        direction = _choice(row.get("direction"), f"{label}.direction", "increase", "decrease")
        measure = _choice(row.get("measure"), f"{label}.measure", "count", "rate_per_second")
        raw = _mapping(row.get("threshold"), f"{label}.threshold", "kind", "value", "min_absolute")
        kind = _choice(raw.get("kind"), f"{label}.threshold.kind", "fixed", "percent", "ratio")
        threshold_path = f"{label}.threshold.value"
        baseline = None
        absolute = None
        if kind == "fixed":
            if "baseline" in row or "min_absolute" in raw:
                raise ConfigError(f"{label}.baseline: fixed rules do not accept a baseline or min_absolute")
            threshold = (_integer(raw.get("value"), threshold_path, 0, _LIMIT) if measure == "count"
                         else _decimal(raw.get("value"), threshold_path))
        else:
            maximum = 100 if kind == "percent" and direction == "decrease" else _LIMIT
            threshold = _decimal(raw.get("value"), threshold_path, high=maximum, positive=True)
            if kind == "ratio" and threshold <= 1:
                raise ConfigError(f"{threshold_path}: ratio must exceed one")
            absolute = _decimal(raw.get("min_absolute"), f"{label}.threshold.min_absolute", positive=True)
            reference = _mapping(row.get("baseline"), f"{label}.baseline", "kind", "value")
            source = _choice(reference.get("kind"), f"{label}.baseline.kind", "configured", "rolling")
            if source == "rolling" and "value" in reference:
                raise ConfigError(f"{label}.baseline.value: rolling baseline cannot have a configured value")
            baseline = Baseline(source, _decimal(reference.get("value"), f"{label}.baseline.value")
                                if source == "configured" else None)
        if direction == "decrease" and "min_observed_count" in row:
            raise ConfigError(f"{label}.min_observed_count: only supported for increases")
        minimum = (_integer(row.get("min_observed_count", 0), f"{label}.min_observed_count", 0, _LIMIT)
                   if direction == "increase" else None)
        group = (_selector(row["group_match"], f"{label}.group_match", tuple(dim.field for dim in grouping),
                           complete=True) if "group_match" in row else ())
        rules.append(FrequencyRule(base.id, base.version, base.scope_match, direction, measure, group,
                                   Threshold(kind, threshold, absolute), minimum, baseline))
    _unique(list(rules), path)
    enabled = _boolean(data.get("enabled", bool(rules)), f"{path}.enabled")
    if enabled and not rules:
        raise ConfigError(f"{path}.rules: enabled detector requires rules")
    needs_history = any(rule.baseline is not None and rule.baseline.kind == "rolling" for rule in rules)
    rolling = None
    if needs_history or "rolling_baseline" in data:
        label = f"{path}.rolling_baseline"
        raw = _mapping(data.get("rolling_baseline"), label, "history_windows", "min_windows",
                       "max_age_seconds", "include_anomalous")
        history = _integer(raw.get("history_windows"), f"{label}.history_windows", 1, 64)
        rolling = Rolling(history, _integer(raw.get("min_windows"), f"{label}.min_windows", 1, history),
                          _integer(raw.get("max_age_seconds", state.retention), f"{label}.max_age_seconds",
                                   time.width, 604800),
                          _boolean(raw.get("include_anomalous", False), f"{label}.include_anomalous"))
    return FrequencyConfig(enabled, scope, grouping, tuple(rules), rolling)


def _novelty(value: object) -> NoveltyConfig:
    path = "pattern.detectors.novelty"
    data = _mapping(value, path, "enabled", "scope", "grouping", "id", "version", "scope_match",
                    "retention_seconds", "redetect_after_expiry")
    scope = _options(data, "scope", SCOPE, path)
    return NoveltyConfig(
        _boolean(data.get("enabled", True), f"{path}.enabled"), scope,
        _options(data, "grouping", GROUPING, path),
        _rule({"id": "first-seen", "version": "1.0", **data}, path, scope),
        _integer(data.get("retention_seconds", 86400), f"{path}.retention_seconds", 1, 604800),
        _boolean(data.get("redetect_after_expiry", True), f"{path}.redetect_after_expiry"),
    )


def _distribution(value: object) -> AggregateConfig[DistributionRule]:
    path = "pattern.detectors.distribution"
    data = _mapping(value, path, "enabled", "scope", "rules")
    scope = _options(data, "scope", SCOPE, path)
    rules: list[DistributionRule] = []
    for index, entry in enumerate(_rules_list(data.get("rules", []), path)):
        label = f"{path}.rules[{index}]"
        row = _mapping(entry, label, "id", "version", "scope_match", "field", "value", "baseline_share",
                       "min_sample_count", "min_change_points")
        base = _rule(row, label, scope)
        name = _choice(row.get("field"), f"{label}.field", "semantic.outcome", "semantic.category",
                       "semantic.event_type")
        selected = _selectable_text(row.get("value"), name, f"{label}.value")
        rules.append(DistributionRule(
            base.id, base.version, base.scope_match, name, selected,
            _decimal(row.get("baseline_share"), f"{label}.baseline_share", high=1),
            _integer(row.get("min_sample_count"), f"{label}.min_sample_count", 1, _LIMIT),
            _decimal(row.get("min_change_points"), f"{label}.min_change_points", high=100, positive=True),
        ))
    return _aggregate(data, path, scope, rules)


def _members(value: object, path: str) -> tuple[Member, ...]:
    if not isinstance(value, list) or not 2 <= len(value) <= 4:
        raise ConfigError(f"{path}: expected two to four members")
    members: list[Member] = []
    for index, entry in enumerate(value):
        label = f"{path}[{index}]"
        row = _mapping(entry, label, "id", "match", "min_count")
        name = _identifier(row.get("id"), f"{label}.id")
        selector = _selector(row.get("match"), f"{label}.match", FIELDS)
        for before in members:
            if before.id == name:
                raise ConfigError(f"{label}.id: duplicate member identifier")
            existing = dict(before.match)
            if not any(field in existing and existing[field] != expected for field, expected in selector):
                raise ConfigError(f"{label}.match: members must be mutually exclusive")
        members.append(Member(name, selector, _integer(row.get("min_count"), f"{label}.min_count", 1, _LIMIT)))
    return tuple(sorted(members, key=lambda member: member.id))


def _co_occurrence(value: object) -> AggregateConfig[CoOccurrenceRule]:
    path = "pattern.detectors.co_occurrence"
    data = _mapping(value, path, "enabled", "scope", "rules")
    scope = _options(data, "scope", SCOPE, path)
    rules: list[CoOccurrenceRule] = []
    for index, entry in enumerate(_rules_list(data.get("rules", []), path)):
        label = f"{path}.rules[{index}]"
        row = _mapping(entry, label, "id", "version", "scope_match", "members")
        base = _rule(row, label, scope)
        rules.append(CoOccurrenceRule(base.id, base.version, base.scope_match,
                                     _members(row.get("members"), f"{label}.members")))
    return _aggregate(data, path, scope, rules)


def _aggregate[R: Rule](data: dict[str, object], path: str, scope: tuple[Dimension, ...],
                        rules: list[R]) -> AggregateConfig[R]:
    _unique(list(rules), path)
    enabled = _boolean(data.get("enabled", False), f"{path}.enabled")
    if enabled and not rules:
        raise ConfigError(f"{path}.rules: enabled detector requires rules")
    return AggregateConfig(enabled, scope, tuple(rules))


def _severity(value: object, declared: set[tuple[str, str]]) -> dict[tuple[str, str], str]:
    if not isinstance(value, list) or len(value) > 64:
        raise ConfigError("pattern.severity: expected a list of at most 64 assignments")
    result: dict[tuple[str, str], str] = {}
    for index, entry in enumerate(value):
        path = f"pattern.severity[{index}]"
        row = _mapping(entry, path, "detector", "rule_id", "level")
        key = (_choice(row.get("detector"), f"{path}.detector", *DETECTORS),
               _identifier(row.get("rule_id"), f"{path}.rule_id"))
        if key in result or key not in declared:
            raise ConfigError(f"{path}.rule_id: duplicate or undeclared detector rule")
        result[key] = _choice(row.get("level"), f"{path}.level", "info", "low", "medium", "high", "critical")
    return result


def load_pattern_config(path: Path, *, preview: bool = False) -> PatternConfig:
    path = path.absolute()
    top = _mapping(load_yaml(path, loader=DecimalConfigLoader), "configuration", "agent", "kafka", "pattern")
    data = _mapping(top.get("pattern", {}), "pattern", "config_version", "enabled", "time", "state",
                    "max_findings_per_event", "detectors", "severity")
    if data.get("config_version", "1.0") != "1.0":
        raise ConfigError("pattern.config_version: unsupported version")
    time = _time(data.get("time", {}))
    state = _state(data.get("state", {}), time)
    detectors = _mapping(data.get("detectors", {}), "pattern.detectors", *DETECTORS)
    frequency = _frequency(detectors.get("frequency", {}), time, state)
    novelty = _novelty(detectors.get("novelty", {}))
    distribution = _distribution(detectors.get("distribution", {}))
    co_occurrence = _co_occurrence(detectors.get("co_occurrence", {}))
    declared = {("frequency", rule.id) for rule in frequency.rules}
    declared.add(("novelty", novelty.rule.id))
    declared.update(("distribution", rule.id) for rule in distribution.rules)
    declared.update(("co_occurrence", rule.id) for rule in co_occurrence.rules)
    live = None
    if not preview or "kafka" in top:
        live = load_live_config(top.get("kafka"), path.parent, resolve=not preview,
                                input_topic="logs-noise-analyzed", output_topic="logs-pattern-analyzed",
                                group="logsense-pattern")
    return PatternConfig(
        live, agent_log_level(top.get("agent", {})), _boolean(data.get("enabled", True), "pattern.enabled"),
        time, state,
        _integer(data.get("max_findings_per_event", 32), "pattern.max_findings_per_event", 1, 64),
        frequency, novelty, distribution, co_occurrence, _severity(data.get("severity", []), declared),
    )
