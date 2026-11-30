import re
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Literal

from yaml.nodes import ScalarNode

from ..config import ConfigError, _ConfigLoader, _mapping, agent_log_level, load_yaml
from ..stream_config import LiveConfig, load_live_config
from .normalization import MAX_MESSAGE_BYTES, NormalizationRule, compile_rule

IDENTITY_DIMENSIONS = ("application", "service", "component", "host", "instance", "environment")
SEMANTIC_FIELDS = ("category", "action", "outcome", "event_type", "error_code")
DIMENSIONS = (*IDENTITY_DIMENSIONS, *(f"semantic.{field}" for field in SEMANTIC_FIELDS),
              "parsed.level", "message")
_RULE_ID = re.compile(r"[a-z][a-z0-9._-]{0,63}")
_POLICY_VERSION = re.compile(r"[0-9]{1,4}\.[0-9]{1,4}")
_REPETITION_PREDICATES = frozenset(("count", "rate_per_second"))
_EVENT_SELECTORS = frozenset(("semantic.event_type", "semantic.error_code", "message"))
type PolicyAction = Literal["exclude", "noise", "potential_noise"]
type PolicyValue = str | int | Decimal


class _NoiseLoader(_ConfigLoader):
    def construct_decimal(self, node: ScalarNode) -> Decimal:
        text = self.construct_scalar(node).replace("_", "")
        if text.lower().lstrip("+-") in (".inf", ".nan"):
            text = text.replace(".", "")
        try:
            return Decimal(text)
        except InvalidOperation:
            raise ConfigError(f"configuration line {node.start_mark.line + 1}: invalid decimal") from None


_NoiseLoader.add_constructor("tag:yaml.org,2002:float", _NoiseLoader.construct_decimal)


@dataclass(frozen=True)
class Dimension:
    name: str
    missing: str = "marker"


DEFAULT_DIMENSIONS = (
    Dimension("service"), Dimension("component"), Dimension("semantic.event_type"),
    Dimension("semantic.outcome"), Dimension("message", "require"),
)


@dataclass(frozen=True)
class Policy:
    id: str
    version: str
    priority: int
    action: PolicyAction
    reason: str
    predicates: tuple[tuple[str, PolicyValue], ...]


@dataclass(frozen=True)
class NoiseConfig:
    log_level: str
    live: LiveConfig | None
    enabled: bool
    window_seconds: int
    repetition_threshold: int
    future_skew_seconds: int
    fallback_to_ingested_at: bool
    max_groups: int
    expiry_seconds: int
    dimensions: tuple[Dimension, ...]
    normalization: tuple[NormalizationRule, ...]
    policies: tuple[Policy, ...]


def _integer(value: object, label: str, low: int, high: int) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or not low <= value <= high:
        raise ConfigError(f"{label}: expected an integer from {low} to {high}")
    return value


def _boolean(value: object, label: str) -> bool:
    if not isinstance(value, bool):
        raise ConfigError(f"{label}: expected a boolean")
    return value


def _dimensions(value: object) -> tuple[Dimension, ...]:
    grouping = _mapping(value, "noise.grouping", "dimensions")
    if "dimensions" not in grouping:
        return DEFAULT_DIMENSIONS
    entries = grouping["dimensions"]
    if not isinstance(entries, list) or not 1 <= len(entries) <= len(DIMENSIONS):
        raise ConfigError("noise.grouping.dimensions: expected a nonempty list of distinct dimensions")
    dimensions = []
    seen: set[str] = set()
    for index, entry in enumerate(entries):
        label = f"noise.grouping.dimensions[{index}]"
        dimension = _mapping(entry, label, "name", "missing")
        name, missing = dimension.get("name"), dimension.get("missing", "marker")
        if not isinstance(name, str) or name not in DIMENSIONS or name in seen:
            raise ConfigError(f"{label}.name: unsupported or duplicate dimension")
        if not isinstance(missing, str) or missing not in ("marker", "omit", "require"):
            raise ConfigError(f"{label}.missing: expected marker, omit, or require")
        seen.add(name)
        dimensions.append(Dimension(name, missing))
    return tuple(dimensions)


def _bounded_text(value: object, label: str, limit: int, *, allow_empty: bool = False) -> str:
    if not isinstance(value, str) or (not allow_empty and not value.strip()):
        raise ConfigError(f"{label}: expected text")
    try:
        if len(value) <= limit and len(value.encode("utf-8")) <= limit:
            return value
    except UnicodeError:
        raise ConfigError(f"{label}: invalid UTF-8 text") from None
    raise ConfigError(f"{label}: text exceeds {limit} UTF-8 bytes")


def _unique_id(value: object, label: str, seen: set[str]) -> str:
    if not isinstance(value, str) or _RULE_ID.fullmatch(value) is None or value in seen:
        raise ConfigError(f"{label}: invalid or duplicate identifier")
    seen.add(value)
    return value


def _normalization(value: object) -> tuple[NormalizationRule, ...]:
    if not isinstance(value, list) or len(value) > 16:
        raise ConfigError("noise.normalization: expected a list of at most 16 rules")
    seen: set[str] = set()
    rules = []
    for index, entry in enumerate(value):
        label = f"noise.normalization[{index}]"
        rule = _mapping(entry, label, "id", "pattern", "replacement")
        rule_id = _unique_id(rule.get("id"), f"{label}.id", seen)
        pattern = _bounded_text(rule.get("pattern"), f"{label}.pattern", 256, allow_empty=True)
        if not pattern:
            raise ConfigError(f"{label}.pattern: expected a nonempty pattern")
        replacement = _bounded_text(rule.get("replacement"), f"{label}.replacement", 256, allow_empty=True)
        rules.append(compile_rule(rule_id, pattern, replacement, label))
    return tuple(rules)


def _action(value: object, label: str) -> PolicyAction:
    if value == "exclude":
        return "exclude"
    if value == "noise":
        return "noise"
    if value == "potential_noise":
        return "potential_noise"
    raise ConfigError(f"{label}.action: unsupported action")


def _rate(value: object, label: str) -> Decimal:
    if isinstance(value, int) and not isinstance(value, bool):
        value = Decimal(value)
    if isinstance(value, Decimal) and value.is_finite() and 0 < value <= 1_000_000:
        exponent = value.as_tuple().exponent
        if isinstance(exponent, int) and exponent >= -6:
            return value
    raise ConfigError(f"{label}: expected a positive decimal up to 1000000, at most six fractional places")


def _predicates(value: object, label: str) -> dict[str, PolicyValue]:
    fields = _mapping(value, label, *DIMENSIONS, "count", "rate_per_second", "window_seconds")
    if not fields:
        raise ConfigError(f"{label}: expected at least one predicate")
    result: dict[str, PolicyValue] = {}
    for field in sorted(fields):
        path = f"{label}.{field}"
        operator = "gte" if field in _REPETITION_PREDICATES else "eq"
        condition = _mapping(fields[field], f"{path} (expected {operator})", operator)
        operand = condition.get(operator)
        if field == "count":
            result[field] = _integer(operand, f"{path}.{operator}", 1, 1_000_000)
        elif field == "window_seconds":
            result[field] = _integer(operand, f"{path}.{operator}", 1, 86400)
        elif field == "rate_per_second":
            result[field] = _rate(operand, f"{path}.{operator}")
        else:
            result[field] = _bounded_text(operand, f"{path}.{operator}",
                                          MAX_MESSAGE_BYTES if field == "message" else 1024)
    return result


def _policies(value: object) -> tuple[Policy, ...]:
    if not isinstance(value, list) or len(value) > 64:
        raise ConfigError("noise.policies: expected a list of at most 64 policies")
    seen: set[str] = set()
    priorities: set[tuple[bool, int]] = set()
    policies = []
    for index, entry in enumerate(value):
        label = f"noise.policies[{index}]"
        data = _mapping(entry, label, "id", "version", "priority", "action", "reason", "match")
        rule_id = _unique_id(data.get("id"), f"{label}.id", seen)
        version = data.get("version")
        if not isinstance(version, str) or _POLICY_VERSION.fullmatch(version) is None:
            raise ConfigError(f"{label}.version: expected a major.minor string")
        action = _action(data.get("action"), label)
        priority = _integer(data.get("priority"), f"{label}.priority", -10000, 10000)
        rank = (action == "exclude", priority)
        if rank in priorities:
            raise ConfigError(f"{label}.priority: duplicate priority in policy tier")
        priorities.add(rank)
        reason = _bounded_text(data.get("reason"), f"{label}.reason", 256)
        predicates = _predicates(data.get("match"), f"{label}.match")
        if action == "noise":
            if not _REPETITION_PREDICATES.intersection(predicates):
                raise ConfigError(f"{label}.match: noise requires a repetition predicate")
            if not _EVENT_SELECTORS.intersection(predicates):
                raise ConfigError(f"{label}.match: noise requires an event-identifying predicate")
        policies.append(Policy(rule_id, version, priority, action, reason, tuple(predicates.items())))
    return tuple(sorted(policies, key=lambda rule: (rule.action != "exclude", -rule.priority)))


def load_noise_config(path: Path, *, preview: bool = False) -> NoiseConfig:
    path = path.absolute()
    data = _mapping(load_yaml(path, loader=_NoiseLoader), "configuration", "agent", "kafka", "noise")
    log_level = agent_log_level(data.get("agent", {}))
    noise = _mapping(data.get("noise", {}), "noise", "config_version", "enabled", "window_seconds",
                     "repetition_threshold", "future_skew_seconds", "fallback_to_ingested_at",
                     "state", "grouping", "normalization", "policies")
    if noise.get("config_version", "1.0") != "1.0":
        raise ConfigError("noise.config_version: unsupported version")
    window = _integer(noise.get("window_seconds", 60), "noise.window_seconds", 1, 86400)
    state = _mapping(noise.get("state", {}), "noise.state", "max_groups", "expiry_seconds")
    live = None
    if not preview or "kafka" in data:
        live = load_live_config(data.get("kafka"), path.parent, resolve=not preview,
                                input_topic="logs-semantic", output_topic="logs-noise-analyzed",
                                group="logsense-noise")
    return NoiseConfig(
        log_level, live, _boolean(noise.get("enabled", True), "noise.enabled"), window,
        _integer(noise.get("repetition_threshold", 2), "noise.repetition_threshold", 2, 1_000_000),
        _integer(noise.get("future_skew_seconds", 30), "noise.future_skew_seconds", 0, 3600),
        _boolean(noise.get("fallback_to_ingested_at", True), "noise.fallback_to_ingested_at"),
        _integer(state.get("max_groups", 10000), "noise.state.max_groups", 1, 100000),
        _integer(state.get("expiry_seconds", max(300, window)), "noise.state.expiry_seconds", window, 604800),
        _dimensions(noise.get("grouping", {})),
        _normalization(noise.get("normalization", [])),
        _policies(noise.get("policies", [])),
    )
