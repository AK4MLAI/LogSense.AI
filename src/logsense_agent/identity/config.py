import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import Literal

from ..config import ConfigError, _mapping, _text, agent_log_level, load_yaml
from ..stream_config import LiveConfig, load_live_config

type Dimension = Literal["application", "service", "component", "host", "instance", "environment"]
type EvidenceKind = Literal["source_profile", "parsed_identity_field", "source_metadata", "configured_extraction"]

DIMENSIONS: tuple[Dimension, ...] = ("application", "service", "component", "host", "instance", "environment")
PRECEDENCE: tuple[EvidenceKind, ...] = ("source_profile", "parsed_identity_field", "source_metadata",
                                      "configured_extraction")


@dataclass(frozen=True)
class FieldRule:
    id: str
    dimension: Dimension
    path: tuple[str, ...]
    kind: EvidenceKind


DEFAULT_FIELDS = (
    *(FieldRule(f"default:{dim}", dim, ("parsed", dim), "parsed_identity_field") for dim in DIMENSIONS),
    FieldRule("default:logger", "component", ("parsed", "logger"), "configured_extraction"),
)


@dataclass(frozen=True)
class Profile:
    id: str
    predicates: tuple[tuple[str, str], ...]
    values: tuple[tuple[Dimension, str], ...]


@dataclass(frozen=True)
class Normalization:
    trim: bool = True
    case: str = "preserve"
    prefix: str = ""
    suffix: str = ""
    aliases: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))

    def transform(self, original: str) -> tuple[str, list[str]]:
        value = original
        applied: list[str] = []
        if self.trim and (trimmed := value.strip()) != value:
            value = trimmed
            applied.append("trim")
        if self.prefix and value.startswith(self.prefix):
            value = value.removeprefix(self.prefix)
            applied.append("strip_prefix")
        if self.suffix and value.endswith(self.suffix):
            value = value.removesuffix(self.suffix)
            applied.append("strip_suffix")
        cased = value.lower() if self.case == "lower" else value.upper() if self.case == "upper" else value
        if cased != value:
            applied.append(self.case)
        return cased, applied


@dataclass(frozen=True)
class RuleConfig:
    fields: tuple[FieldRule, ...] = DEFAULT_FIELDS
    profiles: tuple[Profile, ...] = ()
    order: tuple[EvidenceKind, ...] = PRECEDENCE
    precedence: Mapping[Dimension, tuple[EvidenceKind, ...]] = field(default_factory=lambda: MappingProxyType({}))
    normalization: Mapping[Dimension, Normalization] = field(default_factory=lambda: MappingProxyType({}))


@dataclass(frozen=True)
class IdentityConfig:
    live: LiveConfig | None
    rules: RuleConfig
    log_level: str


def _items(value: object, label: str) -> list[object]:
    if not isinstance(value, list):
        raise ConfigError(f"{label}: expected a list")
    return list(value)


def _choice[T: str](value: object, choices: tuple[T, ...], label: str) -> T:
    for choice in choices:
        if value == choice:
            return choice
    raise ConfigError(f"{label}: unsupported value")


def _id(data: dict[str, object], used: set[str], label: str) -> str:
    value = _text(data.get("id"), label)
    if not re.fullmatch(r"[A-Za-z0-9_-]+", value) or value in used:
        raise ConfigError(f"{label}: invalid or duplicate id")
    used.add(value)
    return value


def _fields(value: object) -> tuple[FieldRule, ...]:
    used: set[str] = set()
    result: list[FieldRule] = []
    for index, item in enumerate(_items(value, "rules.field_mappings")):
        label = f"rules.field_mappings[{index}]"
        data = _mapping(item, label, "id", "dimension", "path", "kind")
        ident = _id(data, used, f"{label}.id")
        dimension = _choice(data.get("dimension"), DIMENSIONS, f"{label}.dimension")
        kind = _choice(data.get("kind"), PRECEDENCE[1:], f"{label}.kind")
        path = _text(data.get("path"), f"{label}.path")
        allowed = {"parsed_identity_field": ("parsed",), "source_metadata": ("source",),
                   "configured_extraction": ("parsed", "attributes")}
        members = tuple(path.split("."))
        if not re.fullmatch(r"[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)+", path) or members[0] not in allowed[kind]:
            raise ConfigError(f"{label}.path: invalid field path for evidence kind")
        result.append(FieldRule(ident, dimension, members, kind))
    return tuple(result)


def _profiles(value: object) -> tuple[Profile, ...]:
    used: set[str] = set()
    result: list[Profile] = []
    for index, item in enumerate(_items(value, "rules.profiles")):
        label = f"rules.profiles[{index}]"
        data = _mapping(item, label, "id", "match", "values")
        ident = _id(data, used, f"{label}.id")
        matches = _mapping(data.get("match"), f"{label}.match", "source_id",
                           "source_location", "source_location_prefix")
        values = _mapping(data.get("values"), f"{label}.values", *DIMENSIONS)
        if not matches or not values:
            raise ConfigError(f"{label}: expected nonempty match and values")
        result.append(Profile(ident, tuple((key, _text(value, f"{label}.match.{key}"))
                                           for key, value in matches.items()),
                              tuple((dim, _text(values[dim], f"{label}.values.{dim}"))
                                    for dim in DIMENSIONS if dim in values)))
    return tuple(result)


def _order(value: object, label: str) -> tuple[EvidenceKind, ...]:
    result = tuple(_choice(item, PRECEDENCE, label) for item in _items(value, label))
    if len(result) != len(PRECEDENCE) or set(result) != set(PRECEDENCE):
        raise ConfigError(f"{label}: expected each evidence kind exactly once")
    return result


def _normalization(value: object, label: str) -> Normalization:
    data = _mapping(value, label, "trim", "case", "strip_prefix", "strip_suffix", "aliases")
    trim = data.get("trim", True)
    if not isinstance(trim, bool):
        raise ConfigError(f"{label}.trim: expected a Boolean")
    case = _choice(data.get("case", "preserve"), ("preserve", "lower", "upper"), f"{label}.case")
    prefix = _text(data["strip_prefix"], f"{label}.strip_prefix") if "strip_prefix" in data else ""
    suffix = _text(data["strip_suffix"], f"{label}.strip_suffix") if "strip_suffix" in data else ""
    normal = Normalization(trim, case, prefix, suffix)
    aliases = data.get("aliases", {})
    if not isinstance(aliases, dict):
        raise ConfigError(f"{label}.aliases: expected a mapping")
    mapped: dict[str, str] = {}
    for key, target in aliases.items():
        alias, _ = normal.transform(_text(key, f"{label}.aliases"))
        canonical, _ = normal.transform(_text(target, f"{label}.aliases"))
        if alias in mapped or not alias.strip() or not canonical.strip():
            raise ConfigError(f"{label}.aliases: invalid or duplicate normalized alias")
        mapped[alias] = canonical
    if mapped.keys() & set(mapped.values()):
        raise ConfigError(f"{label}.aliases: alias chains and cycles are not supported")
    return Normalization(trim, case, prefix, suffix, MappingProxyType(mapped))


def _rules(value: object) -> RuleConfig:
    data = _mapping(value, "rules", "field_mappings", "profiles", "precedence", "normalization")
    order = _mapping(data.get("precedence", {}), "rules.precedence", "default", *DIMENSIONS)
    normal = _mapping(data.get("normalization", {}), "rules.normalization", *DIMENSIONS)
    return RuleConfig(
        _fields(data["field_mappings"]) if "field_mappings" in data else DEFAULT_FIELDS,
        _profiles(data.get("profiles", [])),
        _order(order["default"], "rules.precedence.default") if "default" in order else PRECEDENCE,
        MappingProxyType({dim: _order(order[dim], f"rules.precedence.{dim}") for dim in DIMENSIONS if dim in order}),
        MappingProxyType({dim: _normalization(normal[dim], f"rules.normalization.{dim}")
                          for dim in DIMENSIONS if dim in normal}),
    )


def load_identity_config(path: Path, *, preview: bool = False) -> IdentityConfig:
    path = path.absolute()
    data = _mapping(load_yaml(path), "configuration", "agent", "kafka", "rules")
    rules = _rules(data.get("rules", {}))
    live = (load_live_config(data.get("kafka"), path.parent, resolve=not preview,
                             input_topic="logs-raw", output_topic="logs-identified", group="logsense-identity")
            if not preview or "kafka" in data else None)
    return IdentityConfig(live, rules, agent_log_level(data.get("agent", {})))
