import re
from dataclasses import dataclass
from importlib.resources import files
from importlib.resources.abc import Traversable
from pathlib import Path, PureWindowsPath

import yaml
from yaml.nodes import Node

from ..config import ConfigError, _ConfigLoader, _mapping, _text, agent_log_level
from ..identity.config import DIMENSIONS
from ..stream_config import LiveConfig, load_live_config

RULES_VERSION = "1.0"
DEFAULT_INPUT_TOPIC = "logs-identified"
DEFAULT_OUTPUT_TOPIC = "logs-semantic"
DEFAULT_GROUP = "logsense-semantic"
BUILTIN_PACK = "generic-common"

_CATEGORIES = frozenset(("lifecycle", "request", "dependency", "operation", "validation",
                         "exception", "security", "audit"))
_ACTIONS = frozenset(("started", "received", "called", "completed", "failed", "retried",
                      "timed_out", "rejected", "created", "updated", "deleted"))
_OUTCOMES = frozenset(("success", "failure", "unknown", "not_applicable"))
_LEVELS = frozenset(("trace", "debug", "info", "warn", "warning", "error", "fatal", "critical"))
_CONTEXT_FIELD = re.compile(
    r"(?:level|severity|logger|host|hostname|application|app|service|component|environment|env|"
    r"instance|process|thread|pod|container|namespace)(?:_(?:name|id|text|number))?"
)
_ID = re.compile(r"[A-Za-z0-9_.-]{1,64}")
_TOKEN = re.compile(r"[a-z][a-z0-9_]{0,63}")
_EVENT_TYPE = re.compile(r"[a-z][a-z0-9_]*(?:\.[a-z][a-z0-9_]*)+")
_PATH = re.compile(r"[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+){1,7}")
_TEXT_ATTRIBUTES = frozenset(("operation", "dependency", "resource_type", "error_code"))

_MAX_BYTES = 256 * 1024
_MAX_EXTERNAL_PACKS = 16
_MAX_RULES = 256
_MAX_CLAUSES = 16
_MAX_LITERAL = 256


@dataclass(frozen=True)
class Condition:
    id: str
    path: tuple[str, ...]
    operator: str
    value: str | int | bool
    case_sensitive: bool
    context_only: bool


@dataclass(frozen=True)
class Extractor:
    attribute: str
    path: tuple[str, ...]
    type: str
    unit: str | None
    prefix: str | None
    suffix: str | None


@dataclass(frozen=True)
class Rule:
    id: str
    pack_id: str | None
    priority: int
    mode: str
    conditions: tuple[Condition, ...]
    claims: tuple[tuple[str, str], ...]
    extractors: tuple[Extractor, ...]


@dataclass(frozen=True)
class RulePack:
    pack_id: str
    rules: tuple[Rule, ...]


@dataclass(frozen=True)
class SemanticConfig:
    live: LiveConfig | None
    rules: tuple[Rule, ...]
    log_level: str


class _SemanticLoader(_ConfigLoader):
    def compose_node(self, parent: Node | None, index: Node | int | None) -> Node:
        event = self.peek_event()
        if getattr(event, "anchor", None) is not None:
            raise ConfigError(f"line {event.start_mark.line + 1}: anchors and aliases are not supported")
        node = super().compose_node(parent, index)
        if node.tag == "tag:yaml.org,2002:null":
            raise ConfigError(f"line {node.start_mark.line + 1}: null values are not supported")
        return node


def _read_yaml(path: Path | Traversable, label: str) -> object:
    try:
        with path.open("rb") as stream:
            content = stream.read(_MAX_BYTES + 1)
        if len(content) > _MAX_BYTES:
            raise ConfigError("document exceeds 256 KiB")
        return yaml.load(content.decode("utf-8-sig"), Loader=_SemanticLoader)
    except (OSError, UnicodeError):
        raise ConfigError(f"{label}: cannot read UTF-8 file") from None
    except ConfigError as exc:
        raise ConfigError(f"{label}: {exc}") from None
    except (yaml.YAMLError, ValueError, OverflowError, RecursionError):
        raise ConfigError(f"{label}: invalid YAML") from None


def _items(value: object, label: str) -> list[object]:
    if not isinstance(value, list):
        raise ConfigError(f"{label}: expected a list")
    return value


def _named_mapping(value: object, label: str) -> dict[str, object]:
    if not isinstance(value, dict) or any(not isinstance(key, str) for key in value):
        raise ConfigError(f"{label}: expected a mapping with string keys")
    return value


def _choice(value: object, choices: tuple[str, ...] | frozenset[str], label: str) -> str:
    if not isinstance(value, str) or value not in choices:
        raise ConfigError(f"{label}: unsupported value")
    return value


def _identifier(value: object, label: str, seen: set[str]) -> str:
    if not isinstance(value, str) or not _ID.fullmatch(value):
        raise ConfigError(f"{label}: invalid id")
    if value in seen:
        raise ConfigError(f"{label}: duplicate id")
    seen.add(value)
    return value


def _literal(value: object, label: str, *, nonblank: bool = True) -> str:
    if (not isinstance(value, str) or not 1 <= len(value) <= _MAX_LITERAL
            or (nonblank and not value.strip())):
        qualifier = "nonblank" if nonblank else "nonempty"
        raise ConfigError(f"{label}: expected a {qualifier} string of at most {_MAX_LITERAL} code points")
    return value


def _version(value: object, label: str) -> None:
    if value != RULES_VERSION:
        raise ConfigError(f"{label}: unsupported rules version; expected string {RULES_VERSION}")


def _vocabulary(value: object) -> tuple[frozenset[str], frozenset[str]]:
    data = _mapping(value, "semantic.vocabulary", "categories", "actions")

    def extend(name: str, builtins: frozenset[str]) -> frozenset[str]:
        label = f"semantic.vocabulary.{name}"
        tokens = set(builtins) | {"unknown"}
        for index, token in enumerate(_items(data.get(name, []), label)):
            if not isinstance(token, str) or not _TOKEN.fullmatch(token) or token in tokens:
                raise ConfigError(f"{label}[{index}]: invalid or duplicate vocabulary token")
            tokens.add(token)
        return frozenset(tokens)

    return extend("categories", _CATEGORIES), extend("actions", _ACTIONS)


def _field_path(value: object, label: str) -> tuple[str, ...]:
    if not isinstance(value, str) or len(value) > 128 or not _PATH.fullmatch(value):
        raise ConfigError(f"{label}: invalid field path")
    members = tuple(value.split("."))
    if (members[0] in ("parsed", "source", "attributes") or members == ("raw", "content")
            or (len(members) == 4 and members[:2] == ("identity", "dimensions")
                and members[2] in DIMENSIONS and members[3] == "value")):
        return members
    raise ConfigError(f"{label}: unsupported field path")


def _context_only(path: tuple[str, ...]) -> bool:
    if path[0] in ("source", "identity"):
        return True
    return (path[0] == "parsed"
            and _CONTEXT_FIELD.fullmatch(path[1].casefold().replace("-", "_")) is not None)


def _condition(value: object, label: str, seen: set[str]) -> Condition:
    data = _mapping(value, label, "id", "path", "operator", "value", "case_sensitive")
    identifier = _identifier(data.get("id"), f"{label}.id", seen)
    path = _field_path(data.get("path"), f"{label}.path")
    operator = _choice(data.get("operator"), ("equals", "contains"), f"{label}.operator")
    case_sensitive = data.get("case_sensitive", True)
    if not isinstance(case_sensitive, bool):
        raise ConfigError(f"{label}.case_sensitive: expected a Boolean")
    context = _context_only(path)
    criterion = data.get("value")
    if operator == "contains" or isinstance(criterion, str):
        criterion = _literal(criterion, f"{label}.value")
        if not context and criterion.strip().casefold() in _LEVELS:
            raise ConfigError(f"{label}.value: a log level cannot be meaning-bearing")
    elif not isinstance(criterion, (int, bool)):
        raise ConfigError(f"{label}.value: expected a string, integer or Boolean")
    return Condition(identifier, path, operator, criterion, case_sensitive, context)


def _claims(
    value: object, label: str, vocabulary: tuple[frozenset[str], frozenset[str]],
) -> tuple[tuple[str, str], ...]:
    data = _mapping(value, label, "category", "action", "outcome", "event_type")
    result: list[tuple[str, str]] = []
    for field, choices in zip(("category", "action", "outcome"), (*vocabulary, _OUTCOMES), strict=True):
        if field in data:
            result.append((field, _choice(data[field], choices, f"{label}.{field}")))
    if "event_type" in data:
        event_type = data["event_type"]
        if not isinstance(event_type, str) or len(event_type) > 128 or not _EVENT_TYPE.fullmatch(event_type):
            raise ConfigError(f"{label}.event_type: expected a lowercase dot-separated name")
        result.append(("event_type", event_type))
    return tuple(result)


def _extractors(value: object, label: str) -> tuple[Extractor, ...]:
    data = _named_mapping(value, label)
    if len(data) > _MAX_CLAUSES:
        raise ConfigError(f"{label}: expected at most {_MAX_CLAUSES} extractors")
    result: list[Extractor] = []
    for index, (attribute, definition) in enumerate(data.items()):
        entry = f"{label}[{index}]"
        if not _TOKEN.fullmatch(attribute):
            raise ConfigError(f"{entry}.attribute: invalid attribute name")
        spec = _mapping(definition, entry, "path", "type", "unit", "between")
        path = _field_path(spec.get("path"), f"{entry}.path")
        options = (("duration",) if attribute == "duration_ms" else
                   ("text",) if attribute in _TEXT_ATTRIBUTES else ("text", "integer", "boolean"))
        kind = _choice(spec.get("type"), options, f"{entry}.type")
        unit = None
        if kind == "duration":
            unit = _choice(spec.get("unit"), ("ms", "s"), f"{entry}.unit")
        elif "unit" in spec:
            raise ConfigError(f"{entry}.unit: only duration extractors accept a unit")
        prefix = suffix = None
        if "between" in spec:
            between = _mapping(spec["between"], f"{entry}.between", "prefix", "suffix")
            prefix = _literal(between.get("prefix"), f"{entry}.between.prefix", nonblank=False)
            suffix = _literal(between.get("suffix"), f"{entry}.between.suffix", nonblank=False)
            if prefix == suffix:
                raise ConfigError(f"{entry}.between: expected distinct delimiters")
            if unit is not None:
                token = suffix.lstrip(" ")
                tail = token[len(unit):]
                if not token.startswith(unit) or (tail and (tail[0].isalnum() or tail[0] == "_")):
                    raise ConfigError(f"{entry}.between.suffix: expected the declared duration unit as a token")
        result.append(Extractor(attribute, path, kind, unit, prefix, suffix))
    return tuple(result)


def _rules(
    value: object, label: str, pack_id: str | None,
    vocabulary: tuple[frozenset[str], frozenset[str]], seen: set[str],
) -> tuple[Rule, ...]:
    entries = _items(value, label)
    if len(seen) + len(entries) > _MAX_RULES:
        raise ConfigError(f"{label}: expected at most {_MAX_RULES} total rules")
    result = []
    for index, raw_rule in enumerate(entries):
        entry = f"{label}[{index}]"
        data = _mapping(raw_rule, entry, "id", "priority", "match", "claims", "extract")
        identifier = _identifier(data.get("id"), f"{entry}.id", seen)
        priority = data.get("priority")
        if not isinstance(priority, int) or isinstance(priority, bool) or not -10000 <= priority <= 10000:
            raise ConfigError(f"{entry}.priority: expected an integer from -10000 to 10000")
        match = _mapping(data.get("match"), f"{entry}.match", "all", "any")
        if len(match) != 1:
            raise ConfigError(f"{entry}.match: expected exactly one all or any group")
        mode, clauses = next(iter(match.items()))
        clause_label = f"{entry}.match.{mode}"
        items = _items(clauses, clause_label)
        if not 1 <= len(items) <= _MAX_CLAUSES:
            raise ConfigError(f"{clause_label}: expected 1 to {_MAX_CLAUSES} conditions")
        condition_ids: set[str] = set()
        conditions = tuple(_condition(item, f"{clause_label}[{i}]", condition_ids)
                           for i, item in enumerate(items))
        if all(condition.context_only for condition in conditions):
            raise ConfigError(f"{entry}.match: requires a meaning-bearing condition")
        claims = _claims(data.get("claims", {}), f"{entry}.claims", vocabulary)
        extractors = _extractors(data.get("extract", {}), f"{entry}.extract")
        if not extractors and not any(value != "unknown" for _, value in claims):
            raise ConfigError(f"{entry}: requires a known claim or an extractor")
        result.append(Rule(identifier, pack_id, priority, mode, conditions, claims, extractors))
    return tuple(result)


def _pack(
    path: Path | Traversable, label: str, pack_id: str,
    vocabulary: tuple[frozenset[str], frozenset[str]], seen: set[str],
) -> RulePack:
    data = _mapping(_read_yaml(path, label), label, "pack_id", "rules_version", "rules")
    if data.get("pack_id") != pack_id:
        raise ConfigError(f"{label}.pack_id: must match the configured pack id")
    _version(data.get("rules_version"), f"{label}.rules_version")
    return RulePack(pack_id, _rules(data.get("rules"), f"{label}.rules", pack_id, vocabulary, seen))


def _local_pack_path(value: object, label: str, directory: Path) -> Path:
    name = _text(value, label)
    windows_path = PureWindowsPath(name)
    if windows_path.anchor or re.match(r"[A-Za-z][A-Za-z0-9+.-]*:", name):
        raise ConfigError(f"{label}: expected a relative local file path")
    return directory / name


def _load_rules(value: object, directory: Path) -> tuple[Rule, ...]:
    semantic = _mapping(value, "semantic", "rules_version", "vocabulary", "rules", "rule_packs")
    _version(semantic.get("rules_version", RULES_VERSION), "semantic.rules_version")
    vocabulary = _vocabulary(semantic.get("vocabulary", {}))
    settings = _mapping(semantic.get("rule_packs", {}), "semantic.rule_packs", "files", "enabled")
    declared = _named_mapping(settings.get("files", {}), "semantic.rule_packs.files")
    if len(declared) > _MAX_EXTERNAL_PACKS:
        raise ConfigError(f"semantic.rule_packs.files: expected at most {_MAX_EXTERNAL_PACKS} external packs")

    seen: set[str] = set()
    bundle = files(__package__).joinpath("packs", f"{BUILTIN_PACK}.yaml")
    builtin = _pack(bundle, "bundled rules", BUILTIN_PACK, vocabulary, seen)
    packs = {builtin.pack_id: builtin}
    external_ids = {BUILTIN_PACK}
    for index, (pack_id, pack_path) in enumerate(declared.items()):
        label = f"semantic.rule_packs.files[{index}]"
        identifier = _identifier(pack_id, f"{label}.pack_id", external_ids)
        packs[identifier] = _pack(_local_pack_path(pack_path, label, directory), label, identifier, vocabulary, seen)
    local = _rules(semantic.get("rules", []), "semantic.rules", None, vocabulary, seen)

    label = "semantic.rule_packs.enabled"
    enabled_ids: set[str] = set()
    enabled = []
    for index, enabled_id in enumerate(_items(settings.get("enabled", [BUILTIN_PACK]), label)):
        identifier = _identifier(enabled_id, f"{label}[{index}]", enabled_ids)
        if identifier not in packs:
            raise ConfigError(f"{label}[{index}]: unknown rule pack")
        enabled.append(packs[identifier])
    return local + tuple(rule for pack in enabled for rule in pack.rules)


def load_semantic_config(path: Path, *, preview: bool = False) -> SemanticConfig:
    path = path.absolute()
    data = _mapping(_read_yaml(path, "configuration"), "configuration", "agent", "kafka", "semantic")
    rules = _load_rules(data.get("semantic", {}), path.parent)
    log_level = agent_log_level(data.get("agent", {}))
    live = None
    if not preview or "kafka" in data:
        live = load_live_config(data.get("kafka"), path.parent, resolve=not preview,
                                input_topic=DEFAULT_INPUT_TOPIC, output_topic=DEFAULT_OUTPUT_TOPIC,
                                group=DEFAULT_GROUP)
    return SemanticConfig(live, rules, log_level)
