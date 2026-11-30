import hashlib
import json
from dataclasses import dataclass
from typing import Literal

from .. import event_codec
from ..event_codec import InvalidInput, JsonObject
from ..event_evidence import object_or_empty, upstream_evidence
from .config import (
    ATTRIBUTE_FIELDS,
    REPETITION_ID,
    CoOccurrenceRule,
    Dimension,
    DistributionRule,
)

ADDITION = "pattern_analysis"
KEY_VERSION = "1.0"
type Entry = tuple[str, Literal["unknown"]] | tuple[str, Literal["value", "fallback"], str]


@dataclass(frozen=True)
class Key:
    id: str
    entries: tuple[Entry, ...]


def decode_event(wire: bytes | None) -> JsonObject:
    event = event_codec.decode_event(wire, addition=ADDITION)
    for name in ("semantic", "noise_analysis"):
        value = event.get(name)
        if value is not None and not isinstance(value, dict):
            raise InvalidInput("invalid_envelope")
    return event


def evidence(event: JsonObject) -> dict[str, str]:
    result = upstream_evidence(event, limit=256, attributes=ATTRIBUTE_FIELDS)
    noise = object_or_empty(event.get("noise_analysis"))
    if noise.get("noise_analysis_version") == "1.0":
        repetition = object_or_empty(noise.get("repetition"))
        group_id = repetition.get("group_id")
        if (repetition.get("group_key_version") == "1.0" and isinstance(group_id, str)
                and REPETITION_ID.fullmatch(group_id)):
            result["repetition.group_id"] = group_id
    return result


def identifier(prefix: str, parts: object) -> str:
    encoded = json.dumps(parts, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return prefix + hashlib.sha256(encoded).hexdigest()


def make_key(dimensions: tuple[Dimension, ...], values: dict[str, str],
             kind: Literal["scope", "group"]) -> Key | None:
    entries: list[Entry] = []
    for dim in dimensions:
        if dim.field in values:
            entries.append((dim.field, "value", values[dim.field]))
        elif dim.missing == "unknown":
            entries.append((dim.field, "unknown"))
        elif dim.missing == "fallback" and dim.fallback is not None:
            entries.append((dim.field, "fallback", dim.fallback))
        else:
            return None
    return Key(identifier("ps-" if kind == "scope" else "pg-", [KEY_VERSION, kind, entries]), tuple(entries))


def distribution_key(rule: DistributionRule) -> Key:
    entries: tuple[Entry, ...] = ((rule.field, "value", rule.value),)
    return Key(identifier("pg-", [KEY_VERSION, "group", entries]), entries)


def combination_key(rule: CoOccurrenceRule) -> Key:
    members = [(member.id, member.match) for member in rule.members]
    return Key(identifier("pg-", [KEY_VERSION, "co_occurrence", members]), ())
