import hashlib
import json

from .. import event_codec
from ..event_codec import InvalidInput, JsonObject, output_key
from ..event_evidence import evidence_text, object_or_empty, upstream_evidence
from .config import Dimension

ADDITION = "noise_analysis"
__all__ = ["ADDITION", "decode_event", "encode_enriched", "output_key"]


def decode_event(wire: bytes | None) -> JsonObject:
    event = event_codec.decode_event(wire, addition=ADDITION)
    semantic = event.get("semantic")
    if semantic is not None and not isinstance(semantic, dict):
        raise InvalidInput("invalid_envelope")
    return event


def encode_enriched(event: JsonObject, result: JsonObject) -> bytes:
    return event_codec.encode_enriched(event, ADDITION, result)


def _message(value: object) -> str | None:
    return value if isinstance(value, str) and value and not value.isspace() else None


def message(event: JsonObject) -> str | None:
    return (_message(object_or_empty(event.get("parsed")).get("message"))
            or _message(object_or_empty(event.get("raw")).get("content")))


def application_timestamp(event: JsonObject) -> object:
    return object_or_empty(event.get("parsed")).get("event_timestamp")


def evidence(event: JsonObject) -> dict[str, str]:
    result = upstream_evidence(event, limit=1024, attributes={"error_code": "error_code"})
    if (level := evidence_text(object_or_empty(event.get("parsed")).get("level"), 1024)) is not None:
        result["parsed.level"] = level
    return result


GROUP_KEY_VERSION = "1.0"


def group(
    dimensions: tuple[Dimension, ...], values: dict[str, str], *, message_issue: str | None,
) -> tuple[str | None, list[dict[str, str]], str | None]:
    entries: list[object] = [GROUP_KEY_VERSION]
    reported: list[dict[str, str]] = []
    present = needs_value = unavailable = False
    for dimension in dimensions:
        name = dimension.name
        if name == "message" and message_issue is not None:
            status = "unavailable"
            unavailable = True
        elif (value := values.get(name)) is not None:
            entries.append([name, "value", value])
            status = "value"
            present = True
        elif dimension.missing == "require":
            status = "required_missing"
            needs_value = True
        elif dimension.missing == "omit":
            status = "omitted"
        else:
            entries.append([name, "missing"])
            status = "missing_marker"
        reported.append({"name": name, "status": status})
    if unavailable:
        return None, reported, message_issue
    if needs_value or not present:
        return None, reported, "missing_dimensions"
    key = json.dumps(entries, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return f"rep-{hashlib.sha256(key).hexdigest()}", reported, None
