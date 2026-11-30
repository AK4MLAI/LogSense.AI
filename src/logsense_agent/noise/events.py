import hashlib
import json

from .. import event_codec
from ..event_codec import InvalidInput, JsonObject, output_key
from .config import IDENTITY_DIMENSIONS, SEMANTIC_FIELDS, Dimension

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


def _object(value: object) -> JsonObject:
    return value if isinstance(value, dict) else {}


def _text(value: object, limit: int = 1024) -> str | None:
    if isinstance(value, str) and len(value) <= limit and value.strip() and len(value.encode("utf-8")) <= limit:
        return value
    return None


def _message(value: object) -> str | None:
    return value if isinstance(value, str) and value and not value.isspace() else None


def message(event: JsonObject) -> str | None:
    return _message(_object(event.get("parsed")).get("message")) or _message(_object(event.get("raw")).get("content"))


def application_timestamp(event: JsonObject) -> object:
    return _object(event.get("parsed")).get("event_timestamp")


def evidence(event: JsonObject) -> dict[str, str]:
    result: dict[str, str] = {}
    identity = _object(event.get("identity"))
    if identity.get("identity_version") == "1.0":
        dimensions = _object(identity.get("dimensions"))
        for name in IDENTITY_DIMENSIONS:
            selected = _object(dimensions.get(name))
            if selected.get("status") == "resolved" and (value := _text(selected.get("value"))) is not None:
                result[name] = value
    semantic = _object(event.get("semantic"))
    if semantic.get("semantic_version") == "1.0":
        conflicts = semantic.get("conflicts")
        disputed = {_object(item).get("field") for item in conflicts
                    if isinstance(_object(item).get("field"), str)} if isinstance(conflicts, list) else set()
        issues = semantic.get("extraction_issues")
        invalid_error = isinstance(issues, list) and any(
            _object(item).get("attribute") == "error_code" and _object(item).get("reason") in ("invalid", "conflict")
            for item in issues
        )
        for field in SEMANTIC_FIELDS:
            if field in disputed or (field == "error_code" and invalid_error):
                continue
            source = _object(semantic.get("attributes")) if field == "error_code" else semantic
            value = _text(source.get(field))
            if field == "outcome" and value not in ("success", "failure", "not_applicable"):
                continue
            if value is not None and value != "unknown":
                result[f"semantic.{field}"] = value
    if (level := _text(_object(event.get("parsed")).get("level"))) is not None:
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
