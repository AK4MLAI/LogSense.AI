import re
from base64 import b64encode
from datetime import datetime
from decimal import InvalidOperation
from typing import TypeGuard
from uuid import UUID

import simplejson

type JsonObject = dict[str, object]
_UTC = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?Z")


class InvalidInput(ValueError):
    """A fixed reason code safe to report without the value."""


def _unique(pairs: list[tuple[str, object]]) -> JsonObject:
    result: JsonObject = {}
    for key, value in pairs:
        if key in result:
            raise InvalidInput("invalid_json")
        result[key] = value
    return result


def parse_utc_timestamp(value: object) -> datetime | None:
    if not isinstance(value, str) or not _UTC.fullmatch(value):
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None


def _event_id(value: object) -> TypeGuard[str]:
    if not isinstance(value, str):
        return False
    try:
        return str(UUID(value)) == value.lower()
    except ValueError:
        return False


def decode_event(wire: bytes | None, *, addition: str | None, base_only: bool = False) -> JsonObject:
    if wire is None:
        raise InvalidInput("missing_value")
    try:
        root: object = simplejson.loads(wire.decode("utf-8"), use_decimal=True, allow_nan=False,
                                        object_pairs_hook=_unique)
    except UnicodeError:
        raise InvalidInput("invalid_encoding") from None
    except InvalidInput:
        raise
    except (ValueError, RecursionError, InvalidOperation):
        raise InvalidInput("invalid_json") from None
    if not isinstance(root, dict):
        raise InvalidInput("invalid_envelope")
    version = root.get("schema_version")
    if not isinstance(version, str):
        raise InvalidInput("invalid_envelope")
    if version != "1.0":
        raise InvalidInput("unsupported_schema")
    if addition is not None and addition in root:
        raise InvalidInput(f"{addition}_collision")
    source, raw, parsed = root.get("source"), root.get("raw"), root.get("parsed")
    if not (_event_id(root.get("event_id")) and parse_utc_timestamp(root.get("collected_at")) is not None
            and parse_utc_timestamp(root.get("ingested_at")) is not None and isinstance(source, dict)
            and all(isinstance(source.get(key), str) and source[key]
                    for key in ("source_id", "source_type", "source_location"))
            and isinstance(raw, dict) and isinstance(raw.get("content"), str) and raw["content"]
            and isinstance(root.get("attributes"), dict) and (parsed is None or isinstance(parsed, dict))):
        raise InvalidInput("invalid_envelope")
    identity = root.get("identity")
    if not base_only and identity is not None and not isinstance(identity, dict):
        raise InvalidInput("invalid_envelope")
    if "position" in source:
        position = source["position"]
        if not isinstance(position, dict):
            raise InvalidInput("invalid_envelope")
        start, end = position.get("start"), position.get("end")
        if not (isinstance(start, int) and not isinstance(start, bool) and isinstance(end, int)
                and not isinstance(end, bool) and 0 <= start < end):
            raise InvalidInput("invalid_envelope")
    # Escaped lone surrogates can pass the decoder but are not UTF-8 scalar values.
    stack: list[object] = [root]
    try:
        while stack:
            value = stack.pop()
            if isinstance(value, str):
                value.encode("utf-8")
            elif isinstance(value, dict):
                stack.extend(value)
                stack.extend(value.values())
            elif isinstance(value, list):
                stack.extend(value)
    except UnicodeError:
        raise InvalidInput("invalid_encoding") from None
    return root


def _encode(value: JsonObject) -> bytes:
    return simplejson.dumps(value, use_decimal=True, ensure_ascii=False, allow_nan=False,
                            separators=(",", ":")).encode("utf-8")


def encode_enriched(event: JsonObject, addition: str, result: JsonObject) -> bytes:
    if addition in event:
        raise InvalidInput(f"{addition}_collision")
    return _encode({**event, addition: result})


def output_key(event: JsonObject, key: bytes | None) -> bytes:
    if key is not None:
        return key
    event_id = event.get("event_id")
    if not _event_id(event_id):
        raise InvalidInput("invalid_envelope")
    return event_id.encode("utf-8")


def encode_quarantine(value: bytes | None, reason: str, topic: str, partition: int, offset: int) -> bytes:
    return _encode({"error_version": "1.0", "reason": reason, "input_topic": topic,
                    "partition": partition, "offset": offset,
                    "value_base64": None if value is None else b64encode(value).decode("ascii")})
