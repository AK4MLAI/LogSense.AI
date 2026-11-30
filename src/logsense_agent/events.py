import json
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from uuid import uuid4

from .parsers.base import ParseResult, ParseStatus
from .records import MAX_VALUE_BYTES, ByteRange, RawRecord, Source, utc_text


@dataclass(frozen=True)
class EventRef:
    event_id: str
    source: Source
    position: ByteRange | None


@dataclass(frozen=True)
class Event:
    ref: EventRef
    value: bytes


class SerializationError(Exception):
    def __init__(self, ref: EventRef, category: str) -> None:
        super().__init__(category)
        self.ref = ref
        self.category = category


def build_event(record: RawRecord, result: ParseResult) -> Event:
    ref = EventRef(str(uuid4()), record.source, record.position)
    source: dict[str, object] = {
        "source_id": ref.source.source_id,
        "source_type": ref.source.source_type,
        "source_location": ref.source.location,
    }
    if ref.position is not None:
        source["position"] = asdict(ref.position)
    parsed: dict[str, object] = {"status": result.status}
    if result.status != ParseStatus.NOT_ATTEMPTED:
        if result.status != ParseStatus.UNSUCCESSFUL:
            parsed.update(result.fields)
        if result.parser is not None:
            parsed["parser"] = result.parser
            if result.version is not None:
                parsed["parser_version"] = result.version
    try:
        value = json.dumps({
            "event_id": ref.event_id,
            "schema_version": "1.0",
            "collected_at": utc_text(record.collected_at),
            "ingested_at": utc_text(datetime.now(UTC)),
            "source": source,
            "raw": {"content": record.content},
            "parsed": parsed,
            "attributes": {},
        }, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
    except (TypeError, ValueError, OverflowError, RecursionError):
        raise SerializationError(ref, "invalid_event_value") from None
    if len(value) > MAX_VALUE_BYTES:
        raise SerializationError(ref, "event_too_large")
    return Event(ref, value)
