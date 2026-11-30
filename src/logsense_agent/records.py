from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum

MAX_VALUE_BYTES = 900 * 1024


def utc_text(value: datetime) -> str:
    if value.utcoffset() is None:
        raise ValueError("timestamp has no UTC offset")
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


@dataclass(frozen=True)
class Source:
    source_id: str
    source_type: str
    location: str


@dataclass(frozen=True)
class ByteRange:
    start: int
    end: int

    def __post_init__(self) -> None:
        if not 0 <= self.start < self.end:
            raise ValueError("invalid byte range")


@dataclass(frozen=True)
class Fragment:
    source: Source
    content: bytes
    collected_at: datetime
    position: ByteRange | None = None


@dataclass(frozen=True)
class RawRecord:
    source: Source
    content: str
    collected_at: datetime
    position: ByteRange | None = None


class Disposition(StrEnum):
    PENDING = "pending"
    CONFIRMED = "confirmed"
    ABANDONED = "abandoned"


@dataclass(frozen=True)
class Issue:
    source: Source
    stage: str
    category: str
    disposition: Disposition
    position: ByteRange | None = None
    event_id: str | None = None
