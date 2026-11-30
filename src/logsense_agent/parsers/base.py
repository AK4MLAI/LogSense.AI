from dataclasses import dataclass, field
from enum import StrEnum
from typing import Protocol, TypedDict

from ..records import RawRecord


class Boundary(StrEnum):
    HEADER = "header"
    CONTINUATION = "continuation"
    UNRELATED = "unrelated"


class ParseStatus(StrEnum):
    SUCCESSFUL = "successful"
    PARTIAL = "partial"
    UNSUCCESSFUL = "unsuccessful"
    NOT_ATTEMPTED = "not_attempted"


class ParsedFields(TypedDict, total=False):
    event_timestamp: str
    level: str
    service: str
    component: str
    host: str
    environment: str
    namespace: str
    container: str
    pod: str
    process_id: int
    thread: str
    logger: str
    message: str
    exception_class: str
    exception_message: str
    stack_trace: str


@dataclass(frozen=True)
class ParseResult:
    status: ParseStatus
    fields: ParsedFields = field(default_factory=ParsedFields)
    parser: str | None = None
    version: str | None = None


class BoundaryClassifier(Protocol):
    def __call__(self, line: bytes) -> Boundary: ...


class Parser(Protocol):
    @property
    def name(self) -> str: ...

    @property
    def version(self) -> str: ...

    def parse(self, record: RawRecord) -> ParseResult: ...
