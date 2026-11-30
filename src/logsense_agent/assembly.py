from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime

from .parsers.base import Boundary, BoundaryClassifier
from .records import MAX_VALUE_BYTES, ByteRange, Disposition, Fragment, Issue, RawRecord, Source

_IDLE_SECONDS = 1.0
type AssemblyItem = RawRecord | Issue


@dataclass
class _Candidate:
    collected_at: datetime
    position: ByteRange | None
    content: bytearray = field(default_factory=bytearray)
    oversized: bool = False

    def append(self, data: bytes, position: ByteRange | None) -> None:
        self._extend_position(position)
        if not self.oversized:
            remaining = MAX_VALUE_BYTES - len(self.content)
            self.content.extend(data[:remaining])
            self.oversized = len(data) > remaining

    def join(self, other: "_Candidate") -> None:
        self._extend_position(other.position)
        if self.oversized or other.oversized or len(self.content) + len(other.content) > MAX_VALUE_BYTES:
            self.oversized = True
            self.content.clear()
        else:
            self.content.extend(other.content)

    def _extend_position(self, position: ByteRange | None) -> None:
        if self.position is not None and position is not None:
            self.position = ByteRange(self.position.start, position.end)
        else:
            self.position = None


class Assembler:
    def __init__(self, source: Source, classify: BoundaryClassifier | None = None) -> None:
        self._source = source
        self._classify = classify
        self._line: _Candidate | None = None
        self._entry: _Candidate | None = None
        self._last_collected: float | None = None

    def feed(self, fragment: Fragment, now: float) -> Iterator[AssemblyItem]:
        self._last_collected = now
        index = 0
        content = fragment.content
        while index < len(content):
            newline = content.find(b"\n", index)
            end = newline + 1 if newline != -1 else len(content)
            position = None
            if fragment.position is not None:
                offset = fragment.position.start
                position = ByteRange(offset + index, offset + end)
            if self._line is None:
                self._line = _Candidate(fragment.collected_at, position)
            self._line.append(content[index:end], position)
            index = end
            if newline != -1:
                yield from self._complete_line()

    def idle(self, now: float) -> Iterator[AssemblyItem]:
        if self._last_collected is not None and now - self._last_collected >= _IDLE_SECONDS:
            yield from self.finish()

    def finish(self) -> Iterator[AssemblyItem]:
        yield from self._complete_line()
        entry, self._entry = self._entry, None
        self._last_collected = None
        if entry is not None:
            yield self._emit(entry)

    def _complete_line(self) -> Iterator[AssemblyItem]:
        line, self._line = self._line, None
        if line is None:
            return
        if self._classify is None:
            yield self._emit(line)
            return
        boundary = self._classify(bytes(line.content))
        if boundary == Boundary.CONTINUATION and self._entry is not None:
            self._entry.join(line)
            return
        entry, self._entry = self._entry, None
        if boundary == Boundary.HEADER:
            self._entry = line
        if entry is not None:
            yield self._emit(entry)
        if boundary != Boundary.HEADER:
            yield self._emit(line)

    def _emit(self, candidate: _Candidate) -> AssemblyItem:
        if candidate.oversized:
            return Issue(self._source, "serialization", "record_too_large", Disposition.ABANDONED, candidate.position)
        try:
            content = candidate.content.decode("utf-8")
        except UnicodeDecodeError:
            return Issue(self._source, "source", "invalid_utf8", Disposition.ABANDONED, candidate.position)
        return RawRecord(self._source, content, candidate.collected_at, candidate.position)
