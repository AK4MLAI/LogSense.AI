import re
from datetime import datetime

from ..records import RawRecord, utc_text
from .base import Boundary, ParsedFields, ParseResult, ParseStatus

_CLOCK = r"[0-9]{2}:[0-9]{2}:[0-9]{2}(?:[.,][0-9]{1,6})?"
_LEVEL = r"TRACE|DEBUG|INFO|WARN|ERROR|FATAL"
_BRACKET = r"\[[^\]\r\n]*+\]"
_LOGGER = r"[^ \t\r\n:]++"
_SPRING = re.compile(
    rf"(?P<timestamp>[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}[T ]{_CLOCK}(?:Z|[+-][0-9]{{2}}:?[0-9]{{2}})?)"
    rf"[ \t]++(?P<level>{_LEVEL})[ \t]++(?P<pid>[0-9]{{1,20}})[ \t]++---[ \t]++"
    rf"(?P<brackets>(?:{_BRACKET}[ \t]++){{1,3}})(?P<logger>{_LOGGER})[ \t]*+:",
)
_TIME_ONLY = re.compile(
    rf"{_CLOCK}[ \t]++\[(?P<thread>[^\]\r\n]*+)\][ \t]++(?P<level>{_LEVEL})[ \t]++"
    rf"(?P<logger>{_LOGGER})[ \t]++-(?=[ \t\r\n]|$)",
)
_BRACKETS = re.compile(_BRACKET)
_CLASS = r"(?:[A-Za-z_$][\w$]*+\.)*[A-Za-z_$][\w$]*"
_DECLARATION = re.compile(
    r"[ \t]*+(?P<class>(?:[A-Za-z_$][\w$]*+\.)*(?:"
    r"[A-Za-z_$][\w$]*?(?:Exception|Error|Throwable)|Exception|Error|Throwable))(?=[: \t\r\n]|$)",
    re.ASCII,
)
_NESTED = re.compile(rf"[ \t]*+(?:Caused by:|Suppressed:)[ \t]++(?P<class>{_CLASS})(?=[: \t\r\n]|$)", re.ASCII)
_FRAME = re.compile(r"[ \t]*+at[ \t]++[^ \t\r\n(]++\(")
_ELIDED = re.compile(r"[ \t]*+\.\.\.[ \t]++[0-9]++[ \t]++(?:more|common frames omitted)(?=[ \t\r\n]|$)")


class JavaProfile:
    name = "java"
    version = "1"

    def classify(self, line: bytes) -> Boundary:
        text = line.decode("latin-1")
        if _SPRING.match(text) or _TIME_ONLY.match(text):
            return Boundary.HEADER
        if _DECLARATION.match(text) or _NESTED.match(text) or _FRAME.match(text) or _ELIDED.match(text):
            return Boundary.CONTINUATION
        return Boundary.UNRELATED

    def parse(self, record: RawRecord) -> ParseResult:
        first, _, tail = record.content.partition("\n")
        spring = _SPRING.match(first)
        header = spring or _TIME_ONLY.match(first)
        if header is None:
            return ParseResult(ParseStatus.UNSUCCESSFUL, parser=self.name, version=self.version)
        fields = ParsedFields(level=header["level"], logger=header["logger"],
                              message=first[header.end():].rstrip("\r").lstrip(" \t"))
        status = ParseStatus.PARTIAL
        if spring is not None:
            fields["process_id"] = int(spring["pid"])
            fields["thread"] = _BRACKETS.findall(spring["brackets"])[-1][1:-1].strip()
            try:
                timestamp = datetime.fromisoformat(spring["timestamp"])
                if timestamp.utcoffset() is not None:
                    fields["event_timestamp"] = utc_text(timestamp)
                    status = ParseStatus.SUCCESSFUL
            except (ValueError, OverflowError):
                status = ParseStatus.PARTIAL
        else:
            fields["thread"] = header["thread"].strip()
        if tail:
            fields["stack_trace"] = tail
        candidates = (fields["message"], *tail.split("\n"))
        for line in candidates:
            declaration = _DECLARATION.match(line) or _NESTED.match(line)
            if declaration is not None:
                fields["exception_class"] = declaration["class"]
                message = line[declaration.end():].rstrip("\r").lstrip(" \t")
                if message.startswith(":") and (detail := message[1:].lstrip(" \t")):
                    fields["exception_message"] = detail
                break
        return ParseResult(status, fields, self.name, self.version)
