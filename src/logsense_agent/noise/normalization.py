from collections.abc import Iterator
from dataclasses import dataclass
from typing import Protocol

import re2

from ..config import ConfigError

MAX_MESSAGE_BYTES = 16_384
_MAX_REPLACEMENTS = 256


class _Match(Protocol):
    def span(self) -> tuple[int, int]: ...


class _Pattern(Protocol):
    def finditer(self, text: bytes, /) -> Iterator[_Match]: ...


@dataclass(frozen=True)
class NormalizationRule:
    id: str
    pattern: _Pattern
    replacement: bytes


class NormalizationLimit(Exception):
    """The message was not normalized within the configured safety limits."""


class NormalizationFailure(Exception):
    """The pattern engine could not finish a valid rule."""


def compile_rule(rule_id: str, pattern: str, replacement: str, label: str) -> NormalizationRule:
    options = re2.Options()
    options.max_mem = 1 << 20
    options.log_errors = False
    try:
        compiled = re2.compile(pattern.encode("utf-8"), options=options)
    except re2.error:
        raise ConfigError(f"{label}.pattern: invalid or unsupported pattern") from None
    if compiled.search(b"") is not None:
        raise ConfigError(f"{label}.pattern: cannot match empty input")
    return NormalizationRule(rule_id, compiled, replacement.encode("utf-8"))


def normalize(message: str | None, rules: tuple[NormalizationRule, ...]) -> tuple[str | None, list[str]]:
    if message is None:
        return None, []
    try:
        return _normalize(message, rules)
    except re2.error:
        raise NormalizationFailure from None


def _normalize(message: str, rules: tuple[NormalizationRule, ...]) -> tuple[str | None, list[str]]:
    if len(message) > MAX_MESSAGE_BYTES:
        raise NormalizationLimit
    wire = message.encode("utf-8")
    if len(wire) > MAX_MESSAGE_BYTES:
        raise NormalizationLimit
    applied: list[str] = []
    replacements = 0
    for rule in rules:
        parts: list[bytes] = []
        size = position = 0
        for match in rule.pattern.finditer(wire):
            start, end = match.span()
            replacements += 1
            if start == end or replacements > _MAX_REPLACEMENTS:
                raise NormalizationLimit
            # RE2 byte patterns can match inside a UTF-8 code point.
            if any(index < len(wire) and wire[index] & 0xC0 == 0x80 for index in (start, end)):
                raise NormalizationFailure
            size += start - position + len(rule.replacement)
            if size > MAX_MESSAGE_BYTES:
                raise NormalizationLimit
            parts.extend((wire[position:start], rule.replacement))
            position = end
        if parts:
            if size + len(wire) - position > MAX_MESSAGE_BYTES:
                raise NormalizationLimit
            wire = b"".join((*parts, wire[position:]))
            applied.append(rule.id)
    result = wire.decode("utf-8")
    return (result if result.strip() else None), applied
