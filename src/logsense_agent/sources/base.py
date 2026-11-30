from dataclasses import dataclass
from typing import Protocol

from ..records import Fragment, Source


@dataclass(frozen=True)
class SourceRead:
    fragment: Fragment | None
    ready: bool = False


class SourceError(Exception):
    def __init__(self, category: str) -> None:
        super().__init__(category)
        self.category = category


class SourceAdapter(Protocol):
    @property
    def source(self) -> Source: ...

    @property
    def poll_interval(self) -> float: ...

    def read(self) -> SourceRead: ...

    def close(self) -> None: ...
