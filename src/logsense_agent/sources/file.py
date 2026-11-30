import os
import stat
from datetime import UTC, datetime

from ..config import SourceConfig
from ..records import ByteRange, Fragment, Source
from .base import SourceError, SourceRead

_READ_BYTES = 64 * 1024


class FileSource:
    def __init__(self, config: SourceConfig) -> None:
        self.source = Source(config.source_id, "file", str(config.path))
        self.poll_interval = config.poll_interval_ms / 1000
        self._config = config
        self._offset: int | None = None
        self._identity: tuple[int, int] | None = None
        self._missing_at_start = False
        self._restart_required = False
        self._ready = False
        self._closed = False

    def read(self) -> SourceRead:
        if self._closed:
            raise SourceError("source_closed")
        if self._restart_required:
            raise SourceError("file_changed_restart_required")
        path = self._config.path
        try:
            if not stat.S_ISREG(path.stat().st_mode):
                raise SourceError("not_regular_file")
            with path.open("rb") as stream:
                status = os.fstat(stream.fileno())
                if not stat.S_ISREG(status.st_mode):
                    raise SourceError("not_regular_file")
                identity = (status.st_dev, status.st_ino)
                if self._offset is None:
                    self._offset = (status.st_size
                                    if self._config.read_from == "end" and not self._missing_at_start else 0)
                    self._identity = identity if status.st_ino else None
                if (self._identity is not None and status.st_ino and identity != self._identity
                        or status.st_size < self._offset):
                    self._restart_required = True
                    raise SourceError("file_changed_restart_required")
                start = self._offset
                stream.seek(start)
                content = stream.read(_READ_BYTES)
        except FileNotFoundError:
            if self._offset is None:
                self._missing_at_start = True
            self._ready = False
            raise SourceError("file_missing") from None
        except PermissionError:
            self._ready = False
            raise SourceError("file_unreadable") from None
        except OSError:
            self._ready = False
            raise SourceError("file_read_error") from None
        except SourceError:
            self._ready = False
            raise

        became_ready = not self._ready
        self._ready = True
        if not content:
            return SourceRead(None, became_ready)
        self._offset = start + len(content)
        return SourceRead(Fragment(self.source, content, datetime.now(UTC), ByteRange(start, self._offset)),
                          became_ready)

    def close(self) -> None:
        self._closed = True
