from __future__ import annotations

import errno
import os
import sys
from pathlib import Path
from typing import TextIO

from sqlalchemy.engine import make_url

from oracle.config import Settings

if sys.platform == "win32":
    import msvcrt
else:
    import fcntl


class OperationBusyError(RuntimeError):
    pass


class FileExecutionLease:
    """Prevents independent local processes from running forecasts concurrently."""

    def __init__(self, path: Path | None) -> None:
        self._path = path
        self._handle: TextIO | None = None

    def acquire(self) -> None:
        if self._path is None or self._handle is not None:
            return
        self._path.parent.mkdir(parents=True, exist_ok=True)
        handle = self._path.open("a+", encoding="utf-8")
        handle.seek(0, os.SEEK_END)
        if handle.tell() == 0:
            handle.write("\0")
            handle.flush()
        handle.seek(0)
        try:
            _acquire_lock(handle)
        except OSError as exc:
            handle.close()
            if exc.errno in {errno.EACCES, errno.EAGAIN, errno.EDEADLK}:
                raise OperationBusyError(
                    "Another Oracle process owns forecasting work for this database."
                ) from exc
            raise
        handle.seek(0)
        handle.truncate()
        handle.write(f"{os.getpid()}\n")
        handle.flush()
        self._handle = handle

    def release(self) -> None:
        if self._handle is None:
            return
        _release_lock(self._handle)
        self._handle.close()
        self._handle = None


def execution_lease_path(settings: Settings) -> Path | None:
    url = make_url(settings.database.url)
    database = url.database
    if not url.drivername.startswith("sqlite") or database in {None, "", ":memory:"}:
        return None
    assert database is not None
    database_path = Path(database)
    return database_path.with_name(f"{database_path.name}.execution.lock")


def _acquire_lock(handle: TextIO) -> None:
    if sys.platform == "win32":
        handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        return
    fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)


def _release_lock(handle: TextIO) -> None:
    if sys.platform == "win32":
        handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        return
    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
