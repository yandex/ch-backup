"""Current CLI command context, including propagation to worker processes."""

import os
import stat
from contextlib import contextmanager
from contextvars import ContextVar
from fcntl import LOCK_EX, LOCK_NB, LOCK_SH, LOCK_UN, flock
from pathlib import Path
from typing import Any, BinaryIO, Callable, Generator
from uuid import uuid4

from ch_backup import logging

_current_command: ContextVar[str | None] = ContextVar("current_command", default=None)


WorkerLease = tuple[str, bytes]
restore_lease: ContextVar[WorkerLease | None] = ContextVar(
    "restore_lease", default=None
)
restore_fds: ContextVar[tuple[int, ...]] = ContextVar("restore_fds", default=())


def restore_file(path: Path, flags: int) -> BinaryIO:
    """Open a regular, privately owned restore file without following symlinks."""
    fd = os.open(path, flags | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    info = os.fstat(fd)
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_uid != os.geteuid()
        or info.st_nlink != 1
        or info.st_mode & 0o022
    ):
        os.close(fd)
        raise PermissionError(f"Unexpected owner, permissions or links on {path}")
    if flags & os.O_RDWR:
        return os.fdopen(fd, "r+b", buffering=0)
    return os.fdopen(fd, "rb", buffering=0)


def wait_exclusive(stream: BinaryIO, path: Path) -> None:
    """Identify the lock that is waiting for another restore or orphaned workers."""
    try:
        flock(stream, LOCK_EX | LOCK_NB)
    except BlockingIOError:
        logging.info("Waiting for restore lock {}", path)
        flock(stream, LOCK_EX)


@contextmanager
def restore_workers(journal: Path) -> Generator[None, None, None]:
    """Wait for orphaned writers and reject queued work from a previous process."""
    filename = Path(str(journal) + ".workers")
    generation = uuid4().bytes
    with restore_file(filename, os.O_RDWR | os.O_CREAT) as gate:
        wait_exclusive(gate, filename)
        gate.truncate(0)
        gate.write(generation)
        flock(gate, LOCK_UN)
        token = restore_lease.set((str(filename), generation))
        try:
            yield
        finally:
            restore_lease.reset(token)
            wait_exclusive(gate, filename)
            gate.truncate(0)


def get_current_command() -> str | None:
    """Return the name of the command currently being executed."""
    return _current_command.get()


@contextmanager
def command_context(command: str | None) -> Generator[None, None, None]:
    """Make a command name available to all operations in the scope."""
    token = _current_command.set(command)
    try:
        yield
    finally:
        _current_command.reset(token)


def run_with_command_context(
    command: str | None, func: Callable[[], Any], lease: WorkerLease | None = None
) -> Any:
    """Run a worker only while its submitting restore owns this generation."""
    with command_context(command):
        if lease is None:
            return func()
        filename, expected = lease
        with restore_file(Path(filename), os.O_RDONLY) as gate:
            flock(gate, LOCK_SH)
            if gate.read() != expected:
                raise RuntimeError("Restore worker belongs to a finished attempt")
            token = restore_fds.set((gate.fileno(),))
            lease_token = restore_lease.set(lease)
            try:
                return func()
            finally:
                restore_lease.reset(lease_token)
                restore_fds.reset(token)
