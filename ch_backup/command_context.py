"""Current CLI command context, including propagation to worker processes."""

import os
from contextlib import contextmanager
from contextvars import ContextVar
from fcntl import LOCK_EX, LOCK_SH, LOCK_UN, flock
from pathlib import Path
from typing import Any, Callable, Generator
from uuid import uuid4

_current_command: ContextVar[str | None] = ContextVar("current_command", default=None)


WorkerLease = tuple[str, bytes]
restore_lease: ContextVar[WorkerLease | None] = ContextVar(
    "restore_lease", default=None
)
restore_fds: ContextVar[tuple[int, ...]] = ContextVar("restore_fds", default=())


@contextmanager
def restore_workers(journal: Path) -> Generator[None, None, None]:
    """Wait for orphaned writers and reject queued work from a previous process."""
    filename = str(journal) + ".workers"
    generation = uuid4().bytes
    fd = os.open(filename, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "r+b", buffering=0) as gate:
        stat = os.fstat(fd)
        if stat.st_nlink != 1 or stat.st_uid != os.geteuid():
            raise PermissionError(f"Unexpected owner or links on {filename}")
        flock(gate, LOCK_EX)
        gate.truncate(0)
        gate.write(generation)
        flock(gate, LOCK_UN)
        token = restore_lease.set((filename, generation))
        try:
            yield
        finally:
            restore_lease.reset(token)
            flock(gate, LOCK_EX)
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
        with open(filename, "rb") as gate:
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
