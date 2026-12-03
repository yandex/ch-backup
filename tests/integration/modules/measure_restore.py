"""Measure a real restore on the test host with python -m tests.integration.modules.measure_restore [CLI arguments]."""

import sys
from contextlib import closing, contextmanager
from pathlib import Path
from sqlite3 import connect
from time import perf_counter
from typing import cast
from unittest.mock import patch

from click import Command

from ch_backup.backup.restore_context import RestoreContext
from ch_backup.cli import cli


def main() -> None:
    """Keep a reader snapshot during restore so WAL frames cannot be recycled."""
    open_journal = RestoreContext.open
    start = perf_counter()

    @contextmanager
    def measured(journal):
        """Measure total WAL growth including frames that would normally be reused."""
        with open_journal(journal), closing(connect(journal.path)) as reader:
            reader.execute("BEGIN")
            reader.execute("SELECT count(*) FROM parts").fetchone()
            wal = Path(str(journal.path) + "-wal")
            before = wal.stat().st_size
            yield
            size = wal.stat().st_size - before
            reader.rollback()
            parts = reader.execute(
                "SELECT count(*) FROM parts WHERE state='restored'"
            ).fetchone()[0]
            print(
                f"restore_seconds={perf_counter() - start:.3f} restored_parts={parts} wal_bytes={size}"
            )

    with patch.object(RestoreContext, "open", measured):
        cast(Command, cli).main(sys.argv[1:])


if __name__ == "__main__":
    main()
