"""Persist old diagnostics independently of the current command's exit status."""

import sqlite3
from contextlib import closing

import pytest

from ch_backup.backup.metadata import PartMetadata
from ch_backup.backup.restore_context import PartState, RestoreContext


def _row(path, part):
    """Read what a separate process would see after a commit."""
    with closing(sqlite3.connect(path)) as db:
        return db.execute(
            "SELECT state,attempt,error FROM parts WHERE db=? AND tbl=? AND name=?",
            part.logical_identity,
        ).fetchone()


@pytest.fixture(name="renamed_part_state")
def fixture_renamed_part_state(tmp_path):
    path = tmp_path / "restore.json"
    config = {"restore_context_path": str(path)}
    part = PartMetadata(
        "db",
        "table",
        "all_1_1_0_7",
        "c",
        1,
        [],
        True,
        link="owner",
        link_part_name="all_1_1_0",
    )
    return path, config, part


def test_other_table_preserves_errors_until_successful_retry(tmp_path):
    """Keep earlier diagnostics until the owning part resumes."""
    journal = RestoreContext({"restore_context_path": tmp_path / "restore.db"})
    failed = PartMetadata("db", "failed", "all_1_1_0", "checksum", 1, [], True)
    other = PartMetadata("db", "other", "all_1_1_0", "checksum", 1, [], True)
    with journal.open():
        invalid = journal.advance(failed, None, PartState.INVALID, "original failure")
        assert journal.has_failed_parts()
    with journal.open():
        journal.advance(other, None, PartState.RESTORED)
        assert _row(journal.path, failed) == (*invalid, "original failure")
        assert not journal.has_failed_parts()
        journal.add_failed_chown("db", "other", "/detached")
        done = journal.advance(failed, invalid, PartState.RESTORED)
        assert _row(journal.path, failed) == (*done, None)
        assert journal.has_failed_parts()
    with closing(sqlite3.connect(journal.path)) as db:
        assert db.execute("SELECT * FROM path_errors").fetchall() == [
            ("db", "other", "/detached")
        ]


def test_legacy_state_without_diagnostics(tmp_path):
    """Keep the original file and reserve tables whose owner is unknown."""
    path = tmp_path / "legacy.json"
    original = b'{"databases":{"db":{"tbl":{"all_1_1_0":"downloaded"}}}}'
    path.write_bytes(original)
    journal = RestoreContext({"restore_context_path": path})
    with journal.open():
        assert journal.targets["db", "tbl"] == ("", "[null]")
        assert not journal.progress("db", "tbl")
        assert not journal.has_failed_parts()
    assert (tmp_path / "legacy.json.legacy.json").read_bytes() == original


@pytest.mark.parametrize(
    "field,value,restored",
    [
        ("database", "other", False),
        ("table", "other", False),
        ("name", "all_1_1_0", False),
        ("name", "all_1_1_0_8", False),
        ("link", "another_owner", True),
        ("link_part_name", "another_part", True),
    ],
)
def test_restore_progress_follows_requested_address(
    renamed_part_state, field, value, restored
):
    """
    Save completion for all_1_1_0_7, then reload after changing one address field.
    A different database, table, or requested name cannot inherit completion.
    Changing only the owner or stored name preserves completion, because the
    requested part was already restored.
    """
    _, config, part = renamed_part_state
    context = RestoreContext(config)
    with context.open():
        done = context.advance(part, None, PartState.RESTORED)
    if field in ("link", "link_part_name"):
        setattr(part.raw_metadata, field, value)
    else:
        setattr(part, field, value)
    with context.open():
        saved = context.progress(part.database, part.table)
        assert (saved.get((part.name, part.checksum)) == done) is restored
        assert ("unknown", part.checksum) not in saved


def test_renamed_part_retains_attach_error_across_restart(renamed_part_state):
    """Retry a linked part under its requested name and clear its diagnostic on success."""
    path, config, part = renamed_part_state
    journal = RestoreContext(config)
    with journal.open():
        ready = journal.advance(part, None, PartState.DOWNLOADED)
        pending = journal.advance(part, ready, PartState.ATTACHING)
        journal.transition(part, pending, pending, "lost response")
    with journal.open():
        assert _row(path, part) == (*pending, "lost response")
        done = journal.advance(part, pending, PartState.RESTORED)
    assert _row(path, part) == (*done, None)
