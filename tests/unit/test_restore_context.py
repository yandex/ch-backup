"""Persist old diagnostics independently of the current command's exit status."""

import json

import pytest

from ch_backup.backup.metadata import PartMetadata
from ch_backup.backup.restore_context import PartState, RestoreContext
from ch_backup.exceptions import ClickhouseBackupError


@pytest.fixture(name="renamed_part_state")
def fixture_renamed_part_state(tmp_path):
    path = tmp_path / "restore.json"
    config = {
        "restore_context_path": str(path),
        "restore_context_sync_threshold_ops": 1,
    }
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
    path = tmp_path / "restore.json"
    config = {
        "restore_context_path": str(path),
        "restore_context_sync_threshold_ops": 1,
    }
    failed = PartMetadata("db", "failed", "all_1_1_0", "", 1, [], True)
    other = PartMetadata("db", "other", "all_1_1_0", "", 1, [], True)
    context = RestoreContext(config)
    context.set_cloud_restore_mode(False)
    context.add_failed_part(failed, OSError("original failure"))
    context.change_part_state(PartState.INVALID, failed)
    previous_errors = json.loads(path.read_text())["failed"]

    context = RestoreContext(config)
    context.change_part_state(PartState.RESTORED, other)
    state = json.loads(path.read_text())
    assert state["failed"] == previous_errors
    assert state["databases"]["db"]["failed"][failed.name] == "invalid"
    assert not context.has_failed_parts()

    context = RestoreContext(config)
    context.add_failed_chown(other.database, other.table, "/detached")
    context.change_part_state(PartState.DOWNLOADED, failed)
    context.change_part_state(PartState.INVALID, failed)
    assert (
        json.loads(path.read_text())["databases"]["db"]["failed"][failed.name]
        == "invalid"
    )
    assert (
        json.loads(path.read_text())["failed"]["db"]["failed"]
        == previous_errors["db"]["failed"]
    )
    context.change_part_state(PartState.RESTORED, failed)
    assert json.loads(path.read_text())["failed"] == {
        "db": {"other": {"failed_paths": ["/detached"], "failed_parts": {}}}
    }
    assert context.has_failed_parts()


def test_state_without_diagnostics(tmp_path):
    path = tmp_path / "legacy.json"
    path.write_text(
        json.dumps(
            {
                "databases": {"db": {"tbl": {"all_1_1_0": "downloaded"}}},
                "use_inplace_cloud_restore": False,
            }
        )
    )
    context = RestoreContext(
        {"restore_context_path": str(path), "restore_context_sync_threshold_ops": 1}
    )
    context.set_cloud_restore_mode(False)
    part = PartMetadata("db", "tbl", "all_1_1_0", "", 1, [], True)
    assert context.part_downloaded(part)
    assert context.owns_cloud_part(part)
    context.change_part_state(PartState.RESTORED, part)
    assert json.loads(path.read_text())["failed"] == {}
    assert not context.has_failed_parts()


@pytest.mark.parametrize("inplace", [False, True])
def test_restore_mode_cannot_change_between_attempts(renamed_part_state, inplace):
    path, config, part = renamed_part_state
    context = RestoreContext(config)
    context.set_cloud_restore_mode(inplace)
    context.change_part_state(PartState.INVALID, part)
    saved = path.read_bytes()

    loaded = RestoreContext(config)
    loaded.set_cloud_restore_mode(inplace)
    with pytest.raises(
        ClickhouseBackupError, match="Cannot change use_inplace_cloud_restore"
    ):
        loaded.set_cloud_restore_mode(not inplace)
    assert path.read_bytes() == saved
    assert json.loads(saved)["use_inplace_cloud_restore"] is inplace


@pytest.mark.parametrize(
    "mode",
    [{}, {"use_inplace_cloud_restore": None}, {"use_inplace_cloud_restore": "false"}],
)
def test_restore_adopts_missing_mode_and_retries_unfinished_parts(
    renamed_part_state, mode
):
    path, config, part = renamed_part_state
    partial = PartMetadata(part.database, part.table, "all_2_2_0", "", 1, [], True)
    complete = PartMetadata(part.database, part.table, "all_3_3_0", "", 1, [], True)
    path.write_text(
        json.dumps(
            {
                "databases": {
                    part.database: {
                        part.table: {
                            part.name: "restored",
                            partial.name: "copying",
                            complete.name: "downloaded",
                        }
                    }
                },
                **mode,
            }
        ),
        encoding="utf-8",
    )
    context = RestoreContext(config)
    context.set_cloud_restore_mode(False)
    assert context.part_restored(part)
    assert RestoreContext(config).part_restored(part)
    assert not context.part_downloaded(complete)
    assert not context.part_downloaded(partial)
    loaded = RestoreContext(config)
    assert not loaded.owns_cloud_part(partial)
    assert not loaded.owns_cloud_part(complete)
    loaded.change_part_state(PartState.INVALID, complete)
    assert not loaded.owns_cloud_part(complete)
    assert json.loads(path.read_text())["use_inplace_cloud_restore"] is False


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
    context.change_part_state(PartState.RESTORED, part)
    if field in ("link", "link_part_name"):
        setattr(part.raw_metadata, field, value)
    else:
        setattr(part, field, value)
    assert RestoreContext(config).part_restored(part) is restored
    assert not context.part_downloaded(
        PartMetadata("db", "table", "unknown", "c", 1, [], True)
    )


def test_renamed_failure_and_unread_state_survive_dump(renamed_part_state):
    """
    Persist DOWNLOADED and an attach failure under all_1_1_0_7, not its stored
    name all_1_1_0. A fresh context's dump must load that journal before writing,
    or it would erase progress without reading it. A successful retry then
    persists RESTORED and removes the saved failure.
    """
    path, config, part = renamed_part_state
    config["restore_context_sync_threshold_ops"] = 2
    context = RestoreContext(config)
    context.change_part_state(PartState.DOWNLOADED, part)
    assert not path.exists()
    context.add_failed_part(part, ValueError("attach failed"))
    saved = json.loads(path.read_text())
    assert saved["databases"] == {"db": {"table": {"all_1_1_0_7": "downloaded"}}}
    assert saved["failed"]["db"]["table"]["failed_parts"] == {
        "all_1_1_0_7": "ValueError('attach failed')"
    }
    RestoreContext(config).dump_state()
    assert json.loads(path.read_text()) == saved
    loaded = RestoreContext(config)
    assert loaded.part_downloaded(part)
    loaded.change_part_state(PartState.RESTORED, part)
    loaded.dump_state()
    assert RestoreContext(config).part_restored(part)
    assert json.loads(path.read_text())["failed"] == {}
