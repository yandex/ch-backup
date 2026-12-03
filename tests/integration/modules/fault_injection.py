"""Faults that must run inside the ClickHouse container."""

import argparse
import os
import shutil
import subprocess
from pathlib import Path
from typing import cast
from unittest.mock import patch

from botocore.exceptions import ClientError
from click import Command
from requests import Session
from requests.exceptions import ConnectionError as HttpConnectionError

from ch_backup.backup.layout import BackupLayout
from ch_backup.backup.metadata import BackupState
from ch_backup.backup.restore_context import PartState, RestoreContext
from ch_backup.cli import cli
from ch_backup.clickhouse.client import ClickhouseConnectTimeout
from ch_backup.clickhouse.control import ClickhouseCTL
from ch_backup.clickhouse.disks import (
    ClickHouseDisksException,
    ClickHouseTemporaryDisks,
)
from ch_backup.clickhouse.object_storage_metadata import parse_object_storage_metadata
from ch_backup.logic.part_restore import LOCAL_RESTORE_DIR
from ch_backup.storage.engine.s3.s3_engine import S3StorageEngine


def _run_patched_cli(arguments: list[str]) -> None:
    # Keep storage work in this process: spawned workers cannot import the
    # test module after CLI setup changes its working directory.
    cast(Command, cli).main(
        ["--config-parameter", "multiprocessing.workers", "0", *arguments]
    )


def corrupt_file(path: str, action: str) -> None:
    """Modify the existing inode, including any FREEZE hard links."""
    with open(path, "r+b") as stream:
        first = stream.read(1)
        assert first, f"Cannot corrupt an empty file: {path}"
        if action == "flip_byte":
            stream.seek(0)
            stream.write(bytes([first[0] ^ 8]))
        else:
            assert action == "truncate", action
            stream.seek(0, 2)
            stream.truncate(stream.tell() - 1)


def fail_backup_publication(backup_name: str, arguments: list[str]) -> None:
    """Fail only the final publication; let copy persist FAILED metadata."""
    upload = BackupLayout.upload_backup_metadata

    def fail_owner(layout, backup, *args, **kwargs):
        if backup.name == backup_name and backup.state == BackupState.CREATED:
            raise RuntimeError("injected owner publication failure")
        return upload(layout, backup, *args, **kwargs)

    with patch.object(BackupLayout, "upload_backup_metadata", fail_owner):
        _run_patched_cli(arguments)


def fail_server_side_copy(error_count: int, arguments: list[str]) -> None:
    """Inject SlowDown responses into the first object's server-side copy."""
    copy_object = S3StorageEngine._copy_object  # pylint: disable=protected-access
    first_source = None
    attempts = 0

    def fail_first(engine, source_bucket, source_path, remote_path):
        nonlocal first_source, attempts
        if first_source is None:
            first_source = source_path
        if source_path == first_source:
            attempts += 1
            if attempts <= error_count:
                raise ClientError(
                    {
                        "Error": {"Code": "SlowDown", "Message": "injected throttling"},
                        "ResponseMetadata": {"HTTPStatusCode": 503},
                    },
                    "CopyObject",
                )
        return copy_object(engine, source_bucket, source_path, remote_path)

    with patch.object(S3StorageEngine, "_copy_object", fail_first):
        _run_patched_cli(arguments)


def drop_frozen_table(database: str, table_name: str, arguments: list[str]) -> None:
    """Remove the original table after FREEZE, before its metadata is uploaded."""
    upload = BackupLayout.upload_cloud_storage_metadata

    def upload_after_drop(layout, backup, disk, table, *args, **kwargs):
        if (table.database, table.name) == (database, table_name):
            subprocess.run(
                [
                    "clickhouse-client",
                    "--query",
                    f"DROP TABLE IF EXISTS `{database}`.`{table_name}` SYNC",
                ],
                check=True,
            )
        return upload(layout, backup, disk, table, *args, **kwargs)

    with patch.object(BackupLayout, "upload_cloud_storage_metadata", upload_after_drop):
        _run_patched_cli(arguments)


def interrupt_inplace_copy(filename: str, arguments: list[str]) -> None:
    """Leave one real metadata file, then fail before the part is DOWNLOADED."""

    # pylint: disable=too-many-positional-arguments
    def interrupted_copy(manager, from_disk, from_path, to_disk, to_path, _tag):
        # pylint: disable=protected-access
        source = Path(manager._ch_ctl.get_disk(from_disk).path) / from_path / filename
        target = Path(manager._ch_ctl.get_disk(to_disk).path) / to_path
        target.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target / filename)
        metadata = parse_object_storage_metadata(source.read_bytes())
        raise ClickHouseDisksException(
            f"injected inplace copy interruption; ref_count={metadata.ref_count}"
        )

    with patch.object(ClickHouseTemporaryDisks, "_os_copy", interrupted_copy):
        _run_patched_cli(arguments)


def interrupt_before_attach(part_name: str, arguments: list[str]) -> None:
    """Stop after publication, just before recording the selected ATTACH attempt."""
    advance = RestoreContext.advance

    def stop_before_attach(journal, part, previous, state, error=None):
        """Pass download attempts through the real journal."""
        if state == PartState.ATTACHING and part.name == part_name:
            os._exit(86)
        return advance(journal, part, previous, state, error)

    with patch.object(RestoreContext, "advance", stop_before_attach):
        _run_patched_cli(arguments)


def interrupt_local_publication(part: str, arguments: list[str]) -> None:
    """Exit between removing the old detached part and publishing its replacement."""
    rmtree = shutil.rmtree

    def interrupt_after_removal(path, *args, **kwargs):
        rmtree(path, *args, **kwargs)
        if Path(path).parts[-2:] == ("detached", part):
            staged = Path(path).parent / LOCAL_RESTORE_DIR / part
            assert (staged / "checksums.txt").stat().st_size > 0
            os._exit(86)

    with patch("ch_backup.logic.part_restore.shutil.rmtree", interrupt_after_removal):
        _run_patched_cli(arguments)


def fail_part_attach(database: str, table_name: str, arguments: list[str]) -> None:
    """Let copying finish, then fail before ATTACH consumes the detached part."""
    attach = ClickhouseCTL.attach_part

    def fail_attach(controller, table, part_name, query_id):
        """Fail before sending the selected request to ClickHouse."""
        if (table.database, table.name) == (database, table_name):
            raise ClickhouseConnectTimeout("injected ATTACH failure after copying")
        return attach(controller, table, part_name, query_id)

    with patch.object(ClickhouseCTL, "attach_part", fail_attach):
        _run_patched_cli(arguments)


def attach_response_fault(mode: str, arguments: list[str]) -> None:
    """Lose a real ATTACH response or disconnect only recovery reads of query_log."""
    send = Session.send

    def send_with_fault(session, request, **kwargs):
        """Let ClickHouse finish the ATTACH before its caller can see the response."""
        body = request.body or b""
        if isinstance(body, str):
            body = body.encode()
        if mode == "offline" and b"FROM system.query_log " in body:
            raise HttpConnectionError("query_log unavailable during restore")
        if mode == "server_error" and b" ATTACH PART " in body:
            request.prepare_url(request.url, {"allow_ddl": "0"})
            response = send(session, request, **kwargs)
            assert response.status_code >= 400 and response.headers.get(
                "X-ClickHouse-Exception-Code"
            ), response.content
            return response
        response = send(session, request, **kwargs)
        if mode == "interrupt" and b" ATTACH PART " in body:
            assert (
                response.status_code == 200 and not response.content.strip()
            ), response.content
            os._exit(86)
        return response

    with patch.object(Session, "send", send_with_fault):
        _run_patched_cli(arguments)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="fault", required=True)
    corruption = subparsers.add_parser("corrupt-file")
    corruption.add_argument("path")
    corruption.add_argument("action", choices=["flip_byte", "truncate"])
    publication = subparsers.add_parser("fail-backup-publication")
    publication.add_argument("backup_name")
    publication.add_argument("arguments", nargs=argparse.REMAINDER)
    server_side_copy = subparsers.add_parser("fail-server-side-copy")
    server_side_copy.add_argument("error_count", type=int)
    server_side_copy.add_argument("arguments", nargs=argparse.REMAINDER)
    drop_table = subparsers.add_parser("drop-frozen-table")
    drop_table.add_argument("database")
    drop_table.add_argument("table")
    drop_table.add_argument("arguments", nargs=argparse.REMAINDER)
    inplace = subparsers.add_parser("interrupt-inplace-copy")
    inplace.add_argument("filename")
    inplace.add_argument("arguments", nargs=argparse.REMAINDER)
    before_attach = subparsers.add_parser("interrupt-before-attach")
    before_attach.add_argument("part")
    before_attach.add_argument("arguments", nargs=argparse.REMAINDER)
    local = subparsers.add_parser("interrupt-local-publication")
    local.add_argument("part")
    local.add_argument("arguments", nargs=argparse.REMAINDER)
    attach_part = subparsers.add_parser("fail-part-attach")
    attach_part.add_argument("database")
    attach_part.add_argument("table")
    attach_part.add_argument("arguments", nargs=argparse.REMAINDER)
    response_fault = subparsers.add_parser("attach-response")
    response_fault.add_argument(
        "mode", choices=("interrupt", "online", "offline", "server_error")
    )
    response_fault.add_argument("arguments", nargs=argparse.REMAINDER)
    options = parser.parse_args()
    if options.fault == "corrupt-file":
        corrupt_file(options.path, options.action)
    elif options.fault == "fail-backup-publication":
        fail_backup_publication(options.backup_name, options.arguments)
    elif options.fault == "fail-server-side-copy":
        fail_server_side_copy(options.error_count, options.arguments)
    elif options.fault == "drop-frozen-table":
        drop_frozen_table(options.database, options.table, options.arguments)
    elif options.fault == "interrupt-inplace-copy":
        interrupt_inplace_copy(options.filename, options.arguments)
    elif options.fault == "interrupt-before-attach":
        interrupt_before_attach(options.part, options.arguments)
    elif options.fault == "interrupt-local-publication":
        interrupt_local_publication(options.part, options.arguments)
    elif options.fault == "attach-response":
        attach_response_fault(options.mode, options.arguments)
    else:
        fail_part_attach(options.database, options.table, options.arguments)
