"""
Unit tests for layout module.
"""

import json
import tracemalloc
from datetime import datetime

import pytest

from ch_backup.backup.metadata import (
    AccessControlMetadata,
    BackupMetadata,
    BackupState,
    BackupStorageFormat,
    CloudStorageMetadata,
    CopyScope,
    CopyScopeStatus,
    DetachedPartMetadata,
    PartMetadata,
    normalize_backup_link,
)
from ch_backup.backup.metadata.table_metadata import (
    DataSkippedReason,
    PartInfo,
    TableMetadata,
    split_part_name,
)


class TestBackupMetadata:
    """
    Tests for ClickhouseBackupStructure.
    """

    @pytest.mark.parametrize(
        "meta",
        [
            {
                "state": "created",
                "start_time": "2018-10-18 00:03:00 +0300",
                "end_time": "2018-10-18 00:04:00 +0300",
            },
            {
                "state": "creating",
                "start_time": "2018-10-18 00:03:00 +0300",
                "end_time": None,
            },
        ],
    )
    def test_load_json(self, meta):
        """
        load_json() test.
        """

        meta = {
            "name": "20181017T210300",
            "time_format": "%Y-%m-%d %H:%M:%S %z",
            "bytes": 0,
            "real_bytes": 0,
            "hostname": "clickhouse01.test_net_711",
            "version": "1.0.100",
            "ch_version": "19.1.16",
            "labels": None,
            **meta,
        }
        metadata = {
            "meta": meta,
            "databases": [],
        }

        backup = BackupMetadata.load_json(json.dumps(metadata))
        assert backup.name == meta["name"]
        assert backup.state == BackupState(meta["state"])
        time_format = meta["time_format"]
        assert backup.time_format == time_format
        assert backup.start_time == datetime.strptime(meta["start_time"], time_format)
        end_time_str = meta["end_time"]
        end_time = (
            datetime.strptime(end_time_str, time_format) if end_time_str else None
        )
        assert backup.end_time == end_time
        assert backup.size == meta["bytes"]
        assert backup.real_size == meta["real_bytes"]
        assert backup.hostname == meta["hostname"]
        assert backup.version == meta["version"]
        assert backup.ch_version == meta["ch_version"]
        assert backup.labels == meta["labels"]

    def test_dump_is_compact(self):
        backup = BackupMetadata(
            name="20181017T210300",
            path="ch_backup/20181017T210300",
            version="1.0.100",
            ch_version="19.1.16",
            time_format="%Y-%m-%dT%H:%M:%S%Z",
            hostname="clickhouse01.test_net_711",
        )

        dump = backup.dump()
        assert backup.dump_json().find(" ") == -1
        # Deprecated `path` field is still emitted for backward compatibility
        # with older ch-backup versions that read it.
        assert dump["meta"]["path"] == "ch_backup/20181017T210300"

    @pytest.mark.parametrize(
        "access_control",
        [
            {
                "access_control": ["id_1"],  # Old version
                "access_control_meta": {
                    "0": {
                        "name": "acl1",
                        "char": "U",
                    },
                },
            },
            {
                "access_controls": {  # New version
                    "acl_ids": ["id_1"],
                    "acl_meta": {
                        "0": {
                            "name": "acl1",
                            "char": "U",
                        },
                    },
                    "backup_format": "plain",
                },
            },
        ],
    )
    def test_access_control_loading(self, access_control: dict) -> None:
        metadata = {
            "meta": {
                "name": "20181017T210300",
                "time_format": "%Y-%m-%d %H:%M:%S %z",
                "bytes": 0,
                "real_bytes": 0,
                "hostname": "clickhouse01.test_net_711",
                "version": "1.0.100",
                "ch_version": "19.1.16",
                "labels": None,
                "state": "created",
                "start_time": "2018-10-18 00:03:00 +0300",
                "end_time": "2018-10-18 00:04:00 +0300",
            },
            "databases": [],
        }
        metadata.update(access_control)

        backup = BackupMetadata.load(metadata)
        acl = backup.access_control

        assert acl.acl_ids == ["id_1"]
        assert acl.acl_meta == {
            "0": {
                "name": "acl1",
                "char": "U",
            },
        }
        assert acl.backup_format == BackupStorageFormat.PLAIN

    def test_load_json_accepts_legacy_path_field(self):
        """
        BackupMetadata.load_json() must succeed when the JSON contains the
        deprecated ``meta.path`` field (present in old backups) and must
        still populate all other fields correctly.

        Regression test: ensure we do not break reading old backup metadata.
        """
        metadata = {
            "meta": {
                "name": "20181017T210300",
                # DEPRECATED legacy field — preserved on load and re-emitted
                # on dump for backward compatibility with older ch-backup
                # versions.
                "path": "ch_backup/20181017T210300",
                "time_format": "%Y-%m-%d %H:%M:%S %z",
                "bytes": 0,
                "real_bytes": 0,
                "hostname": "clickhouse01.test_net_711",
                "version": "1.0.100",
                "ch_version": "19.1.16",
                "labels": None,
                "state": "created",
                "start_time": "2018-10-18 00:03:00 +0300",
                "end_time": "2018-10-18 00:04:00 +0300",
            },
            "databases": [],
        }

        backup = BackupMetadata.load_json(json.dumps(metadata))

        assert backup.name == "20181017T210300"
        assert backup.state == BackupState.CREATED
        assert backup.hostname == "clickhouse01.test_net_711"
        assert backup.version == "1.0.100"
        assert backup.ch_version == "19.1.16"
        # Legacy ``path`` is preserved through the load/dump round-trip
        # (deprecated, but still required for older ch-backup versions).
        assert backup.path == "ch_backup/20181017T210300"
        assert (
            json.loads(backup.dump_json())["meta"]["path"]
            == "ch_backup/20181017T210300"
        )


class TestAccessControlMetadata:
    @pytest.mark.parametrize(
        ("objects", "expected_list", "expected_meta"),
        [
            ([], [], {}),
            (
                [
                    {
                        "id": "1",
                        "name": "acl1",
                        "char": "U",
                    }
                ],
                ["1"],
                {
                    "0": {
                        "name": "acl1",
                        "char": "U",
                    },
                },
            ),
            (
                [
                    {
                        "id": "2",
                        "name": "acl2",
                        "char": "P",
                    },
                    {
                        "id": "1",
                        "name": "acl1",
                        "char": "U",
                    },
                ],
                ["2", "1"],
                {
                    "0": {
                        "name": "acl2",
                        "char": "P",
                    },
                    "1": {
                        "name": "acl1",
                        "char": "U",
                    },
                },
            ),
        ],
    )
    def test_from_ch_objects(self, objects, expected_list, expected_meta):
        # pylint: disable=protected-access
        acl = AccessControlMetadata.from_ch_objects(objects)
        assert len(acl.acl_ids) == len(objects)
        assert len(acl.acl_meta) == len(objects)
        assert acl.acl_ids == expected_list
        assert acl.acl_meta == expected_meta
        assert acl.backup_format == BackupStorageFormat.TAR

    @pytest.mark.parametrize(
        "data",
        [
            {},
            {
                "backup_format": "tar",
            },
            {
                "acl_ids": ["id_1"],
                "acl_meta": {
                    "0": {
                        "name": "acl_1",
                        "char": "U",
                    },
                },
                "backup_format": "tar",
            },
        ],
    )
    def test_load(self, data: dict) -> None:
        acl = AccessControlMetadata.load(data)

        assert acl.acl_ids == data.get("acl_ids", [])
        assert acl.acl_meta == data.get("acl_meta", {})
        assert acl.backup_format == BackupStorageFormat(
            data.get("backup_format", "tar")
        )

    def test_dump(self) -> None:
        acl = AccessControlMetadata(
            acl_ids=["id_1"],
            acl_meta={
                "0": {
                    "name": "acl_1",
                    "char": "U",
                }
            },
            backup_format=BackupStorageFormat.TAR,
        )

        assert acl.dump() == {
            "acl_ids": ["id_1"],
            "acl_meta": {
                "0": {
                    "name": "acl_1",
                    "char": "U",
                },
            },
            "backup_format": "tar",
        }


class TestPartMetadata:
    """
    Tests for PartMetadata.
    """

    _BASE_RAW = {
        "checksum": "abc123",
        "bytes": 1024,
        "files": ["data.bin"],
        "tarball": False,
        "disk_name": "default",
        "encrypted": True,
        "database": "test_db",
        "table": "test_table",
        "name": "20181017T210300",
    }

    @pytest.mark.parametrize(
        ("raw_link", "expected_backup_name"),
        [
            # New format: plain backup name — returned as-is.
            ("20181017T210300", "20181017T210300"),
            # Old format: full path with path_root prefix.
            ("ch_backup/20181017T210300", "20181017T210300"),
            # Old format: absolute path.
            ("/srv/backups/20181017T210300", "20181017T210300"),
            # Nested path with trailing slash — must reduce to last component.
            ("/srv/backups/daily/20181017T210300/", "20181017T210300"),
            # No link (non-deduplicated part).
            (None, None),
            # Empty string treated as no link.
            ("", None),
        ],
    )
    def test_load_link_normalization(self, raw_link, expected_backup_name):
        """
        PartMetadata.load() must normalise the ``link`` field to a plain
        backup name regardless of whether it was stored as a full path
        (old format) or already as a name (new format).

        Also asserts that non-link fields are preserved unchanged.
        """
        raw = {**self._BASE_RAW, "link": raw_link}
        part = PartMetadata.load("db1", "table1", "part1", raw)

        assert part.link == expected_backup_name
        assert part.link_part_name is None

        # non-link fields must be preserved
        assert part.database == "db1"
        assert part.table == "table1"
        assert part.name == "part1"
        assert part.files == raw["files"]

    def test_link_with_part_name(self):
        """
        When link_part_name is present in raw metadata, it must be
        accessible via the link_part_name property.
        """
        raw = {
            **self._BASE_RAW,
            "link": "20240101T000000",
            "link_part_name": "all_1_1_0",
        }
        part = PartMetadata.load("db1", "table1", "part1", raw)

        assert part.link == "20240101T000000"
        assert part.link_part_name == "all_1_1_0"


class TestDetachedPartMetadata:
    """Tests for detached parts kept separately from attachable parts."""

    @staticmethod
    def _part(
        disk: str, reason: str, name: str, object_storage: bool = False
    ) -> DetachedPartMetadata:
        return DetachedPartMetadata(
            database="db1",
            table="table1",
            name=name,
            reason=reason,
            checksum="checksum",
            size=1024,
            files=["checksums.txt", "data.bin"],
            tarball=True,
            disk_name=disk,
            encrypted=True,
            object_storage=object_storage,
        )

    def test_round_trip_preserves_disk_reason_and_original_name(self) -> None:
        table = TableMetadata("db1", "table1", "MergeTree", None)
        table.add_detached_part(
            self._part("disk1", "broken-on-start", "broken-on-start_all_1_1_0", True)
        )
        table.add_detached_part(self._part("disk2", "", "all_1_1_0"))

        loaded = TableMetadata.load(
            "db1", "table1", json.loads(json.dumps(table.raw_metadata))
        )

        parts = loaded.get_detached_parts()
        assert [(part.disk_name, part.reason, part.name) for part in parts] == [
            ("disk1", "broken-on-start", "broken-on-start_all_1_1_0"),
            ("disk2", "", "all_1_1_0"),
        ]
        assert parts[0].object_storage is True
        assert parts[1].object_storage is False
        assert not loaded.get_parts()

    def test_same_directory_name_is_allowed_on_different_disks(self) -> None:
        table = TableMetadata("db1", "table1", "MergeTree", None)
        table.add_detached_part(self._part("disk1", "", "all_1_1_0"))
        table.add_detached_part(self._part("disk2", "", "all_1_1_0"))

        assert len(table.get_detached_parts()) == 2


class TestNormalizeBackupLink:
    """
    Tests for the normalize_backup_link() module-level helper.
    """

    @pytest.mark.parametrize(
        ("raw_link", "expected"),
        [
            # New format: plain backup name — returned as-is.
            ("20181017T210300", "20181017T210300"),
            # Old format: relative path with path_root prefix.
            ("ch_backup/20181017T210300", "20181017T210300"),
            # Old format: absolute path.
            ("/srv/backups/20181017T210300", "20181017T210300"),
            # Nested path with trailing slash — must reduce to last component.
            ("/srv/backups/daily/20181017T210300/", "20181017T210300"),
            # None → None.
            (None, None),
            # Empty string → None.
            ("", None),
        ],
    )
    def test_normalize_backup_link(self, raw_link, expected):
        """
        normalize_backup_link() must return a plain backup name for both
        old full-path and new name-only formats, and None for falsy input.
        """
        assert normalize_backup_link(raw_link) == expected


class TestSplitPartName:
    """
    Tests for split_part_name().
    """

    @pytest.mark.parametrize(
        ("part_name", "expected"),
        [
            # Legacy names encode two dates and use monthly partition IDs.
            (
                "20230101_20230122_19234_19448_5",
                PartInfo("202301", 19234, 19448, 5, 0),
            ),
            (
                "20230101_20230122_19234_19448_5_20538",
                PartInfo("202301", 19234, 19448, 5, 20538),
            ),
            # A date-like partition and block number can belong to modern parts.
            (
                "20230101_20230122_20230123_0",
                PartInfo("20230101", 20230122, 20230123, 0, 0),
            ),
            (
                "20230101_20230122_20230123_0_20538",
                PartInfo("20230101", 20230122, 20230123, 0, 20538),
            ),
            # When both layouts have valid block ranges, prefer modern fields.
            (
                "20230101_20230122_20230123_20230124_5",
                PartInfo("20230101", 20230122, 20230123, 20230124, 5),
            ),
            # Standard format without mutation: partition_min_max_level
            (
                "all_1_1_0",
                PartInfo(
                    partition_id="all",
                    min_block_num=1,
                    max_block_num=1,
                    level=0,
                    mutation=0,
                ),
            ),
            # Numeric partition_id
            (
                "20200101_1_5_2",
                PartInfo(
                    partition_id="20200101",
                    min_block_num=1,
                    max_block_num=5,
                    level=2,
                    mutation=0,
                ),
            ),
            # Format with mutation: partition_min_max_level_mutation
            (
                "all_1_1_0_42",
                PartInfo(
                    partition_id="all",
                    min_block_num=1,
                    max_block_num=1,
                    level=0,
                    mutation=42,
                ),
            ),
            # Numeric partition_id with mutation
            (
                "20200101_3_7_1_100",
                PartInfo(
                    partition_id="20200101",
                    min_block_num=3,
                    max_block_num=7,
                    level=1,
                    mutation=100,
                ),
            ),
            # Legacy MergeTree names contain min/max dates before block numbers.
            # Dates identify a monthly partition, not block numbers.
            (
                "20261015_20261015_0_0_0",
                PartInfo(
                    partition_id="202610",
                    min_block_num=0,
                    max_block_num=0,
                    level=0,
                    mutation=0,
                ),
            ),
            # Large block numbers
            (
                "all_1000000_9999999_999",
                PartInfo(
                    partition_id="all",
                    min_block_num=1000000,
                    max_block_num=9999999,
                    level=999,
                    mutation=0,
                ),
            ),
            # partition_id is the first chunk only; remaining chunks are parsed as numbers
            (
                "tuple_1_2_3",
                PartInfo(
                    partition_id="tuple",
                    min_block_num=1,
                    max_block_num=2,
                    level=3,
                    mutation=0,
                ),
            ),
        ],
    )
    def test_valid_part_names(self, part_name: str, expected: PartInfo) -> None:
        """
        split_part_name() must correctly parse valid part names.
        """
        assert split_part_name(part_name) == expected

    @pytest.mark.parametrize(
        "part_name",
        [
            # Too few segments
            "all",
            "all_1",
            "all_1_2",
            # Empty string
            "",
        ],
    )
    def test_too_few_segments_raises(self, part_name: str) -> None:
        """
        split_part_name() must raise ValueError when fewer than four segments are present.
        """
        with pytest.raises(ValueError, match="Invalid part name format"):
            split_part_name(part_name)

    @pytest.mark.parametrize(
        "part_name",
        [
            # Non-numeric values in numeric fields
            "all_x_1_0",
            "all_1_y_0",
            "all_1_1_z",
            "all_1_1_0_abc",
            # Python's int() accepts underscores, but ClickHouse part names do not.
            "all_1_1_0_5_6",
            # Numeric part fields are non-negative.
            "all_-1_1_0",
            "all_1_-1_0",
            "all_1_1_-1",
            "all_1_1_0_-1",
        ],
    )
    def test_non_numeric_segments_raises(self, part_name: str) -> None:
        """
        split_part_name() must raise ValueError when numeric fields contain
        non-numeric values.
        """
        with pytest.raises(ValueError, match="Invalid part name format"):
            split_part_name(part_name)

    def test_returns_part_info_namedtuple(self) -> None:
        """
        split_part_name() must return a PartInfo instance.
        """
        result = split_part_name("all_1_1_0")
        assert isinstance(result, PartInfo)

    @pytest.mark.parametrize(
        "dates",
        ["２０２３０１０１_20230122", "20230101_２０２３０１２２"],
    )
    @pytest.mark.parametrize("mutation", ["", "_20538"])
    def test_non_ascii_dates_raise(self, dates: str, mutation: str) -> None:
        """Legacy dates must use ASCII digits, with or without a mutation."""
        with pytest.raises(ValueError, match="Invalid part name format"):
            split_part_name(f"{dates}_19234_19448_5{mutation}")

    @pytest.mark.parametrize(
        "part_name",
        [
            "all_2_1_0",
            "all_2_1_0_7",
            "20230101_20230122_19448_19234_5",
            "20230101_20230122_19448_19234_5_20538",
        ],
    )
    def test_inverted_block_range_raises(self, part_name: str) -> None:
        """Both formats require the minimum block not to exceed the maximum."""
        with pytest.raises(ValueError, match="Invalid part name format"):
            split_part_name(part_name)

    def test_excess_separators_do_not_allocate_per_field(self) -> None:
        """Reject long malformed names without a list entry per separator."""
        part = "all_1_1_0_" + "_" * 100_000
        tracemalloc.start()
        try:
            with pytest.raises(ValueError, match="Invalid part name format"):
                split_part_name(part)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        # Allow copies of the suffix and error message plus allocation overhead.
        # An unbounded split needs over eight times the input size for its list.
        assert peak < 4 * len(part)

    def test_mutation_zero_when_absent(self) -> None:
        """
        When mutation is not specified, the mutation field must default to 0.
        """
        result = split_part_name("all_1_1_0")
        assert result.mutation == 0

    def test_mutation_present(self) -> None:
        """
        When mutation is specified, the mutation field must contain its value.
        """
        result = split_part_name("all_1_1_0_7")
        assert result.mutation == 7


class TestCloudStorageMetadata:
    """
    Tests for CloudStorageMetadata.
    """

    def test_load_of_backup_without_cloud_storage_section(self) -> None:
        """
        Backups created before the field was introduced must remain readable
        and must not claim that cloud storage data is copied.
        """
        metadata = CloudStorageMetadata.load({})

        assert metadata.data_copied is False

    def test_load_of_backup_without_data_copied_field(self) -> None:
        """
        Backups created by an older version have a cloud_storage section
        without the data_copied field.
        """
        metadata = CloudStorageMetadata.load(
            {"encryption": True, "compression": True, "disks": ["s3"]}
        )

        assert metadata.data_copied is False
        assert metadata.disks == ["s3"]

    def test_data_copied_survives_backup_metadata_round_trip(self) -> None:
        """
        The field must survive a round trip through the whole backup metadata,
        which is what actually lands in backup_struct.json.
        """
        backup = BackupMetadata(
            name="20181017T210300",
            path="ch_backup/20181017T210300",
            version="1.0.100",
            ch_version="19.1.16",
            time_format="%Y-%m-%d %H:%M:%S %z",
            hostname="clickhouse01.test_net_711",
        )
        backup.cloud_storage.data_copied = True

        restored = BackupMetadata.load(json.loads(backup.dump_json()))

        assert restored.cloud_storage.data_copied is True


class TestTableMetadataDataSkippedReason:
    """
    Tests for the reason a table ended up in a backup without its data.
    """

    @staticmethod
    def _make(data_skipped_reason: str | None) -> TableMetadata:
        """Helper: build table metadata with the given skip reason."""
        return TableMetadata("db1", "table1", "MergeTree", None, data_skipped_reason)

    def test_absent_reason_keeps_metadata_unchanged(self) -> None:
        """
        Tables backed up with their data carry no such key, so metadata of
        existing backups stays byte for byte the same.
        """
        table = self._make(None)

        assert "data_skipped_reason" not in table.raw_metadata
        assert table.data_skipped_reason is None

    def test_reason_survives_a_dump_and_load(self) -> None:
        """
        The reason reaches restore, which reads it back from the backup, and it
        is stored as a plain string rather than an enum member.
        """
        table = self._make(DataSkippedReason.UNIQUE_KEY)

        loaded = TableMetadata.load(
            "db1", "table1", json.loads(json.dumps(table.raw_metadata))
        )

        assert loaded.data_skipped_reason == DataSkippedReason.UNIQUE_KEY
        assert loaded.raw_metadata["data_skipped_reason"] == "unique_key"

    def test_legacy_metadata_loads_without_the_key(self) -> None:
        """
        Backups made before the key existed are still readable.
        """
        loaded = TableMetadata.load(
            "db1", "table1", {"engine": "MergeTree", "uuid": None, "parts": {}}
        )

        assert loaded.data_skipped_reason is None


class TestCopiedBackupMetadata:
    """
    Tests for metadata of backups copied from another storage.
    """

    @staticmethod
    def _metadata(**extra: dict) -> dict:
        return {
            "meta": {
                "name": "20181017T210300",
                "path": "ch_backup/20181017T210300",
                "time_format": "%Y-%m-%d %H:%M:%S %z",
                "bytes": 300,
                "real_bytes": 200,
                "hostname": "clickhouse01.test_net_711",
                "version": "1.0.100",
                "ch_version": "25.3.1.1",
                "labels": None,
                "state": "created",
                "start_time": "2018-10-18 00:03:00 +0300",
                "end_time": "2018-10-18 00:04:00 +0300",
                **extra.get("meta", {}),
            },
            "databases": {
                "db1": {
                    "engine": "Atomic",
                    "tables": {
                        "t1": {
                            "engine": "MergeTree",
                            "uuid": None,
                            "parts": {
                                "all_1_1_0": {
                                    "checksum": "c1",
                                    "bytes": 100,
                                    "files": ["data.bin"],
                                    "tarball": True,
                                    "link": "ch_backup/20181016T210300",
                                    "link_part_name": "all_1_1_0_1",
                                },
                                "all_2_2_0": {
                                    "checksum": "c2",
                                    "bytes": 200,
                                    "files": ["data.bin"],
                                    "tarball": True,
                                    "link": None,
                                },
                            },
                        }
                    },
                }
            },
            "cloud_storage": extra.get("cloud_storage", {"disks": []}),
        }

    @pytest.mark.parametrize(
        "fields,fingerprint",
        [({}, None), ({"cloud_storage_fingerprint": "v1:original"}, "v1:original")],
    )
    def test_cloud_fingerprint_survives_part_copy_and_explicit_update(
        self, fields: dict[str, str], fingerprint: str | None
    ) -> None:
        """Rebuilding a table must preserve reuse identity, including its absence in old backups.

        Fingerprint updates must reach serialized metadata, not only a decoded
        part object that later reads would discard.
        """
        metadata = self._metadata()
        metadata["databases"]["db1"]["tables"]["t1"]["parts"]["all_2_2_0"].update(
            fields
        )
        source = BackupMetadata.load(metadata)
        copied_table = TableMetadata("db1", "t1", "MergeTree", None)
        for part in source.get_parts():
            copied_table.add_part(part)
        copied_part = copied_table.raw_metadata["parts"]["all_2_2_0"]
        assert copied_part.get("cloud_storage_fingerprint") == fingerprint
        assert ("cloud_storage_fingerprint" in copied_part) == (fingerprint is not None)

        metadata["databases"]["db1"]["tables"]["t1"] = copied_table.raw_metadata
        copied = BackupMetadata.load_json(json.dumps(metadata))
        part = copied.find_part("db1", "t1", "all_2_2_0")
        assert part is not None
        assert part.cloud_storage_fingerprint == fingerprint

        copied.set_cloud_storage_fingerprint(part, "v1:updated")
        reloaded = BackupMetadata.load_json(copied.dump_json())
        updated = reloaded.find_part(*part.logical_identity)
        assert updated is not None
        assert updated.cloud_storage_fingerprint == "v1:updated"
        assert part.cloud_storage_fingerprint == fingerprint

    def test_regular_backup_has_no_copy_fields(self) -> None:
        backup = BackupMetadata.load(self._metadata())

        assert backup.copied_from is None
        assert backup.cloud_storage.source is None
        dump = backup.dump()
        assert "copied_from" not in dump["meta"]
        assert "source" not in dump["cloud_storage"]

    @pytest.mark.parametrize("light", [False, True])
    def test_copy_progress_round_trip(self, light: bool) -> None:
        """Preserve the copy JSON format while ignoring unknown scopes and statuses."""
        progress = {
            "scopes": {"files": "completed", "cloud_storage": "pending"},
            "updated_at": "2018-10-17 21:03:00 +0000",
        }
        backup = BackupMetadata.load(self._metadata(meta={"copy": progress}))
        assert backup.copy_scopes == {
            CopyScope.FILES: CopyScopeStatus.COMPLETED,
            CopyScope.CLOUD_STORAGE: CopyScopeStatus.PENDING,
        }
        assert backup.copy_updated_at is not None
        assert backup.dump(light=light)["meta"]["copy"] == progress
        progress["scopes"] = {
            "files": "completed",
            "cloud_storage": "future",
            "other": "completed",
        }
        backup = BackupMetadata.load(self._metadata(meta={"copy": progress}))
        assert backup.copy_scopes == {CopyScope.FILES: CopyScopeStatus.COMPLETED}

    def test_copy_fields_round_trip(self) -> None:
        copied_from = {
            "endpoint_url": "https://s3.test",
            "bucket": "backups",
            "path_root": "ch_backup",
        }
        source = {
            "endpoint_url": "https://s3.test",
            "bucket": "disk-data",
            "path": "copies/20181017T210300",
        }
        backup = BackupMetadata.load(
            self._metadata(
                meta={"copied_from": copied_from},
                cloud_storage={"disks": ["s3"], "source": source},
            )
        )

        assert backup.copied_from == copied_from
        assert backup.cloud_storage.source == source
        for light in (False, True):
            reloaded = BackupMetadata.load_json(backup.dump_json(light=light))
            assert reloaded.copied_from == copied_from
            assert reloaded.cloud_storage.source == source

    def test_copy_views_isolate_part_records_and_share_files(self) -> None:
        source = BackupMetadata.load(self._metadata())
        pending = source.fork_for_copy()
        linked = source.find_part("db1", "t1", "all_1_1_0")
        owned = source.find_part("db1", "t1", "all_2_2_0")
        assert linked and owned
        pending.unlink_part(linked)
        final = pending.fork_for_copy()
        final.link_part(owned, "owner", owned.name, checksum="owner-checksum")
        final.set_cloud_storage_fingerprint(owned, "fingerprint")
        final.cloud_storage.source = {
            "endpoint_url": None,
            "bucket": "bucket",
            "path": "dest",
        }

        source_parts, pending_parts, final_parts = [
            view.get_table("db1", "t1").raw_metadata["parts"]
            for view in (source, pending, final)
        ]
        assert normalize_backup_link(source_parts[linked.name]["link"]) == linked.link
        assert pending_parts[linked.name]["link"] is None
        assert final_parts[linked.name] is not pending_parts[linked.name]
        assert pending_parts[owned.name] is not source_parts[owned.name]
        assert pending_parts[owned.name]["link"] is None
        assert pending_parts[owned.name]["checksum"] == owned.checksum
        assert "cloud_storage_fingerprint" not in pending_parts[owned.name]
        assert final_parts[owned.name]["link"] == "owner"
        assert final_parts[owned.name]["checksum"] == "owner-checksum"
        assert final_parts[owned.name]["cloud_storage_fingerprint"] == "fingerprint"
        assert final_parts[owned.name]["files"] is source_parts[owned.name]["files"]
        assert pending.real_size == source.real_size + linked.size
        assert final.real_size == pending.real_size - owned.size
        assert pending.cloud_storage.source is None

    def test_unlink_part(self) -> None:
        backup = BackupMetadata.load(self._metadata())

        backup.unlink_part(backup.find_part("db1", "t1", "all_1_1_0"))  # type: ignore[arg-type]
        # Unlinking of a regular part is no-op
        backup.unlink_part(backup.find_part("db1", "t1", "all_2_2_0"))  # type: ignore[arg-type]

        part = backup.find_part("db1", "t1", "all_1_1_0")
        assert part and part.link is None and part.link_part_name is None
        assert backup.real_size == backup.size == 300
        reloaded = BackupMetadata.load_json(backup.dump_json())
        assert all(not p.link for p in reloaded.get_parts())

    def test_load_json_shares_file_names(self) -> None:
        backup = BackupMetadata.load_json(json.dumps(self._metadata()))

        parts = backup.get_parts()
        assert parts[0].files == parts[1].files == ["data.bin"]
        assert parts[0].files is not parts[1].files
        assert parts[0].files[0] is parts[1].files[0]

    def test_dump_keeps_metadata_unchanged(self) -> None:
        backup = BackupMetadata.load(self._metadata())
        backup.add_table(TableMetadata("db1", "t2", "MergeTree", None))
        part = backup.find_part("db1", "t1", "all_2_2_0")
        assert part
        backup.link_part(part, "20181015T210300", part.name)

        dumped = json.loads(backup.dump_json(database="db1", table="t1"))

        assert list(dumped["databases"]["db1"]["tables"]) == ["t1"]
        dumped_part = dumped["databases"]["db1"]["tables"]["t1"]["parts"]["all_2_2_0"]
        assert dumped_part["link"] == "ch_backup/20181015T210300"
        raw_part = backup.get_table("db1", "t1").raw_metadata["parts"]["all_2_2_0"]
        assert raw_part["link"] == "20181015T210300"
        assert [table.name for table in backup.get_tables()] == ["t1", "t2"]
