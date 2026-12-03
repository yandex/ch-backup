Feature: Backward compatibility support for old backups

  Background:
    Given default configuration
    And a working s3
    And a working zookeeper on zookeeper01
    And a working clickhouse on clickhouse01
    And a working clickhouse on clickhouse02
    And ch-backup configuration on clickhouse01
    """
    encryption:
      enabled: False
    """
    And ch-backup configuration on clickhouse02
    """
    encryption:
      enabled: False
    """


  @require_version_22.8
  Scenario: Restore an old encrypted backup with local and S3 data
    Given ch-backup configuration on clickhouse01
    """
    encryption:
      enabled: true
    cloud_storage:
      encryption: true
    """
    And ch-backup configuration on clickhouse02
    """
    encryption:
      enabled: true
    """
    And we have executed queries on clickhouse01
    """
    CREATE DATABASE legacy_db;
    CREATE TABLE legacy_db.local_data (n UInt32, value String)
    ENGINE = MergeTree ORDER BY n;
    CREATE TABLE legacy_db.s3_data AS legacy_db.local_data
    ENGINE = MergeTree ORDER BY n SETTINGS storage_policy = 's3';
    INSERT INTO legacy_db.local_data SELECT number, toString(number) FROM numbers(20);
    INSERT INTO legacy_db.s3_data SELECT * FROM legacy_db.local_data;
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: legacy
    """
    And full metadata of clickhouse01 backup "legacy" uses legacy encrypted JSON
    When we restore clickhouse backup #0 to clickhouse02
    """
    cloud_storage_source_bucket: cloud-storage-01
    cloud_storage_source_path: data
    """
    Then clickhouse02 has same schema as clickhouse01
    And we got same clickhouse data at clickhouse01 clickhouse02

  @object_storage_copy
  @require_version_24.1
  Scenario Outline: Delete a legacy cloud backup without an owner marker (copy_data=<copy_data>)
    Given ch-backup configuration on clickhouse01
    """
    backup:
        delete_unreadable: true
        deduplicate_parts: false
    """
    And we have executed queries on clickhouse01
    """
    CREATE DATABASE legacy_db;
    CREATE TABLE legacy_db.events (id UInt32)
    ENGINE = MergeTree ORDER BY id SETTINGS storage_policy = 's3';
    INSERT INTO legacy_db.events VALUES (42);
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: legacy
    copy_cloud_storage_data: <copy_data>
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: retained
    """
    When we delete objects with prefix "ch_backup/legacy/.cloud_storage_owner.json" in s3 bucket ch-backup
    And we try to execute command on clickhouse01
    """
    ch-backup delete --purge-partial --force legacy
    """
    Then command exits with code 1
    And we get response contains
    """
    Cloud prefix of legacy is not owned
    """
    And s3 bucket ch-backup contains objects with prefix "ch_backup/legacy/disks/s3/"
    And s3 bucket ch-backup <objects> with prefix "ch_backup/legacy/cloud_storage/"
    When we delete objects with prefix "ch_backup/legacy/cloud_storage_info.json" in s3 bucket ch-backup
    When we execute command on clickhouse01
    """
    ch-backup delete --purge-partial --force legacy
    """
    Then s3 bucket ch-backup contains no objects with prefix "ch_backup/legacy/"
    And s3 bucket ch-backup contains objects with prefix "ch_backup/retained/disks/s3/"
    And we got the following backups on clickhouse01
      | num | name     | state   |
      | 0   | retained | created |

    Examples:
      | copy_data | objects             |
      | false     | contains no objects |
      | true      | contains objects    |

  Scenario: Restore with old metadata layout
    When we execute queries on clickhouse01
    """
    CREATE DATABASE test_db_01 UUID '82aa76a0-45cd-42f2-b355-852cc8c9c0af' ENGINE = Atomic;
    CREATE TABLE test_db_01.table_01 UUID '10000000-0000-0000-0000-000000000001' (id UInt32, val String) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE test_db_01.table_02 UUID '10000000-0000-0000-0000-000000000002' (id UInt32, abc String, def UInt64) ENGINE = MergeTree ORDER BY id;
    """
    When we create clickhouse01 clickhouse backup
    """
    name: test_backup
    """
    Then s3 bucket ch-backup contains objects with prefix "ch_backup/test_backup/metadata/databases.tar"
    And s3 bucket ch-backup contains objects with prefix "ch_backup/test_backup/metadata/test_db_01.tar"
    When we delete object in S3
    """
        bucket: ch-backup
        path: /ch_backup/test_backup/metadata/databases.tar
    """
    And we delete object in S3
    """
        bucket: ch-backup
        path: /ch_backup/test_backup/metadata/test_db_01.tar
    """
    Then s3 bucket ch-backup contains no objects with prefix "ch_backup/test_backup/metadata/"
    When we put object in S3
    """
        bucket: ch-backup
        path: /ch_backup/test_backup/metadata/test_db_01.sql
        data: "ATTACH DATABASE _ UUID '82aa76a0-45cd-42f2-b355-852cc8c9c0af'\nENGINE = Atomic\n"
    """
    And we put object in S3
    """
        bucket: ch-backup
        path: /ch_backup/test_backup/metadata/test_db_01/table_01.sql
        data: "ATTACH TABLE _ UUID '10000000-0000-0000-0000-000000000001'\n(\n    `id` UInt32,\n    `val` String\n)\nENGINE = MergeTree\nORDER BY id\nSETTINGS index_granularity = 8192\n"
    """
    And we put object in S3
    """
        bucket: ch-backup
        path: /ch_backup/test_backup/metadata/test_db_01/table_02.sql
        data: "ATTACH TABLE _ UUID '10000000-0000-0000-0000-000000000002'\n(\n    `id` UInt32,\n    `abc` String,\n    `def` UInt64\n)\nENGINE = MergeTree\nORDER BY id\nSETTINGS index_granularity = 8192\n"
    """
    When we restore clickhouse backup #0 to clickhouse02
    Then clickhouse02 has same schema as clickhouse01

  # Regression: part.link used to store a full storage path (e.g. "ch_backup/<name>").
  # After the path→name refactor, normalize_backup_link() must transparently convert
  # the old format so that:
  #   1. restore of a legacy links-backup works (PartMetadata.load + download_data_part);
  #   2. a new incremental backup on top of a legacy chain still deduplicates correctly
  #      (dedup table read path in _populate_dedup_info);
  #   3. validate_part_after_upload passes for the new incremental backup.
  Scenario: Legacy full-path links are normalised for restore, dedup and validation
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db_legacy;
    CREATE TABLE test_db_legacy.tbl (id UInt32, val String)
    ENGINE = MergeTree ORDER BY id;
    INSERT INTO test_db_legacy.tbl SELECT number, toString(number) FROM system.numbers LIMIT 20;
    """
    And ch-backup configuration on clickhouse01
    """
    backup:
        deduplicate_parts: True
        validate_part_after_upload: True
    """
    # Backup #1 — shared backup (new format, no links).
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 1          | 0          |
    # Backup #0 — links backup (new format, link = plain backup name).
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 0          | 1          |
      | 1   | created | 1          | 0          |
    # Simulate old ch-backup: rewrite link values in backup #0 to full paths.
    When part links of clickhouse01 backup #0 were rewritten to legacy path format
    # (1) Restore of the legacy links-backup must succeed.
    When we restore clickhouse backup #0 to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02
    # (2+3) Create another incremental backup on top of the legacy-format chain.
    # Dedup must normalise the legacy link and produce link_count > 0;
    # validate_part_after_upload must also pass.
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 0          | 1          |
      | 1   | created | 0          | 1          |
      | 2   | created | 1          | 0          |
    When we execute query on clickhouse02
    """
    DROP DATABASE test_db_legacy SYNC
    """
    Given ch-backup configuration on clickhouse02
    """
    backup:
        restore_context_path: /var/lib/clickhouse/ch-backup/newer.db
    """
    When we restore clickhouse backup #0 to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02

  # Regression: purge/delete must correctly identify which parts are referenced
  # by a links-backup even when those links are stored in the legacy full-path
  # format.  If normalize_backup_link() is not applied, the dedup-reference
  # collector will fail to match the link against the set of backup names and
  # will incorrectly delete the shared data parts.
  Scenario: Purge mixed-format chain does not delete referenced parts
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db_purge;
    CREATE TABLE test_db_purge.tbl (id UInt32, val String)
    ENGINE = MergeTree ORDER BY id;
    INSERT INTO test_db_purge.tbl SELECT number, toString(number) FROM system.numbers LIMIT 20;
    """
    And ch-backup configuration on clickhouse01
    """
    backup:
        deduplicate_parts: True
        retain_count: 1
        retain_time:
            days: 0
            seconds: 0
    """
    # Backup #1 — shared backup (new format).
    When we create clickhouse01 clickhouse backup
    # Backup #0 — links backup (new format).
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 0          | 1          |
      | 1   | created | 1          | 0          |
    # Simulate legacy format: rewrite links in backup #0 to full paths.
    When part links of clickhouse01 backup #0 were rewritten to legacy path format
    # Purge should keep backup #0 (newest) and attempt to delete backup #1.
    # Because backup #0 still references backup #1's data parts (via legacy links),
    # backup #1 must become partially_deleted (data preserved) rather than fully removed.
    # This proves that normalize_backup_link() correctly resolves the legacy link so
    # that collect_dedup_references_for_batch_backup_deletion() protects the shared parts.
    When we purge clickhouse01 clickhouse backups
    Then we got the following backups on clickhouse01
      | num | state             | data_count | link_count |
      | 0   | created           | 0          | 1          |
      | 1   | partially_deleted | 1          | 0          |
    # Restore must succeed — the referenced data parts must still be present in S3.
    When we restore clickhouse backup #0 to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02

  # A completed owner can still serve a legacy child after source storage is removed.
  @require_version_24.1
  Scenario: Recopy preserves a legacy cloud owner until its last child is removed
    Given ch-backup configuration on clickhouse01
    """
    backup:
        deduplicate_parts: true
    cloud_storage:
        copy_data: true
    """
    And ch-backup configuration on clickhouse02
    """
    storage:
        credentials:
            bucket: ch-backup-copy
    backup:
        retain_count: 0
        retain_time:
            days: 0
    """
    And we have executed queries on clickhouse01
    """
    CREATE DATABASE legacy_cloud;
    CREATE TABLE legacy_cloud.data (n UInt32) ENGINE = MergeTree ORDER BY n
    SETTINGS storage_policy = 's3';
    INSERT INTO legacy_cloud.data SELECT number FROM numbers(20);
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: legacy_owner
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: legacy_child
    """
    And native cloud backups "legacy_owner,legacy_child" from clickhouse01 are legacy copies on clickhouse02
    When we restore clickhouse backup "legacy_child" to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02
    When we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy legacy_owner --no-resume \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"'
    """
    Then legacy cloud archives and payload on clickhouse02 are unchanged
    When we delete all objects in s3 bucket cloud-storage-01
    And we delete all objects in s3 bucket ch-backup
    And we execute query on clickhouse02
    """
    DROP DATABASE legacy_cloud SYNC
    """
    And we drop restore context at clickhouse02
    And we restore clickhouse backup "legacy_owner" to clickhouse02
    And we execute query on clickhouse02
    """
    SELECT count(), sum(n) FROM legacy_cloud.data
    """
    Then we get response
    """
    20	190
    """
    When we execute command on clickhouse02
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf delete legacy_owner --delete-cloud-storage-data
    """
    Then legacy cloud archives and payload on clickhouse02 are unchanged
    When we execute query on clickhouse02
    """
    DROP DATABASE legacy_cloud SYNC
    """
    And we drop restore context at clickhouse02
    And we restore clickhouse backup "legacy_child" to clickhouse02
    And we execute query on clickhouse02
    """
    SELECT count(), sum(n) FROM legacy_cloud.data
    """
    Then we get response
    """
    20	190
    """
    When we execute command on clickhouse02
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf purge --delete-cloud-storage-data
    """
    Then s3 bucket ch-backup-copy contains 0 objects
    When we execute query on clickhouse02
    """
    SELECT count(), sum(n) FROM legacy_cloud.data
    """
    Then we get response
    """
    20	190
    """
