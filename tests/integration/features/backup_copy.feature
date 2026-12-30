Feature: Copy backups to another storage

  Background:
    Given default configuration
    And a working s3
    And a working zookeeper on zookeeper01
    And a working clickhouse on clickhouse01
    And a working clickhouse on clickhouse02

  @require_version_24.1
  Scenario Outline: Restarting a completed owner preserves an existing child with <representation> payload
    Given ch-backup configuration on clickhouse01
    """
    backup:
        deduplicate_parts: false
    """
    And ch-backup configuration on clickhouse02
    """
    storage:
        credentials:
            bucket: ch-backup-copy
    cloud_storage:
        data_encryption:
            key: <original_key>
            chunk_size: 64
    backup:
        retain_count: 0
        retain_time:
            days: 0
    """
    And we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.cloud_test (n UInt32)
    ENGINE = MergeTree ORDER BY n
    SETTINGS storage_policy = 's3', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
    INSERT INTO test_db.cloud_test SELECT number FROM numbers(20);
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: cloud-owner
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: cloud-child
    """
    When we execute command on clickhouse01
    """
    for backup in cloud-owner cloud-child; do
        ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy "$backup" \
            --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
            --target-config-parameter copy.deduplication_age_limit.days 90 \
            --target-config-parameter copy.cloud_storage.encrypt_data <encrypt> \
            --target-config-parameter cloud_storage.data_encryption.key '<original_key_json>' \
            --target-config-parameter cloud_storage.data_encryption.chunk_size 64 \
            --target-cloud-storage-bucket cloud-storage-02 --target-cloud-storage-path original || exit 1
    done
    """
    Then we got the following backups on clickhouse02
      | num | name             | state   | data_count | link_count |
      | 0   | cloud-child | created | 0          | 1          |
      | 1   | cloud-owner | created | 1          | 0          |
    When we save and delete the S3 objects of a data part file on clickhouse01
    """
    database: test_db
    table: cloud_test
    part: all_1_1_0
    file: n.bin
    bucket: cloud-storage-01
    path: data
    """
    And we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy cloud-owner --no-resume \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --target-config-parameter copy.cloud_storage.encrypt_data <encrypt> \
        --target-config-parameter cloud_storage.data_encryption.key '<replacement_key_json>' \
        --target-config-parameter cloud_storage.data_encryption.chunk_size 64 \
        --target-cloud-storage-bucket cloud-storage-02 --target-cloud-storage-path replacement \
        --report-path /tmp/copy-report.json
    """
    And we execute command on clickhouse01
    """
    python3 - <<'PY'
    import json
    result = json.load(open('/tmp/copy-report.json'))['backups'][0]
    assert result['status'] == 'skipped', result
    assert result['objects_copied'] == 0, result
    PY
    """
    And we drop restore context at clickhouse02
    And we restore clickhouse backup "cloud-child" to clickhouse02
    And we execute query on clickhouse02
    """
    SELECT count(), sum(n) FROM test_db.cloud_test
    """
    Then we get response
    """
    20	190
    """
    When we restore saved S3 objects
    And we execute command on clickhouse02
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf delete cloud-owner --delete-cloud-storage-data
    """
    Then s3 bucket cloud-storage-02 contains objects with prefix "original/"
    And s3 bucket cloud-storage-02 contains no objects with prefix "replacement/"
    When we execute command on clickhouse02
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf purge --delete-cloud-storage-data
    """
    Then s3 bucket ch-backup-copy contains 0 objects
    And s3 bucket cloud-storage-02 contains no objects with prefix "original/"
    When we execute query on clickhouse02
    """
    SELECT count(), sum(n) FROM test_db.cloud_test
    """
    Then we get response
    """
    20	190
    """

    Examples:
      | representation | encrypt | original_key                     | original_key_json                  | replacement_key_json               |
      | plaintext      | false   | null                             | null                               | null                               |
      | encrypted      | true    | aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa | "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" | "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" |

  Scenario Outline: Copy backup to another bucket without encryption keys
    Given clickhouse on clickhouse01 has test schema
    And clickhouse01 has test clickhouse data test1
    And we have created clickhouse01 clickhouse backup
    And ch-backup configuration on clickhouse02
    """
    storage:
        credentials:
            bucket: ch-backup-copy
    """
    When we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf --config-parameter encryption.key null copy LAST --target-config-parameter copy.server_side_copy_mode '"<mode>"' \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"'
    """
    Then we get response contains
    """
    : copied
    """
    And we got the following backups on clickhouse02
      | num | state   | link_count |
      | 0   | created | 0          |
    When we restore clickhouse backup #0 to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02
    When we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf --config-parameter encryption.key null copy LAST --target-config-parameter copy.server_side_copy_mode '"<mode>"' \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"'
    """
    Then we get response contains
    """
    skipped, already present in target storage
    """

    Examples:
      | mode     |
      | auto     |
      | disabled |
      | strict   |

  Scenario: Copy retries temporary probe errors and respects the selected mode
    Given clickhouse on clickhouse01 has test schema
    And clickhouse01 has test clickhouse data test1
    And we have created clickhouse01 clickhouse backup
    """
    name: retry
    """
    And ch-backup configuration on clickhouse01
    """
    copy:
        server_side_copy_mode: strict
    storage:
        proxy_resolver: {uri: null}
        retry:
            backup: {max_attempts: 3, max_interval: 0}
    """
    When we try to execute ch-backup on clickhouse01 with 3 SlowDown errors
    """
    -c /etc/yandex/ch-backup/ch-backup.conf copy retry --keep-going
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"'
        --report-path /tmp/copy-report.json
    """
    Then command exits with code 1
    And failed copy report "/tmp/copy-report.json" on clickhouse01 has results
    """
    retry:
      status: failed
      partial_copy: true
      error_count: 1
      error_stage: copy
      error_sources: true
    """
    When we try to execute ch-backup on clickhouse01 with 2 SlowDown errors
    """
    -c /etc/yandex/ch-backup/ch-backup.conf copy retry
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"'
    """
    Then command exits with code 0
    And we get response contains
    """
    retry: copied
    """
    When we try to execute ch-backup on clickhouse01 with 3 SlowDown errors
    """
    -c /etc/yandex/ch-backup/ch-backup.conf copy retry --target-config-parameter copy.server_side_copy_mode '"auto"'
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"'
        --target-config-parameter backup.path_root '"ch_backup_auto/"'
    """
    Then command exits with code 0
    And we get response contains
    """
    retry: copied
    """

  Scenario: Copy backup to another path in the same bucket
    Given clickhouse on clickhouse01 has test schema
    And clickhouse01 has test clickhouse data test1
    And we have created clickhouse01 clickhouse backup
    And ch-backup configuration on clickhouse02
    """
    backup:
        path_root: ch_backup_copy/
    """
    When we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy LAST \
        --target-config-parameter backup.path_root '"ch_backup_copy/"'
    """
    Then we got the following backups on clickhouse02
      | num | state   |
      | 0   | created |
    When we restore clickhouse backup #0 to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02

  Scenario Outline: Copy <selection> skips backups without data
    Given clickhouse on clickhouse01 has test schema
    And clickhouse01 has test clickhouse data test1
    And we have created clickhouse01 clickhouse backup
    """
    name: with-data
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: schema-only
    schema_only: true
    """
    And ch-backup configuration on clickhouse02
    """
    backup:
        path_root: ch_backup_copy/
    """
    When we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy <selection> \
        --target-config-parameter backup.path_root '"ch_backup_copy/"'
    """
    Then we got the following backups on clickhouse02
      | num | name      | state   |
      | 0   | with-data | created |
    When we restore clickhouse backup #0 to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02

    Examples:
      | selection |
      | LAST      |
      | --all     |

  Scenario: Copy only the latest deduplicated backup
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db1;

    CREATE TABLE test_db1.test_table1 (partition_id Int32, n Int32)
    ENGINE = MergeTree() PARTITION BY partition_id ORDER BY (partition_id, n);

    INSERT INTO test_db1.test_table1 SELECT number % 2, number FROM system.numbers LIMIT 100;
    """
    And we have created clickhouse01 clickhouse backup
    And we have executed queries on clickhouse01
    """
    CREATE TABLE test_db1.test_table2 (partition_id Int32, n Int32)
    ENGINE = MergeTree() PARTITION BY partition_id ORDER BY (partition_id, n);

    INSERT INTO test_db1.test_table2 SELECT number % 3, number FROM system.numbers LIMIT 100;
    """
    And ch-backup configuration on clickhouse02
    """
    storage:
        credentials:
            bucket: ch-backup-copy
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 3          | 2          |
      | 1   | created | 2          | 0          |
    When we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy LAST \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"'
    """
    Then we got the following backups on clickhouse02
      | num | state   | data_count | link_count |
      | 0   | created | 5          | 0          |
    When we restore clickhouse backup #0 to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02

  Scenario: Copy all deduplicated backups keeps deduplication
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db1;

    CREATE TABLE test_db1.test_table1 (partition_id Int32, n Int32)
    ENGINE = MergeTree() PARTITION BY partition_id ORDER BY (partition_id, n);

    INSERT INTO test_db1.test_table1 SELECT number % 2, number FROM system.numbers LIMIT 100;
    """
    And we have created clickhouse01 clickhouse backup
    And we have executed queries on clickhouse01
    """
    CREATE TABLE test_db1.test_table2 (partition_id Int32, n Int32)
    ENGINE = MergeTree() PARTITION BY partition_id ORDER BY (partition_id, n);

    INSERT INTO test_db1.test_table2 SELECT number % 3, number FROM system.numbers LIMIT 100;
    """
    And ch-backup configuration on clickhouse02
    """
    storage:
        credentials:
            bucket: ch-backup-copy
    """
    When we create clickhouse01 clickhouse backup
    And we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy --all \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"'
    """
    Then we got the following backups on clickhouse02
      | num | state   | data_count | link_count |
      | 0   | created | 3          | 2          |
      | 1   | created | 2          | 0          |
    When we restore clickhouse backup #0 to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02

  @require_version_22.8
  Scenario Outline: Copy target window survives source renewal and owner removal
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db1;
    CREATE TABLE test_db1.test_table1 (n Int32) ENGINE = MergeTree ORDER BY n;
    INSERT INTO test_db1.test_table1 SELECT number FROM numbers(100);
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: a_owner
    """
    And ch-backup configuration on clickhouse02
    """
    storage:
        credentials:
            bucket: ch-backup-copy
    backup:
        retain_count: 1
    """
    When we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy a_owner --target-config-parameter copy.server_side_copy_mode '"<copy_mode>"' \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --target-config-parameter copy.deduplication_age_limit.days 90
    """
    And metadata of clickhouse01 backup "a_owner" was adjusted with
    """
    meta:
        start_time: {{ backup.start_time | decrease_on('8 days') }}
        end_time: {{ backup.end_time | decrease_on('8 days') }}
    """
    And metadata of clickhouse02 backup "a_owner" was adjusted with
    """
    meta:
        start_time: {{ backup.start_time | decrease_on('8 days') }}
        end_time: {{ backup.end_time | decrease_on('8 days') }}
    """
    And we create clickhouse01 clickhouse backup
    """
    name: b_renewed
    """
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 1          | 0          |
      | 1   | created | 1          | 0          |
    When we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf --config-parameter encryption.key null copy b_renewed --target-config-parameter copy.server_side_copy_mode '"<copy_mode>"' \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --target-config-parameter copy.deduplication_age_limit.days 90
    """
    Then we got the following backups on clickhouse02
      | num | state   | data_count | link_count |
      | 0   | created | 0          | 1          |
      | 1   | created | 1          | 0          |
    And metadata of clickhouse02 backup "b_renewed" contains
    """
    real_bytes: 0
    """
    And s3 bucket ch-backup-copy contains no objects with prefix "ch_backup/b_renewed/data/"
    And s3 bucket ch-backup-copy contains objects with prefix "ch_backup/a_owner/data/"
    When we restore clickhouse backup "b_renewed" to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02
    When we execute command on clickhouse02
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf <remove_owner>
    """
    Then we got the following backups on clickhouse02
      | num | state             | data_count | link_count |
      | 0   | created           | 0          | 1          |
      | 1   | partially_deleted | 1          | 0          |
    # Start a new restore rather than resume the previously completed one.
    Given ch-backup configuration on clickhouse02
    """
    backup:
        restore_context_path: /tmp/copy-restore-after-delete.json
    """
    When we drop all databases at clickhouse02
    And we restore clickhouse backup "b_renewed" to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02
    When we delete clickhouse02 clickhouse backup "b_renewed"
    And we execute command on clickhouse02
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf --config-parameter backup.retain_count 0 purge
    """
    Then s3 bucket ch-backup-copy contains 0 objects

    Examples:
      | copy_mode | remove_owner   |
      | auto      | delete a_owner |
      | disabled  | purge          |

  Scenario: Copy keeps links to parts of a copy that fails to be published
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db1;
    CREATE TABLE test_db1.test_table1 (n Int32) ENGINE = MergeTree ORDER BY n;
    INSERT INTO test_db1.test_table1 SELECT number FROM numbers(100);
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: a_owner
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: b_linked
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: c_linked
    """
    And ch-backup configuration on clickhouse02
    """
    storage:
        credentials:
            bucket: ch-backup-copy
    """
    When we try to execute ch-backup on clickhouse01 with publication of "a_owner" failing
    """
    -c /etc/yandex/ch-backup/ch-backup.conf copy --all --keep-going
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"'
        --report-path /tmp/copy-report.json
    """
    Then command exits with code 1
    And we got the following backups on clickhouse02
      | num | state   | data_count | link_count |
      | 0   | created | 0          | 1          |
      | 1   | created | 0          | 1          |
      | 2   | failed  | 1          | 0          |
    And all parts in clickhouse02 backup "c_linked" link to "a_owner"
    When we restore clickhouse backup #0 to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02

  Scenario: Copy fails if target storage contains another backup with the same name
    Given clickhouse on clickhouse01 has test schema
    And clickhouse01 has test clickhouse data test1
    And we have created clickhouse01 clickhouse backup
    """
    name: test_backup
    """
    And ch-backup configuration on clickhouse02
    """
    storage:
        credentials:
            bucket: ch-backup-copy
    """
    And we have created clickhouse02 clickhouse backup
    """
    name: test_backup
    """
    When we try to execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy test_backup \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"'
    """
    Then we get response contains
    """
    already exists in target storage and it is not a copy of the source backup
    """

  Scenario: Copy keeps going after a conflicting backup and saves a failure report
    Given clickhouse on clickhouse01 has test schema
    And clickhouse01 has test clickhouse data test1
    And we have created clickhouse01 clickhouse backup
    """
    name: first
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: conflicting
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: last
    """
    And ch-backup configuration on clickhouse02
    """
    storage:
        credentials:
            bucket: ch-backup-copy
    """
    And we have created clickhouse02 clickhouse backup
    """
    name: conflicting
    """
    When we try to execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy --all --keep-going \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --report-path /tmp/copy-report.json
    """
    Then command exits with code 1
    And we get response contains
    """
    first: copied
    """
    And we get response contains
    """
    conflicting: failed
    """
    And we get response contains
    """
    last: copied
    """
    And failed copy report "/tmp/copy-report.json" on clickhouse01 has results
    """
    first: {status: copied}
    conflicting: {status: failed}
    last: {status: copied}
    """

  Scenario: Copy keeps going after corrupt source metadata
    Given clickhouse on clickhouse01 has test schema
    And clickhouse01 has test clickhouse data test1
    And we have created clickhouse01 clickhouse backup
    """
    name: first
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: broken
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: last
    """
    When we put object in S3
    """
    bucket: ch-backup
    path: ch_backup/broken/backup_light_struct.json
    data: invalid metadata
    """
    And we put object in S3
    """
    bucket: ch-backup
    path: ch_backup/broken/backup_struct.json
    data: invalid metadata
    """
    And we try to execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy --all --keep-going \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --report-path /tmp/copy-report.json
    """
    Then command exits with code 1
    And failed copy report "/tmp/copy-report.json" on clickhouse01 has results
    """
    first: {status: copied}
    broken:
      status: failed
      objects_total: null
      error_stage: selection
    last: {status: copied}
    """

  @require_version_22.8
  Scenario Outline: Copy keeps going after object failures with <copy_mode>
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.remote_data (n UInt32) ENGINE = MergeTree ORDER BY n
        SETTINGS storage_policy = 's3';
    CREATE TABLE test_db.local_data (n UInt32) ENGINE = MergeTree ORDER BY n;
    INSERT INTO test_db.remote_data VALUES (1), (2);
    INSERT INTO test_db.local_data VALUES (3), (4);
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: a_cloud
    tables:
      - test_db.remote_data
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: b_local
    tables:
      - test_db.local_data
    """
    And ch-backup configuration on clickhouse02
    """
    storage:
        credentials:
            bucket: ch-backup-copy
    """
    When we delete all objects in s3 bucket cloud-storage-01
    And we try to execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy --all --keep-going \
        --target-config-parameter copy.server_side_copy_mode '"<copy_mode>"' \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --target-cloud-storage-bucket cloud-storage-02 \
        --report-path /tmp/copy-report.json
    """
    Then command exits with code 1
    And we got the following backups on clickhouse02
      | num | state   | data_count | link_count |
      | 0   | created | 1          | 0          |
      | 1   | failed  | 1          | 0          |
    And failed copy report "/tmp/copy-report.json" on clickhouse01 has results
    """
    a_cloud:
      status: failed
      partial_copy: true
      error_stage: copy
      error_sources: true
    b_local: {status: copied}
    """

    Examples:
      | copy_mode |
      | disabled  |
      | strict    |

  Scenario: Copy isolates corrupt target metadata
    Given clickhouse on clickhouse01 has test schema
    And clickhouse01 has test clickhouse data test1
    And we have created clickhouse01 clickhouse backup
    """
    name: first
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: broken
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: last
    """
    When we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy broken \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"'
    """
    And we put object in S3
    """
    bucket: ch-backup-copy
    path: ch_backup/broken/backup_light_struct.json
    data: invalid metadata
    """
    And we put object in S3
    """
    bucket: ch-backup-copy
    path: ch_backup/broken/backup_struct.json
    data: invalid metadata
    """
    And we try to execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy --all --keep-going \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --report-path /tmp/copy-report.json
    """
    Then command exits with code 1
    And failed copy report "/tmp/copy-report.json" on clickhouse01 has results
    """
    first: {status: copied}
    broken:
      status: failed
      error_stage: target_selection
    last: {status: copied}
    """

  Scenario: Copy reports a missing named backup
    When we try to execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy missing --keep-going \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --report-path /tmp/copy-report.json
    """
    Then command exits with code 1
    And failed copy report "/tmp/copy-report.json" on clickhouse01 has results
    """
    missing:
      status: failed
      error_stage: selection
    """

  Scenario: Copy materializes a dependency with corrupt target metadata
    Given clickhouse on clickhouse01 has test schema
    And clickhouse01 has test clickhouse data test1
    And we have created clickhouse01 clickhouse backup
    """
    name: base
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: next
    """
    And ch-backup configuration on clickhouse02
    """
    storage:
        credentials:
            bucket: ch-backup-copy
    """
    When we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy base \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"'
    """
    And we put object in S3
    """
    bucket: ch-backup-copy
    path: ch_backup/base/backup_struct.json
    data: invalid metadata
    """
    And we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy next --keep-going \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"'
    """
    Then we get response contains
    """
    next: copied
    """
    When we restore clickhouse backup #0 to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02

  Scenario: Copy collects missing dependencies and copies independent metadata
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.t (n UInt32) ENGINE = MergeTree PARTITION BY n ORDER BY n;
    INSERT INTO test_db.t VALUES (1), (2);
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: base
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: next
    """
    When we delete data objects of clickhouse01 backup "base"
    """
    min_objects: 2
    """
    And we try to execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy next --keep-going \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --report-path /tmp/copy-report.json
    """
    Then command exits with code 1
    And failed copy report "/tmp/copy-report.json" on clickhouse01 has results
    """
    next:
      status: failed
      error_count: 2
      error_stage: planning
      copied_objects: true
    """
    And light metadata of clickhouse01 backup "next" in bucket "ch-backup-copy" has state "failed"

  @require_version_22.8
  Scenario: Copy keeps valid objects and uses published disk metadata on retry
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.t (n UInt32) ENGINE = MergeTree ORDER BY n
        SETTINGS storage_policy = 's3';
    INSERT INTO test_db.t VALUES (1), (2);
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: cloud
    """
    And ch-backup configuration on clickhouse02
    """
    storage:
        credentials:
            bucket: ch-backup-copy
    backup:
        path_root: recovered/
    """
    When we put object in S3
    """
    bucket: cloud-storage-01
    path: data/keepgoing-probe
    data: abc
    """
    And we prepend object references to clickhouse01 backup "cloud" metadata
    """
    disk: s3
    objects:
      - {size: 1, key: ../invalid1}
      - {size: 3, key: keepgoing-probe, full_key: data/keepgoing-probe}
      - {size: 1, key: ../invalid2}
    """
    And we try to execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy cloud --keep-going \
        --target-config-parameter copy.server_side_copy_mode '"disabled"' \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --target-cloud-storage-bucket cloud-storage-02 \
        --report-path /tmp/copy-report.json
    """
    Then command exits with code 1
    And failed copy report "/tmp/copy-report.json" on clickhouse01 has results
    """
    cloud:
      status: failed
      error_count: 2
      error_stage: planning
      error_sources_contain: [../invalid1, ../invalid2]
    """
    Then an object in S3 contains
    """
    bucket: cloud-storage-02
    path: cloud/keepgoing-probe
    data: abc
    """
    And full metadata of clickhouse01 backup "cloud" in bucket "ch-backup-copy" has state "failed"
    When we restore saved cloud storage metadata
    And we try to execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy cloud --keep-going \
        --target-config-parameter copy.server_side_copy_mode '"disabled"' \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --target-cloud-storage-bucket cloud-storage-02 \
        --report-path /tmp/copy-retry-report.json
    """
    Then command exits with code 1
    When we execute command on clickhouse01
    """
    python3 - <<'PY'
    import json
    with open('/tmp/copy-retry-report.json') as f:
        result = json.load(f)['backups'][0]
    assert result['scopes'] == {'files': 'completed', 'cloud_storage': 'failed'}, result
    errors = result['errors']
    assert [e['source'].rsplit(':', 1)[-1] for e in errors] == ['../invalid1', '../invalid2'], errors
    assert all(e['stage'] == 'planning' and '/copy_context/' in e['source'] for e in errors), errors
    assert result['objects_skipped'] == result['objects_total'] > 0, result
    assert result['objects_copied'] == result['objects_failed'] == 0, result
    PY
    """
    And we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy cloud \
        --target-config-parameter copy.server_side_copy_mode '"disabled"' \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --target-config-parameter backup.path_root '"recovered/"' \
        --target-cloud-storage-bucket cloud-storage-02 --target-cloud-storage-path recovered
    """
    And we restore clickhouse backup "cloud" to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02

  @require_version_22.8
  Scenario: Copied backup with data on S3 disk doesn't depend on the source
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE IF NOT EXISTS test_db;
    CREATE TABLE test_db.table_01 (
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = MergeTree()
    PARTITION BY CounterID % 3
    ORDER BY UserID
    SETTINGS storage_policy = 's3';

    INSERT INTO test_db.table_01 SELECT 0, number FROM system.numbers LIMIT 10;
    INSERT INTO test_db.table_01 SELECT 1, number FROM system.numbers LIMIT 10;
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: 12345678T123456
    """
    And ch-backup configuration on clickhouse02
    """
    storage:
        credentials:
            bucket: ch-backup-copy
    """
    And a keyless copy configuration "/tmp/keyless-cloud.conf" on clickhouse01
    """
    backup_name: 12345678T123456
    disk: s3
    source:
      bucket: cloud-storage-01
      path: data
    """
    When we execute command on clickhouse01
    """
    ch-backup -c /tmp/keyless-cloud.conf copy 12345678T123456 \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --target-cloud-storage-bucket cloud-storage-02 \
        --target-cloud-storage-path copy
    """
    Then we get response contains
    """
    12345678T123456: copied
    """
    When we execute query on clickhouse01
    """
    DROP TABLE test_db.table_01 SYNC
    """
    And we delete clickhouse01 clickhouse backup #0
    And we wait for S3 blob cleanup on clickhouse01
    Then s3 bucket cloud-storage-01 contains 0 objects
    When we restore clickhouse backup #0 to clickhouse02
    And we execute query on clickhouse02
    """
    SELECT count() FROM test_db.table_01
    """
    Then we get response
    """
    20
    """
    When we execute query on clickhouse02
    """
    SELECT sum(UserID) FROM test_db.table_01
    """
    Then we get response
    """
    90
    """

  @require_version_22.8
  Scenario: Copy backup with data on S3 disk and default backup name
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE IF NOT EXISTS test_db;
    CREATE TABLE test_db.table_01 (
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = MergeTree()
    PARTITION BY CounterID % 3
    ORDER BY UserID
    SETTINGS storage_policy = 's3';

    INSERT INTO test_db.table_01 SELECT 0, number FROM system.numbers LIMIT 10;
    INSERT INTO test_db.table_01 SELECT 1, number FROM system.numbers LIMIT 10;
    """
    And we have created clickhouse01 clickhouse backup
    And ch-backup configuration on clickhouse02
    """
    storage:
        credentials:
            bucket: ch-backup-copy
    """
    When we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy LAST \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --target-cloud-storage-bucket cloud-storage-02 \
        --target-cloud-storage-path copy
    """
    And we restore clickhouse backup #0 to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02

  @require_version_22.8
  Scenario: Copy backup with data on S3 disk by scopes
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE IF NOT EXISTS test_db;
    CREATE TABLE test_db.table_01 (
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = MergeTree()
    PARTITION BY CounterID % 3
    ORDER BY UserID
    SETTINGS storage_policy = 's3';

    INSERT INTO test_db.table_01 SELECT 0, number FROM system.numbers LIMIT 10;
    INSERT INTO test_db.table_01 SELECT 1, number FROM system.numbers LIMIT 10;
    """
    And we have created clickhouse01 clickhouse backup
    And ch-backup configuration on clickhouse02
    """
    storage:
        credentials:
            bucket: ch-backup-copy
    """
    When we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy LAST --scope files --target-config-parameter copy.server_side_copy_mode '"auto"' \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"'
    """
    Then we get response contains
    """
    scopes: files completed, cloud_storage pending
    """
    And we got the following backups on clickhouse02
      | num | state    |
      | 0   | creating |
    When metadata of clickhouse02 backup #0 was adjusted with
    """
    meta:
        copy:
            updated_at: {{ backup.meta['copy'].updated_at | decrease_on('2 weeks') }}
    """
    And we create clickhouse02 clickhouse backup
    """
    schema_only: true
    """
    And we delete clickhouse02 clickhouse backup #0
    """
    purge_partial: true
    """
    Then we got the following backups on clickhouse02
      | num | state    |
      | 0   | creating |
    Given ch-backup configuration on clickhouse02
    """
    backup:
        retain_count: 0
        retain_time:
            days: 30
    """
    When we purge clickhouse02 clickhouse backups
    Then we got the following backups on clickhouse02
      | num | state    |
      | 0   | creating |
    When we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf \
        --config-parameter storage.credentials.bucket '"missing-bucket"' \
        copy LAST --scope cloud_storage --keep-going \
        --target-config-parameter copy.server_side_copy_mode '"disabled"' \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --target-cloud-storage-bucket cloud-storage-02 \
        --target-cloud-storage-path copy
    """
    Then we got the following backups on clickhouse02
      | num | state   |
      | 0   | created |
    When we restore clickhouse backup #0 to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02

  @require_version_22.8
  Scenario Outline: Restore encrypted S3 disk data through <staging>
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE IF NOT EXISTS test_db;
    CREATE TABLE test_db.encrypted_copy_restore_feature (
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = MergeTree()
    PARTITION BY CounterID % 3
    ORDER BY UserID
    SETTINGS storage_policy = 's3';

    INSERT INTO test_db.encrypted_copy_restore_feature SELECT 0, number FROM system.numbers LIMIT 10;
    INSERT INTO test_db.encrypted_copy_restore_feature SELECT 1, number FROM system.numbers LIMIT 10;
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: 87654321T123456
    """
    And ch-backup configuration on clickhouse02
    """
    storage:
        credentials:
            bucket: ch-backup-copy
    cloud_storage:
        data_encryption:
            key: cccccccccccccccccccccccccccccccc
            chunk_size: 64
    restore:
        cloud_storage:
            decryption_staging:
                bucket: <staging_bucket>
                access_key_id: <staging_access_key_id>
                secret_access_key: <staging_secret_access_key>
    """
    And a keyless copy configuration "/tmp/keyless-cloud.conf" on clickhouse01
    """
    backup_name: 87654321T123456
    disk: s3
    source:
      bucket: cloud-storage-01
      path: data
    """
    When we execute command on clickhouse01
    """
    ch-backup -c /tmp/keyless-cloud.conf copy 87654321T123456 \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --target-config-parameter copy.cloud_storage.encrypt_data true \
        --target-config-parameter cloud_storage.data_encryption.type '"nacl"' \
        --target-config-parameter cloud_storage.data_encryption.key '"cccccccccccccccccccccccccccccccc"' \
        --target-config-parameter cloud_storage.data_encryption.chunk_size 64 \
        --target-cloud-storage-bucket cloud-storage-02 \
        --target-cloud-storage-path copy
    """
    Then we get response contains
    """
    87654321T123456: copied
    """
    When we execute query on clickhouse01
    """
    DROP TABLE test_db.encrypted_copy_restore_feature SYNC
    """
    And we delete clickhouse01 clickhouse backup #0
    And we wait for S3 blob cleanup on clickhouse01
    Then s3 bucket cloud-storage-01 contains 0 objects
    When we restore clickhouse backup #0 to clickhouse02
    And we execute query on clickhouse02
    """
    SELECT (count(), sum(UserID)) FROM test_db.encrypted_copy_restore_feature
    """
    Then we get response
    """
    (20,90)
    """
    Then s3 bucket cloud-storage-02 contains objects with prefix "copy/87654321T123456/"
    And s3 bucket <cleanup_bucket> contains no objects with prefix "<cleanup_prefix>"

    Examples:
      | staging                   | staging_bucket   | staging_access_key_id      | staging_secret_access_key      | cleanup_bucket   | cleanup_prefix                 |
      | destination disk         | null             | null                       | null                           | cloud-storage-02 | copy/87654321T123456_decrypted/ |
      | configured source bucket | cloud-storage-02 | {{ conf.s3.access_key_id }} | {{ conf.s3.access_secret_key }} | cloud-storage-02 | copy/87654321T123456_decrypted/ |
      | another bucket           | cloud-storage-01 | {{ conf.s3.access_key_id }} | {{ conf.s3.access_secret_key }} | cloud-storage-01 | copy/87654321T123456/           |

  @require_version_25.1
  Scenario Outline: Copy, restore and delete with separate S3 credentials (encrypt_data=<encrypt_data>)
    Given S3 user metadata can access only bucket ch-backup
    And S3 user source can access only bucket cloud-storage-01
    And S3 user payload can access only bucket ch-backup-copy
    And the s3 disk on clickhouse02 can access only bucket cloud-storage-02
    And we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.cold (n UInt32) ENGINE = MergeTree ORDER BY n SETTINGS storage_policy = 's3';
    INSERT INTO test_db.cold VALUES (1), (2);
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: independent
    """
    And ch-backup configuration on clickhouse02
    """
    storage:
        credentials: {access_key_id: metadata-key, secret_access_key: metadata-secret}
    copy:
        cloud_storage:
            encrypt_data: <encrypt_data>
            source: {bucket: cloud-storage-01, <source_credentials>}
            target: {bucket: ch-backup-copy, path: payload, aws_config_file: /tmp/payload.aws}
    restore:
        cloud_storage:
            source: {aws_config_file: /tmp/payload.aws}
            decryption_staging: {bucket: cloud-storage-01, aws_config_file: /tmp/source.aws}
    """
    When we put following info in "/tmp/source.aws" at clickhouse02
    """
    [default]
    credential_process = echo '{"Version":1,"AccessKeyId":"source-key","SecretAccessKey":"source-secret"}'
    """
    And we put following info in "/tmp/payload.aws" at clickhouse02
    """
    [default]
    credential_process = echo '{"Version":1,"AccessKeyId":"payload-key","SecretAccessKey":"payload-secret"}'
    """
    And we execute command on clickhouse02
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy independent \
        --target-config-parameter backup.path_root '"copied/"'
    """
    Given ch-backup configuration on clickhouse02
    """
    backup: {path_root: copied/}
    """
    When we put object in S3
    """
    {bucket: cloud-storage-01, path: payload/independent/stale, data: stale}
    """
    And we restore clickhouse backup "independent" to clickhouse02
    Then s3 bucket ch-backup-copy contains objects with prefix "payload/independent/"
    And s3 bucket cloud-storage-01 contains <staging> with prefix "payload/independent/"
    When we execute command on clickhouse02
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf delete independent --delete-cloud-storage-data
    """
    Then s3 bucket ch-backup-copy contains no objects with prefix "payload/independent/"
    And we got same clickhouse data at clickhouse01 clickhouse02

    Examples:
      | encrypt_data | source_credentials                                          | staging    |
      | false        | access_key_id: source-key, secret_access_key: source-secret | objects    |
      | true         | aws_config_file: /tmp/source.aws                            | no objects |

  # A copy prefix can contain foreign objects, and cleanup is optional.
  # Exercise both CLI choices against real storage and restore the original backup.
  @require_version_22.8
  Scenario Outline: Deleting an S3 copy with cleanup <cleanup> preserves unrelated data
    Given ch-backup configuration on clickhouse02
    """
    storage:
        credentials:
            bucket: ch-backup
    """
    And we have executed queries on clickhouse01
    """
    CREATE DATABASE IF NOT EXISTS test_db;
    CREATE TABLE test_db.table_01 (
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = MergeTree()
    PARTITION BY CounterID % 3
    ORDER BY UserID
    SETTINGS storage_policy = 's3';

    INSERT INTO test_db.table_01 SELECT 0, number FROM system.numbers LIMIT 10;
    INSERT INTO test_db.table_01 SELECT 1, number FROM system.numbers LIMIT 10;
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: 12345678T123456
    """
    When we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy 12345678T123456 \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --target-cloud-storage-bucket cloud-storage-02 \
        --target-cloud-storage-path copy
    """
    And we save S3 object keys in bucket cloud-storage-02 with prefix "copy/12345678T123456/"
    And we put object in S3
    """
    bucket: cloud-storage-02
    path: copy/12345678T123456/foreign
    data: keep
    """
    And we put object in S3
    """
    bucket: cloud-storage-02
    path: copy/12345678T123456-neighbor/keep
    data: keep
    """
    And we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf \
        --config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        delete 12345678T123456 <delete_option>
    """
    Then s3 bucket ch-backup-copy contains no objects with prefix "ch_backup/12345678T123456/"
    And saved S3 objects are <objects>
    And an object in S3 contains
    """
    bucket: cloud-storage-02
    path: copy/12345678T123456-neighbor/keep
    data: keep
    """
    And we got the following backups on clickhouse02
      | num | name            | state   |
      | 0   | 12345678T123456  | created |
    When we execute query on clickhouse01
    """
    DROP TABLE test_db.table_01
    """
    # Restore the original: deleting the copy must not unfreeze the source's data.
    And we restore clickhouse backup "12345678T123456" to clickhouse02
    """
    cloud_storage_source_bucket: 'cloud-storage-01'
    cloud_storage_source_path: 'data'
    """
    And we execute query on clickhouse02
    """
    SELECT count() FROM test_db.table_01
    """
    Then we get response
    """
    20
    """

    Examples:
      | cleanup  | delete_option               | objects  |
      | disabled |                             | retained |
      | enabled  | --delete-cloud-storage-data | deleted  |

  Scenario Outline: Copy respects the <held_lock> storage lock
    Given clickhouse on clickhouse01 has test schema
    And we have created clickhouse01 clickhouse backup
    """
    name: lock-copy
    schema_only: true
    """
    And ch-backup configuration on clickhouse01
    """
    lock:
        zk_flock: true
        zk_flock_path: /ch_backup/copy-source
        lock_timeout: 1
        exitcode: 71
    """
    And ch-backup configuration on clickhouse02
    """
    storage:
        credentials:
            bucket: ch-backup-copy
    lock:
        zk_flock: true
        zk_flock_path: /ch_backup/copy-target
    """
    When we acquire zookeeper lock on zookeeper01 with path /ch_backup/copy-<held_lock>
    And we try to execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy lock-copy \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --target-config-parameter lock.zk_flock_path '"/ch_backup/copy-target"'
    """
    Then command exits with code 71
    And s3 bucket ch-backup-copy contains 0 objects
    When we release zookeeper lock on zookeeper01 with path /ch_backup/copy-<held_lock>
    And we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy lock-copy \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --target-config-parameter lock.zk_flock_path '"/ch_backup/copy-target"'
    """
    Then we got the following backups on clickhouse02
      | num | name      | state   |
      | 0   | lock-copy | created |
    When we delete clickhouse02 clickhouse backup "lock-copy"
    Then s3 bucket ch-backup-copy contains 0 objects

    Examples:
      | held_lock |
      | source    |
      | target    |

  @require_version_24.1
  Scenario Outline: Copy full cloud storage backups with <selection>
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_s3 (partition_id UInt32, n UInt32)
    ENGINE = MergeTree() PARTITION BY partition_id ORDER BY n
    SETTINGS storage_policy = 's3', min_bytes_for_full_part_storage = 0;
    INSERT INTO test_db.table_s3 SELECT 0, number FROM numbers(10);
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: full-base
    copy_cloud_storage_data: true
    """
    And we have executed queries on clickhouse01
    """
    INSERT INTO test_db.table_s3 SELECT 1, number FROM numbers(10);
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: full-next
    copy_cloud_storage_data: true
    """
    And ch-backup configuration on clickhouse02
    """
    storage:
        credentials:
            bucket: ch-backup-copy
    backup:
        path_root: copied/
    """
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 1          | 1          |
      | 1   | created | 1          | 0          |
    When we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy <selection> \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --target-config-parameter backup.path_root '"copied/"'
    """
    And we delete all objects in s3 bucket ch-backup
    And we delete all objects in s3 bucket cloud-storage-01
    And we restore clickhouse backup #0 to clickhouse02
    And we execute query on clickhouse02
    """
    SELECT count(), sum(n) FROM test_db.table_s3
    """
    Then we get response
    """
    20	90
    """
    When we delete clickhouse02 clickhouse backup #0
    Then s3 bucket ch-backup-copy contains no objects with prefix "copied/full_next/"
    And s3 bucket ch-backup-copy contains no objects with prefix "copied/full-next/"

    Examples:
      | selection |
      | LAST      |
      | --all     |

  @require_version_24.9
  Scenario: Keyless copy preserves encryption of data and private definitions
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.private_data (n UInt32 COMMENT 'PRIVATE_DDL_50977')
    ENGINE = MergeTree ORDER BY n;
    INSERT INTO test_db.private_data VALUES (1), (2);
    CREATE NAMED COLLECTION copy_secret AS password = 'PRIVATE_NC_50977';
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: keyless
    """
    And ch-backup configuration on clickhouse02
    """
    storage:
      credentials:
        bucket: ch-backup-copy
    """
    Then private definitions in clickhouse01 backup "keyless" are encrypted
    """
    database: test_db
    table: private_data
    ddl_marker: PRIVATE_DDL_50977
    collection_marker: PRIVATE_NC_50977
    """
    Given a keyless copy configuration "/tmp/keyless-copy.conf" on clickhouse01
    When we execute command on clickhouse01
    """
    ch-backup -c /tmp/keyless-copy.conf copy keyless \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"'
    """
    When we restore clickhouse backup #0 to clickhouse02
    Then clickhouse02 has same schema as clickhouse01
    And we got same clickhouse data at clickhouse01 clickhouse02
    And clickhouse01 has same named collections as clickhouse02


  @require_version_24.1
  Scenario Outline: Copy S3 disk parts with shared ownership and partial cleanup (encrypt_data=<encrypt_data>)
    Given ch-backup configuration on clickhouse02
    """
    storage:
        credentials:
            bucket: ch-backup-copy
    cloud_storage:
        data_encryption:
            key: cccccccccccccccccccccccccccccccc
            chunk_size: 64
    backup:
        retain_count: 0
        retain_time:
            days: 0
    """
    And we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_s3 (p UInt32, n UInt32)
    ENGINE = MergeTree() PARTITION BY p ORDER BY n
    SETTINGS storage_policy = 's3', min_bytes_for_full_part_storage = 0;
    INSERT INTO test_db.table_s3 SELECT 0, number FROM numbers(10);
    INSERT INTO test_db.table_s3 SELECT 1, number FROM numbers(10);
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: dedup-base
    """
    And we have executed queries on clickhouse01
    """
    ALTER TABLE test_db.table_s3 DROP PARTITION 1;
    INSERT INTO test_db.table_s3 SELECT 2, number FROM numbers(10);
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: dedup-next
    """
    When we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy dedup-base \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --target-config-parameter copy.cloud_storage.encrypt_data <encrypt_data> \
        --target-config-parameter cloud_storage.data_encryption.key '"cccccccccccccccccccccccccccccccc"' \
        --target-config-parameter cloud_storage.data_encryption.chunk_size 64 \
        --target-cloud-storage-bucket cloud-storage-02 \
        --target-cloud-storage-path copy
    """
    And we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy dedup-next \
        --target-config-parameter copy.deduplication_age_limit.days 90 \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --target-config-parameter copy.cloud_storage.encrypt_data <encrypt_data> \
        --target-config-parameter cloud_storage.data_encryption.key '"cccccccccccccccccccccccccccccccc"' \
        --target-config-parameter cloud_storage.data_encryption.chunk_size 64 \
        --target-cloud-storage-bucket cloud-storage-02 \
        --target-cloud-storage-path copy
    """
    Then we got the following backups on clickhouse02
      | num | name       | state   | data_count | link_count |
      | 0   | dedup-next | created | 1          | 1          |
      | 1   | dedup-base | created | 2          | 0          |
    When we save S3 object keys in bucket cloud-storage-02 with prefix "copy/dedup-base/"
    And we execute command on clickhouse02
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf delete dedup-base --delete-cloud-storage-data
    """
    Then the saved S3 prefix contains a nonempty subset of its original keys
    And we got the following backups on clickhouse02
      | num | name       | state             | data_count | link_count |
      | 0   | dedup-next | created           | 1          | 1          |
      | 1   | dedup-base | partially_deleted | 1          | 0          |
    When we execute query on clickhouse01
    """
    DROP DATABASE test_db SYNC
    """
    And we delete all objects in s3 bucket cloud-storage-01
    And we restore clickhouse backup "dedup-next" to clickhouse02
    And we execute query on clickhouse02
    """
    SELECT count(), sum(n) FROM test_db.table_s3
    """
    Then we get response
    """
    20	90
    """
    When we execute command on clickhouse02
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf purge --delete-cloud-storage-data
    """
    Then s3 bucket ch-backup-copy contains 0 objects
    And s3 bucket cloud-storage-02 contains no objects with prefix "copy/"
    When we execute query on clickhouse02
    """
    SELECT count(), sum(n) FROM test_db.table_s3
    """
    Then we get response
    """
    20	90
    """

    Examples:
      | encrypt_data |
      | false        |
      | true         |

  @require_version_24.1
  Scenario: Recopy S3 disk parts without their owner at the destination
    Given ch-backup configuration on clickhouse02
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
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_s3 (p UInt32, n UInt32)
    ENGINE = MergeTree() PARTITION BY p ORDER BY n
    SETTINGS storage_policy = 's3', min_bytes_for_full_part_storage = 0;
    INSERT INTO test_db.table_s3 SELECT 0, number FROM numbers(10);
    INSERT INTO test_db.table_s3 SELECT 1, number FROM numbers(10);
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: dedup-base
    """
    And we have executed queries on clickhouse01
    """
    ALTER TABLE test_db.table_s3 DROP PARTITION 1;
    INSERT INTO test_db.table_s3 SELECT 2, number FROM numbers(10);
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: dedup-next
    """
    When we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy dedup-base \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --target-cloud-storage-bucket cloud-storage-02 \
        --target-cloud-storage-path copy
    """
    And we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy dedup-next \
        --target-config-parameter copy.deduplication_age_limit.days 90 \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --target-cloud-storage-bucket cloud-storage-02 \
        --target-cloud-storage-path copy
    """
    Then we got the following backups on clickhouse02
      | num | name       | state   | data_count | link_count |
      | 0   | dedup-next | created | 1          | 1          |
      | 1   | dedup-base | created | 2          | 0          |
    When we execute command on clickhouse02
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy dedup-next --scope files \
        --target-config-parameter backup.path_root '"third/"'
    """
    And we execute command on clickhouse02
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy dedup-next --scope cloud_storage \
        --target-config-parameter backup.path_root '"third/"' \
        --target-cloud-storage-bucket cloud-storage-02 \
        --target-cloud-storage-path third
    """
    And we execute query on clickhouse01
    """
    DROP DATABASE test_db SYNC
    """
    And we delete all objects in s3 bucket cloud-storage-01
    When we execute command on clickhouse02
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf purge --delete-cloud-storage-data
    """
    Then s3 bucket ch-backup-copy contains no objects with prefix "ch_backup/"
    And s3 bucket cloud-storage-02 contains no objects with prefix "copy/"
    Given ch-backup configuration on clickhouse02
    """
    backup:
        path_root: third/
    """
    Then we got the following backups on clickhouse02
      | num | name       | state   | data_count | link_count |
      | 0   | dedup-next | created | 2          | 0          |
    When we restore clickhouse backup "dedup-next" to clickhouse02
    And we execute query on clickhouse02
    """
    SELECT count(), sum(n) FROM test_db.table_s3
    """
    Then we get response
    """
    20	90
    """
    When we execute command on clickhouse02
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf purge --delete-cloud-storage-data
    """
    Then s3 bucket ch-backup-copy contains 0 objects
    And s3 bucket cloud-storage-02 contains no objects with prefix "third/"
    When we execute query on clickhouse02
    """
    SELECT count(), sum(n) FROM test_db.table_s3
    """
    Then we get response
    """
    20	90
    """

  @require_version_24.1
  Scenario: A retry retains abandoned objects until explicit cleanup
    Given ch-backup configuration on clickhouse01
    """
    backup:
        deduplicate_parts: false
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
    CREATE DATABASE test_db;
    CREATE TABLE test_db.cloud_test (n UInt32)
    ENGINE = MergeTree ORDER BY n
    SETTINGS storage_policy = 's3', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
    INSERT INTO test_db.cloud_test SELECT number FROM numbers(20);
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: cloud-owner
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: cloud-child
    """
    When we save and delete the S3 objects of a data part file on clickhouse01
    """
    database: test_db
    table: cloud_test
    part: all_1_1_0
    file: n.bin
    bucket: cloud-storage-01
    path: data
    """
    And we try to execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy cloud-owner --keep-going \
        --target-config-parameter copy.deduplication_age_limit.days 90 \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --target-cloud-storage-bucket cloud-storage-02 --target-cloud-storage-path copies
    """
    Then command exits with code 1
    And s3 bucket cloud-storage-02 contains objects with prefix "copies/cloud-owner/"
    When we restore saved S3 objects
    And we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy cloud-child \
        --target-config-parameter copy.deduplication_age_limit.days 90 \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --target-cloud-storage-bucket cloud-storage-02 --target-cloud-storage-path copies
    """
    And we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy cloud-owner \
        --target-config-parameter copy.deduplication_age_limit.days 90 \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --target-cloud-storage-bucket cloud-storage-02 --target-cloud-storage-path copies
    """
    Then s3 bucket cloud-storage-02 contains objects with prefix "copies/cloud-owner/"
    And s3 bucket cloud-storage-02 contains objects with prefix "copies/cloud-child/"
    When we execute command on clickhouse02
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf delete cloud-owner --delete-cloud-storage-data
    """
    Then s3 bucket cloud-storage-02 contains no objects with prefix "copies/cloud-owner/"
    And s3 bucket cloud-storage-02 contains objects with prefix "copies/cloud-child/"
    When we restore clickhouse backup "cloud-child" to clickhouse02
    And we execute query on clickhouse02
    """
    SELECT count(), sum(n) FROM test_db.cloud_test
    """
    Then we get response
    """
    20	190
    """

  @require_version_24.9
  Scenario Outline: Restore a reencrypted export from <payload_bucket> after removing the source
    Given the s3 disk on clickhouse02 can access only bucket cloud-storage-02
    And we have executed queries on clickhouse01
    """
    CREATE DATABASE export_db;
    CREATE TABLE export_db.local_data (n UInt32) ENGINE = MergeTree ORDER BY n;
    CREATE TABLE export_db.cold_data (n UInt32) ENGINE = MergeTree ORDER BY n SETTINGS storage_policy = 's3';
    INSERT INTO export_db.local_data VALUES (1), (2);
    INSERT INTO export_db.cold_data VALUES (3), (4);
    CREATE NAMED COLLECTION export_collection AS password = 'export-private-value';
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: export-base
    copy_cloud_storage_data: <embedded>
    """
    And we have executed queries on clickhouse01
    """
    INSERT INTO export_db.local_data VALUES (10);
    INSERT INTO export_db.cold_data VALUES (20);
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: export-next
    copy_cloud_storage_data: <embedded>
    """
    And ch-backup configuration on clickhouse02
    """
    storage:
      credentials:
        bucket: ch-backup-copy
    encryption:
      key: bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
    restore:
      cloud_storage:
        allowed_backup_prefix: export
    """
    When we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy export-next <scope> \
        --target-config-parameter copy.reencrypt true \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --target-config-parameter encryption.key '"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"' \
        --target-cloud-storage-bucket <payload_bucket> --target-cloud-storage-path export
    """
    And we delete all objects in s3 bucket ch-backup
    And we execute command on clickhouse02
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf \
        --config-parameter backup.restore_context_path '"/tmp/export-files.json"' \
        restore --data --skip-cloud-storage export-next
    """
    And we execute query on clickhouse02
    """
    SELECT (SELECT sum(n) FROM export_db.local_data), (SELECT count() FROM export_db.cold_data)
    """
    Then we get response
    """
    13	0
    """
    When we drop all databases at clickhouse02
    And we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf \
        --config-parameter storage.credentials.bucket '"missing-bucket"' \
        --config-parameter encryption.key null \
        copy export-next --scope cloud_storage \
        --target-config-parameter copy.reencrypt true \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --target-config-parameter encryption.key '"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"' \
        --target-cloud-storage-bucket <payload_bucket> --target-cloud-storage-path export
    """
    And we delete all objects in s3 bucket cloud-storage-01
    And we restore clickhouse backup #0 to clickhouse02
    Then clickhouse02 has same schema as clickhouse01
    And clickhouse01 has same named collections as clickhouse02
    When we execute query on clickhouse02
    """
    SELECT
        (SELECT sum(n) FROM export_db.local_data),
        (SELECT sum(n) FROM export_db.cold_data)
    """
    Then we get response
    """
    13	27
    """

    Examples:
      | embedded | scope         | payload_bucket   |
      | false    | --scope files | cloud-storage-02 |
      | true     |               | cloud-storage-02 |
      | false    |               | ch-backup-copy   |

  @require_version_24.1
  Scenario: Reuse encrypted parts from a failed copy and a partially deleted owner
    Given ch-backup configuration on clickhouse01
    """
    backup:
        deduplicate_parts: false
    """
    And ch-backup configuration on clickhouse02
    """
    storage:
        credentials:
            bucket: ch-backup-copy
    cloud_storage:
        data_encryption:
            key: cccccccccccccccccccccccccccccccc
            chunk_size: 64
    backup:
        retain_count: 0
        retain_time:
            days: 0
    """
    And we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.cloud_test (n UInt32)
    ENGINE = MergeTree ORDER BY n
    SETTINGS storage_policy = 's3', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
    SYSTEM STOP MERGES test_db.cloud_test;
    INSERT INTO test_db.cloud_test SELECT number FROM numbers(10);
    INSERT INTO test_db.cloud_test SELECT number + 10 FROM numbers(10);
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: first
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: second
    """
    And we have created clickhouse01 clickhouse backup
    """
    name: third
    """
    When we execute command on clickhouse01
    """
    cat > /tmp/copy-parts <<'SH'
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf copy "$@" \
        --target-config-parameter storage.credentials.bucket '"ch-backup-copy"' \
        --target-config-parameter copy.deduplication_age_limit.days 90 \
        --target-config-parameter copy.cloud_storage.encrypt_data true \
        --target-config-parameter cloud_storage.data_encryption.key '"cccccccccccccccccccccccccccccccc"' \
        --target-config-parameter cloud_storage.data_encryption.chunk_size 64 \
        --target-cloud-storage-bucket cloud-storage-02 --target-cloud-storage-path copies
    SH
    sh /tmp/copy-parts first --scope files
    """
    And we save and delete the S3 objects of a data part file on clickhouse01
    """
    database: test_db
    table: cloud_test
    part: all_1_1_0
    file: n.bin
    bucket: cloud-storage-01
    path: data
    """
    And we try to execute command on clickhouse01
    """
    sh /tmp/copy-parts first --scope cloud_storage --keep-going
    """
    Then command exits with code 1
    When we restore saved S3 objects
    And we execute command on clickhouse01
    """
    sh /tmp/copy-parts second
    """
    And we execute command on clickhouse02
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf delete first --delete-cloud-storage-data
    """
    Then we got the following backups on clickhouse02
      | num | name   | state             | data_count | link_count |
      | 0   | second | created           | 1          | 1          |
      | 1   | first  | partially_deleted | 1          | 0          |
    When we execute command on clickhouse01
    """
    sh /tmp/copy-parts third
    """
    Then s3 bucket cloud-storage-02 contains no objects with prefix "copies/third/"
    When we execute command on clickhouse02
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf delete second --delete-cloud-storage-data
    """
    And we delete all objects in s3 bucket cloud-storage-01
    And we restore clickhouse backup "third" to clickhouse02
    And we execute query on clickhouse02
    """
    SELECT count(), sum(n) FROM test_db.cloud_test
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
    And s3 bucket cloud-storage-02 contains no objects with prefix "copies/"
