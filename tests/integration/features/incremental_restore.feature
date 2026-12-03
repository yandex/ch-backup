@dependent-scenarios
Feature: Incremental backup restore

  Background:
    Given default configuration
    And a working s3
    And a working zookeeper on zookeeper01
    And a working clickhouse on clickhouse01
    And a working clickhouse on clickhouse02

  Scenario: Restore schema and data separately
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;

    CREATE TABLE test_db.table_01 (date Date, n Int32)
    ENGINE = MergeTree() PARTITION BY date ORDER BY date;
    INSERT INTO test_db.table_01 SELECT today(), number FROM system.numbers LIMIT 1000;

    CREATE TABLE test_db.table_02 (n Int32)
    ENGINE = MergeTree() PARTITION BY n % 10 ORDER BY n;
    INSERT INTO test_db.table_02 SELECT number FROM system.numbers LIMIT 1000;
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state    | data_count | link_count   |
      | 0   | created  | 11         | 0            |
    When we restore clickhouse backup #0 to clickhouse02
    """
    schema_only: true
    """
    Then clickhouse02 has same schema as clickhouse01
    But on clickhouse02 tables are empty
    When we restore clickhouse backup #0 to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02

  Scenario: Repeated restore do nothing
    When we restore clickhouse backup #0 to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02

  Scenario: A newer backup cannot resume into the target of the previous backup
    Given we have executed queries on clickhouse01
    """
    INSERT INTO test_db.table_01 SELECT today(), number+1000 FROM system.numbers LIMIT 1000;
    INSERT INTO test_db.table_02 SELECT number+1000 FROM system.numbers LIMIT 1000;
    """
    When we create clickhouse01 clickhouse backup
    """
    name: newer
    """
    And we save all user's data in context on clickhouse02
    And we try to execute command on clickhouse02
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf restore newer --keep-going
    """
    Then command exits with code 1
    And we get response contains
    """
    Incompatible restore journal
    """
    And the user's data equal to saved one on clickhouse02
    When we drop all databases at clickhouse02
    Given ch-backup configuration on clickhouse02
    """
    backup:
        restore_context_path: /var/lib/clickhouse/ch-backup/newer.db
    """
    When we restore clickhouse backup #0 to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02

  Scenario: Repeat the newer restore on the same target
    Given ch-backup configuration on clickhouse02
    """
    backup:
        restore_context_path: /var/lib/clickhouse/ch-backup/newer.db
    """
    When we restore clickhouse backup #0 to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02