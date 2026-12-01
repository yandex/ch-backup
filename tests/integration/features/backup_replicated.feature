Feature: Backup replicated merge tree table

  Background:
    Given default configuration
    And a working s3
    And a working zookeeper on zookeeper01
    And a working clickhouse on clickhouse01
    And a working clickhouse on clickhouse02

  Scenario: Backup replicated table
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_01 (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard_01/test_db.table_01', '{replica}')
    PARTITION BY CounterID % 10
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);
    INSERT INTO test_db.table_01 SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 10         | 0          |
    When we restore clickhouse backup #0 to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02
    When we execute query on clickhouse02
    """
    SELECT count() FROM test_db.table_01
    """
    Then we get response
    """
    10
    """
    When we execute query on clickhouse02
    """
    INSERT INTO test_db.table_01 SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    When we execute query on clickhouse02
    """
    SELECT count() FROM test_db.table_01
    """
    Then we get response
    """
    20
    """

  @require_version_23.8
  Scenario: Backup & Restore databases with Replicated engine
    Given ClickHouse settings
    """
    allow_experimental_database_replicated: 1
    """
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_replicated_db
    ENGINE = Replicated('/clickhouse/databases/test_db', '{shard}', '{replica}');
    """
    When we create clickhouse01 clickhouse backup
    And we restore clickhouse backup #0 to clickhouse02
    Then clickhouse01 has same schema as clickhouse02

  @require_version_23.8
  Scenario: Backup Replicated database with static replica name
    Given ClickHouse settings
    """
    allow_experimental_database_replicated: 1
    """
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db ENGINE=Replicated('some/path/test_db','test_shard','test_replica');
    """
    When we create clickhouse01 clickhouse backup
    When we restore clickhouse backup #0 to clickhouse02
    """
    override_replica_name: '{replica}'
    """
    And we execute query on clickhouse02
    """
    SELECT name FROM system.zookeeper WHERE path='/some/path/test_db/replicas'
    """
    Then we get response
    """
    test_shard|clickhouse02
    """

  @require_version_23.8
  Scenario: Override replicated database to single-node on restore with cmd flag
    Given ClickHouse settings
    """
    allow_experimental_database_replicated: 1
    """
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db ENGINE=Replicated('some/path/test_db','test_shard','test_replica');
    """
    When we create clickhouse01 clickhouse backup
    When we restore clickhouse backup #0 to clickhouse02
    """
    force_non_replicated: true
    """
    And we execute query on clickhouse02
    """
    SELECT engine FROM system.databases WHERE name = 'test_db'
    """
    Then we get response
    """
    Atomic
    """

  @require_version_less_than_22.7
  Scenario: Backup ReplicatedMergeTree table with static replica name
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_01 (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard_01/test_db.table_01', 'static_name')
    PARTITION BY toYYYYMM(EventDate)
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);
    INSERT INTO test_db.table_01 SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    And we have executed queries on clickhouse01
    """
    CREATE TABLE test_db.table_02 (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/shard_01/test_db.table_02', 'static_name')
    PARTITION BY toYYYYMM(EventDate)
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);
    INSERT INTO test_db.table_02 SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    And we have executed queries on clickhouse01
    """
    CREATE TABLE test_db.legacy_table
    (
        EventDate Date,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard_01/test_db.legacy_table', 'static_name',
    EventDate, intHash32(UserID), (CounterID, EventDate, intHash32(UserID)), 8192);
    INSERT INTO test_db.legacy_table SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 3          | 0          |
    When we restore clickhouse backup #0 to clickhouse02
    """
    override_replica_name: '{replica}'
    """
    And we execute query on clickhouse02
    """
    SELECT DISTINCT replica_name FROM system.replicas WHERE database = 'test_db'
    """
    Then we get response
    """
    clickhouse02
    """
    And we got same clickhouse data at clickhouse01 clickhouse02

  @require_version_22.7
  Scenario: Backup ReplicatedMergeTree table with static replica name
    Given ClickHouse settings
    """
    allow_deprecated_syntax_for_merge_tree: 1
    """
    And we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_01 (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard_01/test_db.table_01', 'static_name')
    PARTITION BY toYYYYMM(EventDate)
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);
    INSERT INTO test_db.table_01 SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    And we have executed queries on clickhouse01
    """
    CREATE TABLE test_db.table_02 (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/shard_01/test_db.table_02', 'static_name')
    PARTITION BY toYYYYMM(EventDate)
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);
    INSERT INTO test_db.table_02 SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    And we have executed queries on clickhouse01
    """
    CREATE TABLE test_db.legacy_table
    (
        EventDate Date,
        CounterID UInt32,
        UserID UInt32
    ) ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard_01/test_db.legacy_table', 'static_name',
    EventDate, intHash32(UserID), (CounterID, EventDate, intHash32(UserID)), 8192);
    INSERT INTO test_db.legacy_table SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 3          | 0          |
    When we restore clickhouse backup #0 to clickhouse02
    """
    override_replica_name: '{replica}'
    """
    And we execute query on clickhouse02
    """
    SELECT DISTINCT replica_name FROM system.replicas WHERE database = 'test_db'
    """
    Then we get response
    """
    clickhouse02
    """
    And we got same clickhouse data at clickhouse01 clickhouse02

  @require_version_less_than_22.7
  Scenario: Override replicated table to single-node on restore with cmd flag
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_01 (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard_01/test_db.table_01', '{replica}')
    PARTITION BY toYYYYMM(EventDate)
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);
    INSERT INTO test_db.table_01 SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    And we have executed queries on clickhouse01
    """
    CREATE TABLE test_db.table_02 (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/shard_01/test_db.table_02', '{replica}')
    PARTITION BY toYYYYMM(EventDate)
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);
    INSERT INTO test_db.table_02 SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    And we have executed queries on clickhouse01
    """
    CREATE TABLE test_db.legacy_table
    (
        EventDate Date,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard_01/test_db.legacy_table', '{replica}}',
    EventDate, intHash32(UserID), (CounterID, EventDate, intHash32(UserID)), 8192);
    INSERT INTO test_db.legacy_table SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 3          | 0          |
    When we restore clickhouse backup #0 to clickhouse02
    """
    force_non_replicated: true
    """
    And we execute query on clickhouse02
    """
    SELECT DISTINCT engine FROM system.tables WHERE database = 'test_db' ORDER BY engine
    """
    Then we get response
    """
    MergeTree
    SummingMergeTree
    """
    Then we got same clickhouse data at clickhouse01 clickhouse02

  @require_version_22.7
  Scenario: Override replicated table to single-node on restore with cmd flag
    Given ClickHouse settings
    """
    allow_deprecated_syntax_for_merge_tree: 1
    """
    And we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_01 (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard_01/test_db.table_01', '{replica}')
    PARTITION BY toYYYYMM(EventDate)
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);
    INSERT INTO test_db.table_01 SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    And we have executed queries on clickhouse01
    """
    CREATE TABLE test_db.table_02 (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/shard_01/test_db.table_02', '{replica}')
    PARTITION BY toYYYYMM(EventDate)
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);
    INSERT INTO test_db.table_02 SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    And we have executed queries on clickhouse01
    """
    CREATE TABLE test_db.legacy_table
    (
        EventDate Date,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard_01/test_db.legacy_table', '{replica}}',
    EventDate, intHash32(UserID), (CounterID, EventDate, intHash32(UserID)), 8192);
    INSERT INTO test_db.legacy_table SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 3          | 0          |
    When we restore clickhouse backup #0 to clickhouse02
    """
    force_non_replicated: true
    """
    And we execute query on clickhouse02
    """
    SELECT DISTINCT engine FROM system.tables WHERE database = 'test_db' ORDER BY engine
    """
    Then we get response
    """
    MergeTree
    SummingMergeTree
    """
    Then we got same clickhouse data at clickhouse01 clickhouse02

  Scenario: Override replicated table to single-node on restore with config
    Given ch-backup configuration on clickhouse02
    """
    backup:
        force_non_replicated: True
    """
    And we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_01 (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard_01/test_db.table_01', '{replica}')
    PARTITION BY toYYYYMM(EventDate)
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);
    INSERT INTO test_db.table_01 SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 1          | 0          |
    When we restore clickhouse backup #0 to clickhouse02
    And we execute query on clickhouse02
    """
    SELECT DISTINCT engine FROM system.tables WHERE database = 'test_db'
    """
    Then we get response
    """
    MergeTree
    """
    Then we got same clickhouse data at clickhouse01 clickhouse02

  @require_version_less_than_22.7
  Scenario: Override replicated table to single-node incremental
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_01 (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard_01/test_db.table_01', '{replica}')
    PARTITION BY toYYYYMM(EventDate)
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);
    INSERT INTO test_db.table_01 SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    And we have executed queries on clickhouse01
    """
    CREATE TABLE test_db.table_02 (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/shard_01/test_db.table_02', '{replica}')
    PARTITION BY toYYYYMM(EventDate)
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);
    INSERT INTO test_db.table_02 SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    And we have executed queries on clickhouse01
    """
    CREATE TABLE test_db.legacy_table
    (
        EventDate Date,
        CounterID UInt32,
        UserID UInt32
    ) ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard_01/test_db.legacy_table', '{replica}}',
    EventDate, intHash32(UserID), (CounterID, EventDate, intHash32(UserID)), 8192);
    INSERT INTO test_db.legacy_table SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 3          | 0          |
    When we restore clickhouse backup #0 to clickhouse02
    """
    force_non_replicated: true
    schema_only: true
    """
    And we execute query on clickhouse02
    """
    SELECT DISTINCT engine FROM system.tables WHERE database = 'test_db' ORDER BY engine
    """
    When we restore clickhouse backup #0 to clickhouse02
    """
    force_non_replicated: true
    """
    Then we get response
    """
    MergeTree
    SummingMergeTree
    """
    Then we got same clickhouse data at clickhouse01 clickhouse02

  @require_version_22.7
  Scenario: Override replicated table to single-node incremental
    Given ClickHouse settings
    """
    allow_deprecated_syntax_for_merge_tree: 1
    """
    And we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_01 (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard_01/test_db.table_01', '{replica}')
    PARTITION BY toYYYYMM(EventDate)
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);
    INSERT INTO test_db.table_01 SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    And we have executed queries on clickhouse01
    """
    CREATE TABLE test_db.table_02 (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/shard_01/test_db.table_02', '{replica}')
    PARTITION BY toYYYYMM(EventDate)
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);
    INSERT INTO test_db.table_02 SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    And we have executed queries on clickhouse01
    """
    CREATE TABLE test_db.legacy_table
    (
        EventDate Date,
        CounterID UInt32,
        UserID UInt32
    ) ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard_01/test_db.legacy_table', '{replica}}',
    EventDate, intHash32(UserID), (CounterID, EventDate, intHash32(UserID)), 8192);
    INSERT INTO test_db.legacy_table SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 3          | 0          |
    When we restore clickhouse backup #0 to clickhouse02
    """
    force_non_replicated: true
    schema_only: true
    """
    And we execute query on clickhouse02
    """
    SELECT DISTINCT engine FROM system.tables WHERE database = 'test_db' ORDER BY engine
    """
    When we restore clickhouse backup #0 to clickhouse02
    """
    force_non_replicated: true
    """
    Then we get response
    """
    MergeTree
    SummingMergeTree
    """
    Then we got same clickhouse data at clickhouse01 clickhouse02

  Scenario: Backup ReplicatedMergeTree materialized view with static replica name
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE MATERIALIZED VIEW test_db.view_01 (`n` Int32)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard_01/test_db.table_01', 'static_name')
    PARTITION BY tuple() ORDER BY n SETTINGS index_granularity = 8192
    AS
    SELECT number AS n FROM system.numbers LIMIT 10
    """
    And we have executed queries on clickhouse01
    """
    CREATE MATERIALIZED VIEW test_db.view_02 (`n` Int32)
    ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/shard_01/test_db.table_02', 'static_name')
    PARTITION BY tuple() ORDER BY n SETTINGS index_granularity = 8192
    AS
    SELECT number AS n FROM system.numbers LIMIT 10
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 0          | 0          |
    When we restore clickhouse backup #0 to clickhouse02
    """
    override_replica_name: '{replica}'
    """
    And we execute query on clickhouse02
    """
    SELECT DISTINCT replica_name FROM system.replicas WHERE database = 'test_db'
    """
    Then we get response
    """
    clickhouse02
    """
    And we got same clickhouse data at clickhouse01 clickhouse02

  Scenario: Override replicated view to single-node on restore
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE MATERIALIZED VIEW test_db.view_01 (`n` Int32)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard_01/test_db.table_01', 'static_name')
    PARTITION BY tuple() ORDER BY n SETTINGS index_granularity = 8192
    AS
    SELECT number AS n FROM system.numbers LIMIT 10
    """
    And we have executed queries on clickhouse01
    """
    CREATE MATERIALIZED VIEW test_db.view_02 (`n` Int32)
    ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/shard_01/test_db.table_02', 'static_name')
    PARTITION BY tuple() ORDER BY n SETTINGS index_granularity = 8192
    AS
    SELECT number AS n FROM system.numbers LIMIT 10
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 0          | 0          |
    When we restore clickhouse backup #0 to clickhouse02
    """
    force_non_replicated: true
    """
    And we execute query on clickhouse02
    """
    SELECT DISTINCT engine FROM system.tables WHERE database = 'test_db' ORDER BY engine
    """
    Then we get response
    """
    MaterializedView
    MergeTree
    SummingMergeTree
    """
    Then we got same clickhouse data at clickhouse01 clickhouse02

  Scenario: Restore dirty host
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_01 (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/test_db.table_01', '{replica}')
    PARTITION BY toYYYYMM(EventDate)
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);
    INSERT INTO test_db.table_01 SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 1          | 0          |
    When we dirty remove clickhouse data at clickhouse01
    And we restore clickhouse backup #0 to clickhouse01
    """
    override_replica_name: '{replica}'
    clean_zookeeper_mode: 'replica-only'
    replica_name: clickhouse01
    """
    When we restore clickhouse backup #0 to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02

  Scenario: Restore with default database
    Given we have executed queries on clickhouse01
    """
    CREATE TABLE default.table_01 (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/test_db.table_01', '{replica}')
    PARTITION BY toYYYYMM(EventDate)
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);
    INSERT INTO default.table_01 SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 1          | 0          |
    When we restore clickhouse backup #0 to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02

  @require_version_20.10
  Scenario: Backup replicated table with implicit parameters
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db Engine = Atomic;
    CREATE TABLE test_db.table_01 ON CLUSTER 'default' (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedMergeTree()
    PARTITION BY CounterID % 10
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);

    CREATE MATERIALIZED VIEW test_db.view_01 ON CLUSTER 'default' (
        `n` Int32
    )
    ENGINE = ReplicatedMergeTree()
    PARTITION BY tuple() ORDER BY n SETTINGS index_granularity = 8192
    AS SELECT CounterID n FROM test_db.table_01;

    INSERT INTO test_db.table_01 SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 11         | 0          |
    When we restore clickhouse backup #0 to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02

  @require_version_20.10
  Scenario: Override replicated table with implicit parameters to single-node
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db Engine = Atomic;
    CREATE TABLE test_db.table_01 ON CLUSTER 'default' (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedMergeTree()
    PARTITION BY CounterID % 10
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);

    CREATE MATERIALIZED VIEW test_db.view_01 ON CLUSTER 'default' (
        `n` Int32
    )
    ENGINE = ReplicatedMergeTree()
    PARTITION BY tuple() ORDER BY n SETTINGS index_granularity = 8192
    AS SELECT CounterID n FROM test_db.table_01;

    INSERT INTO test_db.table_01 SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    And we have executed queries on clickhouse01
    """
    CREATE TABLE test_db.table_02 ON CLUSTER 'default' (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedSummingMergeTree()
    PARTITION BY CounterID % 10
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);
    INSERT INTO test_db.table_02 SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 21         | 0          |
    When we restore clickhouse backup #0 to clickhouse02
    """
    force_non_replicated: true
    """
    And we execute query on clickhouse02
    """
    SELECT DISTINCT engine FROM system.tables WHERE database = 'test_db' ORDER BY engine
    """
    Then we get response
    """
    MaterializedView
    MergeTree
    SummingMergeTree
    """
    Then we got same clickhouse data at clickhouse01 clickhouse02

  @require_version_22.7
  Scenario: Backup replicated table with invalid zk path
    Given ClickHouse settings
    """
    allow_deprecated_database_ordinary: 1
    """
    And we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db ENGINE Ordinary;
    ATTACH TABLE test_db.table_01 (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedMergeTree('invalid_path', '{replica}')
    PARTITION BY CounterID % 10
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID)
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 0          | 0          |
    When we restore clickhouse backup #0 to clickhouse02
    Then clickhouse02 has same schema as clickhouse01
    And we got same clickhouse data at clickhouse01 clickhouse02


  Scenario: Host resetup with zookeeper table cleanup
    Given we have enabled shared zookeeper for clickhouse01
    And we have enabled shared zookeeper for clickhouse02
    And we have executed queries on clickhouse01
    """
    DROP DATABASE IF EXISTS test_db SYNC;
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_01 (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard01/test_db.table_01', '{replica}')
    PARTITION BY CounterID % 10
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);
    INSERT INTO test_db.table_01 SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 10         | 0          |

    When we stop clickhouse at clickhouse01
    When we restore clickhouse backup #0 to clickhouse02
    """
    replica_name: clickhouse01
    schema_only: true
    """
    When we start clickhouse at clickhouse01
    Then there are no zk node on zookeeper01
    """
    zookeeper_path: /{{ conf.zk.shared_node }}/clickhouse/tables/shard01/test_db.table_01/replicas/clickhouse01
    """

  Scenario Outline: Host resetup with database table cleanup
    Given we have enabled shared zookeeper for clickhouse01
    And we have enabled shared zookeeper for clickhouse02
    Given ClickHouse settings
    """
      allow_experimental_database_replicated: 1
    """
    And we have executed queries on clickhouse01
    """
    DROP DATABASE IF EXISTS db_repl SYNC;
    CREATE DATABASE db_repl ENGINE = Replicated('<zookeeper_path>', 'shard_01', '{replica}')
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 0         | 0          |

    When we stop clickhouse at clickhouse01
    When we restore clickhouse backup #0 to clickhouse02
    """
    replica_name: clickhouse01
    schema_only: true
    """
    When we start clickhouse at clickhouse01
    Then database replica db_repl on clickhouse01 does not exists
    
    @require_version_23.8
    Examples:
    | zookeeper_path          |
    |/databases/replicated/db_repl|

  Scenario Outline: Add new host with replicated
    Given we have enabled shared zookeeper for clickhouse01
    And we have enabled shared zookeeper for clickhouse02
    Given ClickHouse settings
    """
    allow_experimental_database_replicated: 1
    """
    And we have executed queries on clickhouse01
    """
    DROP DATABASE IF EXISTS db_repl ON CLUSTER 'default' SYNC;
    CREATE DATABASE db_repl ENGINE = Replicated('<zookeeper_path>', 'shard_01', '{replica}');

    DROP TABLE IF EXISTS table_01 ON CLUSTER 'default' SYNC;
    CREATE TABLE table_01 (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard01/test_db.table_01', '{replica}')
    PARTITION BY CounterID % 10
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);
    INSERT INTO table_01 SELECT now(), number, rand() FROM system.numbers LIMIT 10;
    """
    When we create clickhouse01 clickhouse backup

    When we restore clickhouse backup #0 to clickhouse02
    """
    schema_only: true
    """
    When we synchronize replica default.table_01 on clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02
    
    @require_version_23.8
    Examples:
    | zookeeper_path          |
    |/databases/replicated/db_repl|

  ## Note: Sometimes we can have active orphaned table in the zookeeper.
  ## Here we are imitating such situation by creating objects with static replica name.
  @require_version_23.8
  Scenario: Host resetup with active orphaned objects in zookeeper.
    Given we have enabled shared zookeeper for clickhouse01
    And we have enabled shared zookeeper for clickhouse02
    And ClickHouse settings
    """
      allow_experimental_database_replicated: 1
    """
    And we have executed queries on clickhouse01
    """
    DROP DATABASE IF EXISTS test_db SYNC;
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_01 (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard01/test_db.table_01', 'replica')
    PARTITION BY CounterID % 10
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);
    INSERT INTO test_db.table_01 SELECT now(), number, rand() FROM system.numbers LIMIT 10;

    DROP DATABASE IF EXISTS db_repl SYNC;
    CREATE DATABASE db_repl ENGINE = Replicated('/databases/replicated/db_repl', 'shard_01', 'replica');
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 10         | 0          |

    When we restore clickhouse backup #0 to clickhouse02
    """
    replica_name: replica
    schema_only: true
    """

  Scenario Outline: Clean metadata modes
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_01 (id UInt32)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard1/test_db.table_01', 'r1')
    ORDER BY id;

    CREATE TABLE test_db.table_02 (id UInt32)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard1/test_db.table_01', 'r2')
    ORDER BY id;
    """
    When we create clickhouse01 clickhouse backup
    """
    tables:
      - test_db.table_01
    """
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 0          | 0          |
    When we dirty remove clickhouse data at clickhouse01
    And we restore clickhouse backup #0 to clickhouse01
    """
    override_replica_name: 'r1'
    clean_zookeeper_mode: '<clean_zookeeper_mode>'
    replica_name: 'r1'
    """
    And we execute ZK list query on zookeeper01
    """
    /clickhouse01/clickhouse/tables/shard1/test_db.table_01/replicas
    """
    Then we get ZK list with len <len>
    When we restore clickhouse backup #0 to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02

    Examples:
      | clean_zookeeper_mode | len |
      | replica-only         |  2  |
      | all-replicas         |  1  |

  @require_version_23.8
  Scenario Outline: Clean metadata modes for replicated database
    Given ClickHouse settings
    """
      allow_experimental_database_replicated: 1
    """
    And we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db1 ENGINE Replicated('/clickhouse/databases/testdb', '{shard}', 'r1');
    CREATE DATABASE test_db2 ENGINE Replicated('/clickhouse/databases/testdb', '{shard}', 'r2');
    """
    When we create clickhouse01 clickhouse backup
    """
    databases:
      - test_db1
    """
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 0          | 0          |
    When we dirty remove clickhouse data at clickhouse01
    And we restore clickhouse backup #0 to clickhouse01
    """
    override_replica_name: 'r1'
    clean_zookeeper_mode: '<clean_zookeeper_mode>'
    replica_name: 'r1'
    """
    And we execute ZK list query on zookeeper01
    """
    /clickhouse01/clickhouse/databases/testdb/replicas
    """
    Then we get ZK list with len <len>
    When we restore clickhouse backup #0 to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02

    Examples:
      | clean_zookeeper_mode | len |
      | replica-only         |  2  |
      | all-replicas         |  1  |

  @require_version_24.8
  Scenario: Schema restore repairs a detached replica with missing Keeper metadata
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.t (n UInt8) ENGINE = ReplicatedMergeTree('/clickhouse/tables/test_db.t', '{replica}') ORDER BY n;
    INSERT INTO test_db.t VALUES (19);
    """
    And we have created clickhouse01 clickhouse backup
    """
    schema_only: True
    """
    And we have executed queries on clickhouse01
    """
    DETACH TABLE test_db.t PERMANENTLY SYNC;
    SYSTEM DROP REPLICA 'clickhouse01' FROM ZKPATH '/clickhouse/tables/test_db.t';
    """
    When we restore clickhouse backup #0 to clickhouse01
    """
    schema_only: True
    """
    And we execute queries on clickhouse01
    """
    INSERT INTO test_db.t VALUES (23)
    """
    And we execute query on clickhouse01
    """
    SELECT n FROM test_db.t ORDER BY n FORMAT TSV
    """
    Then we get response
    """
    19
    23
    """

  Scenario: Overwrite existing replicated table on destination node when it is in readonly state
    Given we have executed queries on clickhouse02
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_01 (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard_01/test_db.table_01', '{replica}')
    PARTITION BY CounterID % 10
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);
    """
    Given on zookeeper01 we delete /clickhouse02/clickhouse/tables/shard_01/test_db.table_01/replicas/clickhouse02
    Given we have executed queries on clickhouse02
    """
    SYSTEM RESTART REPLICA test_db.table_01
    """
    When we execute query on clickhouse02
    """
    SELECT is_readonly FROM system.replicas WHERE table = 'table_01' and database = 'test_db'
    """
    Then we get response
    """
    1
    """
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_01 (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard_01/test_db.table_01', '{replica}')
    PARTITION BY CounterID % 10
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);
    INSERT INTO test_db.table_01 SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 10         | 0          |
    
    When we restore clickhouse backup #0 to clickhouse02
    Then clickhouse02 has same schema as clickhouse01
    Then we got same clickhouse data at clickhouse01 clickhouse02
    When we execute query on clickhouse02
    """
    SELECT is_readonly FROM system.replicas WHERE table = 'table_01' and database = 'test_db'
    """
    Then we get response
    """
    0
    """
    When we execute query on clickhouse02
    """
    SELECT count() FROM test_db.table_01
    """
    Then we get response
    """
    10
    """
    When we execute query on clickhouse02
    """
    INSERT INTO test_db.table_01 SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    When we execute query on clickhouse02
    """
    SELECT count() FROM test_db.table_01
    """
    Then we get response
    """
    20
    """

  ## Reproduces TABLE_WAS_NOT_DROPPED (error 305): ClickHouse refuses SYSTEM DROP REPLICA FROM ZKPATH
  ## when the table exists locally. The fix falls back to direct ZK node deletion via kazoo client.
  ## Setup: table exists on clickhouse02 with ZK replica node present but corrupted (empty),
  ## so the table is in readonly state. SYSTEM DROP REPLICA FROM ZKPATH fails because the table
  ## exists locally, triggering the ZK client fallback.
  ## Note: In CH < 23.3, SYSTEM RESTART REPLICA with a corrupted (empty) ZK replica node crashes
  ## instead of transitioning the table to is_readonly=1, so this scenario requires CH >= 23.9.
  @require_version_23.3
  Scenario: Restore readonly table when SYSTEM DROP REPLICA fails with TABLE_WAS_NOT_DROPPED
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_01 (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard_01/test_db.table_01', '{replica}')
    PARTITION BY CounterID % 10
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);
    INSERT INTO test_db.table_01 SELECT now(), number, rand() FROM system.numbers LIMIT 10
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 10         | 0          |
    Given we have executed queries on clickhouse02
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_01 (
        EventDate DateTime,
        CounterID UInt32,
        UserID UInt32
    )
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard_01/test_db.table_01', '{replica}')
    PARTITION BY CounterID % 10
    ORDER BY (CounterID, EventDate, intHash32(UserID))
    SAMPLE BY intHash32(UserID);
    """
    ## Delete the replica ZK node entirely, then recreate it as an empty node.
    ## This makes the table go readonly (ZK node exists but is corrupted/empty),
    ## while keeping the local table — exactly the condition that triggers TABLE_WAS_NOT_DROPPED.
    Given on zookeeper01 we delete /clickhouse02/clickhouse/tables/shard_01/test_db.table_01/replicas/clickhouse02
    When on zookeeper01 we create /clickhouse02/clickhouse/tables/shard_01/test_db.table_01/replicas/clickhouse02
    Given we have executed queries on clickhouse02
    """
    SYSTEM RESTART REPLICA test_db.table_01
    """
    When we execute query on clickhouse02
    """
    SELECT is_readonly FROM system.replicas WHERE table = 'table_01' and database = 'test_db'
    """
    Then we get response
    """
    1
    """
    When we restore clickhouse backup #0 to clickhouse02
    Then clickhouse02 has same schema as clickhouse01
    Then we got same clickhouse data at clickhouse01 clickhouse02
    When we execute query on clickhouse02
    """
    SELECT is_readonly FROM system.replicas WHERE table = 'table_01' and database = 'test_db'
    """
    Then we get response
    """
    0
    """
    When we execute query on clickhouse02
    """
    SELECT count() FROM test_db.table_01
    """
    Then we get response
    """
    10
    """

  @require_version_23.3
  Scenario: Restore replica with parts from another backup
    Given we have enabled shared zookeeper for clickhouse01
    And we have enabled shared zookeeper for clickhouse02
    And we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_01 (n UInt32)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard01/test_db.parts_from_backup_01', '{replica}')
    ORDER BY n;
    SYSTEM STOP MERGES test_db.table_01;
    INSERT INTO test_db.table_01 SELECT number FROM system.numbers LIMIT 10;
    INSERT INTO test_db.table_01 SELECT number FROM system.numbers LIMIT 10, 10;
    """
    And we have created clickhouse01 clickhouse backup
    And we have executed queries on clickhouse01
    """
    INSERT INTO test_db.table_01 SELECT number FROM system.numbers LIMIT 20, 10;
    """
    And we have created clickhouse01 clickhouse backup
    """
    schema_only: True
    """
    When we restore clickhouse backup #0 to clickhouse02
    """
    schema_only: True
    parts_from_backup: 1
    """
    When we synchronize replica test_db.table_01 on clickhouse02
    And we execute queries on clickhouse02
    """
    SYSTEM FLUSH LOGS
    """
    Then we got same clickhouse data at clickhouse01 clickhouse02
    When we execute query on clickhouse02
    """
    SELECT count(), uniqExact(n) FROM test_db.table_01 FORMAT CSV
    """
    Then we get response
    """
    30,30
    """
    When we execute query on clickhouse02
    """
    SELECT groupArray(part_name) FROM (
        SELECT part_name FROM system.part_log
        WHERE database = 'test_db' AND table = 'table_01' AND event_type = 'NewPart'
        ORDER BY part_name
    )
    """
    Then we get response
    """
    ['all_0_0_0','all_1_1_0']
    """
    When we execute query on clickhouse02
    """
    SELECT groupArray(part_name) FROM (
        SELECT part_name FROM system.part_log
        WHERE database = 'test_db' AND table = 'table_01' AND event_type = 'DownloadPart'
        ORDER BY part_name
    )
    """
    Then we get response
    """
    ['all_2_2_0']
    """

  @require_version_23.3
  Scenario: Restore replica with parts from another backup after merge
    Given we have enabled shared zookeeper for clickhouse01
    And we have enabled shared zookeeper for clickhouse02
    And we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_01 (n UInt32)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard01/test_db.parts_from_backup_02', '{replica}')
    ORDER BY n;
    SYSTEM STOP MERGES test_db.table_01;
    INSERT INTO test_db.table_01 SELECT number FROM system.numbers LIMIT 10;
    INSERT INTO test_db.table_01 SELECT number FROM system.numbers LIMIT 10, 10;
    """
    And we have created clickhouse01 clickhouse backup
    ## Merged parts stay in ZooKeeper for old_parts_lifetime; table_02 is not in the backup.
    And we have executed queries on clickhouse01
    """
    SYSTEM START MERGES test_db.table_01;
    OPTIMIZE TABLE test_db.table_01 FINAL;
    CREATE TABLE test_db.table_02 (n UInt32)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard01/test_db.parts_from_backup_02_2', '{replica}')
    ORDER BY n;
    INSERT INTO test_db.table_02 SELECT number FROM system.numbers LIMIT 5;
    """
    And we have created clickhouse01 clickhouse backup
    """
    schema_only: True
    """
    When we restore clickhouse backup #0 to clickhouse02
    """
    schema_only: True
    parts_from_backup: 1
    """
    When we synchronize replica test_db.table_01 on clickhouse02
    When we synchronize replica test_db.table_02 on clickhouse02
    And we execute queries on clickhouse02
    """
    SYSTEM FLUSH LOGS
    """
    Then we got same clickhouse data at clickhouse01 clickhouse02
    When we execute query on clickhouse02
    """
    SELECT count() FROM system.detached_parts WHERE database = 'test_db'
    """
    Then we get response
    """
    0
    """
    When we execute query on clickhouse02
    """
    SELECT groupArray(part_name) FROM (
        SELECT part_name FROM system.part_log
        WHERE database = 'test_db' AND event_type = 'DownloadPart'
        ORDER BY table, part_name
    )
    """
    Then we get response
    """
    ['all_0_1_1','all_0_0_0']
    """

  @require_version_23.3
  Scenario: Restore replica with parts from another backup that have other data
    Given we have enabled shared zookeeper for clickhouse01
    And we have enabled shared zookeeper for clickhouse02
    And we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_01 (n UInt32)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard01/test_db.parts_from_backup_03', '{replica}')
    ORDER BY n;
    INSERT INTO test_db.table_01 SELECT number FROM system.numbers LIMIT 10;
    """
    And we have created clickhouse01 clickhouse backup
    ## Block numbers start over, so a new part gets the same name with other data.
    And we have executed queries on clickhouse01
    """
    DROP TABLE test_db.table_01 SYNC;
    CREATE TABLE test_db.table_01 (n UInt32)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard01/test_db.parts_from_backup_03', '{replica}')
    ORDER BY n;
    INSERT INTO test_db.table_01 SELECT number FROM system.numbers LIMIT 100, 10;
    """
    And we have created clickhouse01 clickhouse backup
    """
    schema_only: True
    """
    When we restore clickhouse backup #0 to clickhouse02
    """
    schema_only: True
    parts_from_backup: 1
    """
    When we synchronize replica test_db.table_01 on clickhouse02
    And we execute queries on clickhouse02
    """
    SYSTEM FLUSH LOGS
    """
    Then we got same clickhouse data at clickhouse01 clickhouse02
    When we execute query on clickhouse02
    """
    SELECT min(n), count() FROM test_db.table_01 FORMAT CSV
    """
    Then we get response
    """
    100,10
    """
    When we execute query on clickhouse02
    """
    SELECT groupArray(part_name) FROM (
        SELECT part_name FROM system.part_log
        WHERE database = 'test_db' AND table = 'table_01' AND event_type = 'DownloadPart'
    )
    """
    Then we get response
    """
    ['all_0_0_0']
    """
    When we execute query on clickhouse02
    """
    SELECT groupArray(name) FROM system.detached_parts WHERE database = 'test_db'
    """
    Then we get response
    """
    ['all_0_0_0']
    """

  @require_version_23.3
  Scenario: Restore replica with parts from another backup that are broken in storage
    Given ClickHouse settings
    """
    check_query_single_value_result: 1
    """
    And we have enabled shared zookeeper for clickhouse01
    And we have enabled shared zookeeper for clickhouse02
    And we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_01 (n UInt32)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard01/test_db.parts_from_backup_04', '{replica}')
    ORDER BY n;
    SYSTEM STOP MERGES test_db.table_01;
    INSERT INTO test_db.table_01 SELECT number FROM system.numbers LIMIT 10;
    INSERT INTO test_db.table_01 SELECT number FROM system.numbers LIMIT 10, 10;
    INSERT INTO test_db.table_01 SELECT number FROM system.numbers LIMIT 20, 10;
    INSERT INTO test_db.table_01 SELECT number FROM system.numbers LIMIT 30, 10;
    """
    And we have created clickhouse01 clickhouse backup
    And we have created clickhouse01 clickhouse backup
    """
    schema_only: True
    """
    And file "data/test_db/table_01/all_0_0_0/all_0_0_0.tar" was deleted from clickhouse01 backup #1
    And file "data/test_db/table_01/all_1_1_0/all_1_1_0.tar" in clickhouse01 backup #1 is empty
    And file "data/test_db/table_01/all_2_2_0/all_2_2_0.tar" in clickhouse01 backup #1 data set to
    """
    garbage
    """
    When we restore clickhouse backup #0 to clickhouse02
    """
    schema_only: True
    parts_from_backup: 1
    """
    When we synchronize replica test_db.table_01 on clickhouse02
    And we execute queries on clickhouse02
    """
    SYSTEM FLUSH LOGS
    """
    Then we got same clickhouse data at clickhouse01 clickhouse02
    When we execute query on clickhouse02
    """
    SELECT count(), sum(n) FROM test_db.table_01 FORMAT CSV
    """
    Then we get response
    """
    40,780
    """
    When we execute query on clickhouse02
    """
    CHECK TABLE test_db.table_01
    """
    Then we get response
    """
    1
    """
    When we execute query on clickhouse02
    """
    SELECT groupArray((event_type, part_name)) FROM (
        SELECT event_type, part_name FROM system.part_log
        WHERE database = 'test_db' AND table = 'table_01'
        AND event_type IN ('NewPart', 'DownloadPart')
        ORDER BY event_type, part_name
    )
    """
    Then we get response
    """
    [('NewPart','all_3_3_0'),('DownloadPart','all_0_0_0'),('DownloadPart','all_1_1_0'),('DownloadPart','all_2_2_0')]
    """

  ## The file is put back after the backup, so the source replica stays healthy.
  @require_version_23.3
  Scenario Outline: Restore replica with parts from another backup that rotted on disk before the backup
    Given ClickHouse settings
    """
    check_query_single_value_result: 1
    """
    And we have enabled shared zookeeper for clickhouse01
    And we have enabled shared zookeeper for clickhouse02
    And we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_01 (n UInt32)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard01/test_db.parts_from_backup_05_<case>', '{replica}')
    ORDER BY n;
    SYSTEM STOP MERGES test_db.table_01;
    INSERT INTO test_db.table_01 SELECT number FROM system.numbers LIMIT 10;
    INSERT INTO test_db.table_01 SELECT number FROM system.numbers LIMIT 10, 10;
    """
    And we save and corrupt a data part file on clickhouse01
    """
    database: test_db
    table: table_01
    part: all_0_0_0
    file: <file>
    action: <action>
    """
    And we have created clickhouse01 clickhouse backup
    And we restore saved data part files
    And we have created clickhouse01 clickhouse backup
    """
    schema_only: True
    """
    When we restore clickhouse backup #0 to clickhouse02
    """
    schema_only: True
    parts_from_backup: 1
    """
    When we synchronize replica test_db.table_01 on clickhouse02
    And we execute queries on clickhouse02
    """
    SYSTEM FLUSH LOGS
    """
    Then we got same clickhouse data at clickhouse01 clickhouse02
    When we execute query on clickhouse02
    """
    SELECT count(), sum(n) FROM test_db.table_01 FORMAT CSV
    """
    Then we get response
    """
    20,190
    """
    When we execute query on clickhouse02
    """
    CHECK TABLE test_db.table_01
    """
    Then we get response
    """
    1
    """
    When we execute query on clickhouse02
    """
    SELECT groupArray((event_type, part_name)) FROM (
        SELECT event_type, part_name FROM system.part_log
        WHERE database = 'test_db' AND table = 'table_01'
        AND event_type IN ('NewPart', 'DownloadPart')
        ORDER BY event_type, part_name
    )
    """
    Then we get response
    """
    [('NewPart','all_1_1_0'),('DownloadPart','all_0_0_0')]
    """

    Examples:
      | case      | file          | action    |
      | data      | data.bin      | flip_byte |
      | count     | count.txt     | flip_byte |
      | checksums | checksums.txt | flip_byte |
      | truncated | data.bin      | truncate  |

  @require_version_23.3
  Scenario: Restore replica with parts from another backup while the source replica merges
    Given ClickHouse settings
    """
    check_query_single_value_result: 1
    """
    And we have enabled shared zookeeper for clickhouse01
    And we have enabled shared zookeeper for clickhouse02
    And we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_01 (n UInt32)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/shard01/test_db.parts_from_backup_06', '{replica}')
    ORDER BY n
    SETTINGS old_parts_lifetime = 1;
    SYSTEM STOP MERGES test_db.table_01;
    INSERT INTO test_db.table_01 SELECT number FROM system.numbers LIMIT 10;
    INSERT INTO test_db.table_01 SELECT number FROM system.numbers LIMIT 10, 10;
    INSERT INTO test_db.table_01 SELECT number FROM system.numbers LIMIT 20, 10;
    INSERT INTO test_db.table_01 SELECT number FROM system.numbers LIMIT 30, 10;
    """
    And we have created clickhouse01 clickhouse backup
    And we have created clickhouse01 clickhouse backup
    """
    schema_only: True
    """
    ## Parts are merged away and inserted once the download starts.
    When we put following info in "/tmp/load.sh" at clickhouse01
    """
    for _ in $(seq 600); do
        detached=$(clickhouse-client --host clickhouse02 -q "SELECT count() FROM system.detached_parts WHERE database = 'test_db'")
        [ "${detached:-0}" -gt 0 ] && break
        sleep 0.1
    done
    clickhouse-client -q "SYSTEM START MERGES test_db.table_01"
    for i in $(seq 4 53); do
        clickhouse-client -q "INSERT INTO test_db.table_01 SELECT number FROM system.numbers LIMIT $((i * 10)), 10"
        clickhouse-client -q "OPTIMIZE TABLE test_db.table_01 FINAL"
    done
    touch /tmp/load.done
    """
    And we execute command on clickhouse01
    """
    nohup setsid bash /tmp/load.sh > /tmp/load.log 2>&1 &
    """
    And we restore clickhouse backup #0 to clickhouse02
    """
    schema_only: True
    parts_from_backup: 1
    """
    And we execute command on clickhouse01
    """
    timeout 300 bash -c 'until [ -f /tmp/load.done ]; do sleep 1; done'
    """
    When we synchronize replica test_db.table_01 on clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02
    When we execute query on clickhouse02
    """
    SELECT count(), uniqExact(n) FROM test_db.table_01 FORMAT CSV
    """
    Then we get response
    """
    540,540
    """
    When we execute query on clickhouse02
    """
    CHECK TABLE test_db.table_01
    """
    Then we get response
    """
    1
    """

  Scenario: Restore with parts from another backup rejects wrong arguments
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_01 (n UInt32) ENGINE = MergeTree ORDER BY n;
    """
    And we have created clickhouse01 clickhouse backup
    When we try to execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf restore LAST --parts-from-backup LAST
    """
    Then we get response contains
    """
    Parts from another backup work only for restore without data
    """
    When we try to execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf restore LAST --schema-only --parts-from-backup missing
    """
    Then we get response contains
    """
    No backups with name "missing" were found.
    """
    Given we have created clickhouse01 clickhouse backup
    """
    schema_only: True
    """
    When we try to execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf restore LAST --schema-only --parts-from-backup LAST
    """
    Then we get response contains
    """
    is schema-only and has no data parts
    """
