Feature: Backup of tables with different engines and configurations

  Background:
    Given default configuration
    And a working s3
    And a working zookeeper on zookeeper01
    And a working clickhouse on clickhouse01
    And a working clickhouse on clickhouse02

  @TableEngines
  @require_version_22.7
  Scenario Outline: Create backup containing <name> table
    Given ClickHouse settings
    """
    allow_deprecated_database_ordinary: 1
    """
    Given we execute query on clickhouse01
    """
    CREATE DATABASE test_db ENGINE=Ordinary
    """
    When we put following info in "/var/lib/clickhouse/metadata/test_db/test.sql" at clickhouse01
    """
    ATTACH TABLE test (s String, n Int32) ENGINE=<engine_request>
    """
    When we execute query on clickhouse01
    """
    ATTACH TABLE test_db.test
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state    | data_count | link_count   |
      | 0   | created  | 0          | 0            |
    When we restore clickhouse backup #0 to clickhouse02
    Then clickhouse02 has same schema as clickhouse01
    Examples:
      | name        | engine_request                                                                                              |
      | ODBC        | ODBC('', 'test', 'test')                                                                                    |
      | JDBC        | JDBC('jdbc:test_driver://test:1111/?user=test_user&password=test_password', 'test', 'test')                 |
      | RabbitMQ    | RabbitMQ SETTINGS rabbitmq_host_port='test:1111', rabbitmq_exchange_name='test_name', rabbitmq_format='TSV' |
      | HDFS        | HDFS('hdfs://test:1111/test_storage', 'TSV')                                                                |
      | Kafka       | Kafka('mysql:1111', 'test', 'test_group', 'TSV')                                                            |
      | MySQL       | MySQL('mysql:1111', 'test', 'test_table', 'test_user', 'clickhouse')                                        |
      | PostgreSQL  | PostgreSQL('postgre:1111', 'test', 'test_table', 'test_user', 'clickhouse')                                 |
      | MongoDB     | MongoDB('mongo:1111', 'test', 'test_table', 'test_user', 'clickhouse')                                      |

  @unreachable_mysql_database
  Scenario: Backup and restore with an unreachable MySQL database
    Given remote databases are visible in system tables on clickhouse01
    And remote databases are visible in system tables on clickhouse02
    And we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db ENGINE = Atomic;
    CREATE TABLE test_db.local_data (n UInt64) ENGINE = MergeTree ORDER BY n;
    INSERT INTO test_db.local_data VALUES (1), (2), (3);
    CREATE TABLE test_db.local_mysql (n UInt64)
    ENGINE = MySQL('127.0.0.1:1', 'remote_db', 'remote_table', 'user', 'password');
    ATTACH DATABASE remote_mysql ENGINE = MySQL('127.0.0.1:1', 'remote_db', 'user', 'password');
    """
    When we create clickhouse01 clickhouse backup
    And we restore clickhouse backup #0 to clickhouse02
    And we execute query on clickhouse02
    """
    SELECT n FROM test_db.local_data ORDER BY n
    """
    Then we get response
    """
    1
    2
    3
    """
    When we execute query on clickhouse02
    """
    SELECT engine FROM system.tables WHERE database = 'test_db' AND name = 'local_mysql'
    """
    Then we get response
    """
    MySQL
    """
    When we execute query on clickhouse02
    """
    SELECT engine FROM system.databases WHERE name = 'remote_mysql'
    """
    Then we get response
    """
    MySQL
    """
    When we try to execute command on clickhouse02
    """
    clickhouse-client --query 'SHOW TABLES FROM remote_mysql'
    """
    Then we get response contains
    """
    Connections to mysql failed
    """
    When we try to execute command on clickhouse02
    """
    clickhouse-client --query 'SELECT * FROM test_db.local_mysql'
    """
    Then we get response contains
    """
    Connections to mysql failed
    """

  @S3
  Scenario: Create backup containing s3 tables
    Given we execute query on clickhouse01
    """
    CREATE DATABASE test_db
    """
    When we execute query on clickhouse01
    """
    CREATE TABLE test_db.s3_test_table (s String, n Int32)
    ENGINE = S3('{{conf['s3']['endpoint']}}/ch-backup/s3_test_table.tsv', '{{conf['s3']['access_key_id']}}', '{{conf['s3']['access_secret_key']}}', 'TSV');
    """
    When we execute queries on clickhouse01
    """
    INSERT INTO test_db.s3_test_table VALUES ('one', 1);
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state    | data_count | link_count   |
      | 0   | created  | 0          | 0            |
    When we restore clickhouse backup #0 to clickhouse02
    Then clickhouse02 has same schema as clickhouse01
    And we got same clickhouse data at clickhouse01 clickhouse02

  @merge_tree
  Scenario: Create backup containing merge tree table with old style configuration
    Given ClickHouse settings
    """
    {% if ch_version_ge('22.7') %}
    allow_deprecated_syntax_for_merge_tree: 1
    {% endif %}
    """
    And we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;

    CREATE TABLE test_db.table_01 (date Date, n Int32)
    ENGINE = MergeTree(date, date, 8192);
    INSERT INTO test_db.table_01 SELECT today(), number FROM system.numbers LIMIT 1000;
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state    | data_count | link_count   |
      | 0   | created  | 1          | 0            |
    When we restore clickhouse backup #0 to clickhouse02
    Then clickhouse02 has same schema as clickhouse01
    And we got same clickhouse data at clickhouse01 clickhouse02

  @merge_tree
  Scenario: Backup and restore legacy MergeTree parts with and without mutations
    Given ClickHouse settings
    """
    {% if ch_version_ge('22.7') %}
    allow_deprecated_syntax_for_merge_tree: 1
    {% endif %}
    """
    And we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table_01 (date Date, n Int32)
    ENGINE = MergeTree(date, date, 8192);
    INSERT INTO test_db.table_01 VALUES ('2023-01-01', 1), ('2023-01-22', 2);
    ALTER TABLE test_db.table_01 UPDATE n = n + 10 WHERE 1 SETTINGS mutations_sync = 1;
    INSERT INTO test_db.table_01 VALUES ('2023-02-01', 3), ('2023-02-22', 4);
    """
    When we execute query on clickhouse01
    """
    -- Legacy names have 5 fields; mutations add a sixth field.
    SELECT arraySort(groupArray(length(splitByChar('_', name))))
    FROM system.parts
    WHERE database = 'test_db' AND table = 'table_01' AND active
    """
    Then we get response
    """
    [5, 6]
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 2          | 0          |
    When we restore clickhouse backup #0 to clickhouse02
    Then clickhouse02 has same schema as clickhouse01
    And we got same clickhouse data at clickhouse01 clickhouse02

  @merge_tree
  Scenario: Create backup containing merge tree tables with new style configuration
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
    Then clickhouse02 has same schema as clickhouse01
    And we got same clickhouse data at clickhouse01 clickhouse02

  @merge_tree @require_version_26.8
  Scenario: Back up, check and restore local Full and Packed parts after native RESTORE DATABASE from S3
    Given we have executed queries on clickhouse01
    """
    {% set backup %}S3('{{ conf.s3.endpoint }}/{{ conf.s3.bucket }}/native-mixed', '{{ conf.s3.access_key_id }}', '{{ conf.s3.access_secret_key }}'){% endset %}
    CREATE DATABASE test_db;
    CREATE TABLE test_db.mixed (p UInt8, n UInt8)
    ENGINE = MergeTree PARTITION BY p ORDER BY n
    SETTINGS storage_policy = 's3', min_rows_for_full_part_storage = 3;
    INSERT INTO test_db.mixed VALUES (1, 10);
    ALTER TABLE test_db.mixed RESET SETTING min_rows_for_full_part_storage;
    BACKUP DATABASE test_db TO {{ backup }};
    DROP DATABASE test_db SYNC;
    RESTORE DATABASE test_db FROM {{ backup }} SETTINGS storage_policy = 'default';
    INSERT INTO test_db.mixed VALUES (2, 20), (2, 21);
    """
    Then clickhouse01 has local Packed and Full parts in test_db.mixed
    When we create clickhouse01 clickhouse backup
    And we execute command on clickhouse01
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf check --all --deep
    """
    And we restore clickhouse backup #0 to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02
    And clickhouse02 has local Packed and Full parts in test_db.mixed

  @merge_tree
  Scenario: Create backup containing merge tree table with implicit structure
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;

    CREATE TABLE test_db.table_01
    ENGINE = MergeTree() PARTITION BY n % 10 ORDER BY n
    AS SELECT number "n", toString(number) "s" FROM system.numbers LIMIT 1000;
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state    | data_count | link_count   |
      | 0   | created  | 10         | 0            |
    When we restore clickhouse backup #0 to clickhouse02
    Then clickhouse02 has same schema as clickhouse01
    And we got same clickhouse data at clickhouse01 clickhouse02

  @log
  Scenario: Create backup containing tables with log table engine family
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;

    CREATE TABLE test_db.table_01 (n Int32, s String) ENGINE = TinyLog;
    INSERT INTO test_db.table_01 SELECT number, toString(number) FROM system.numbers LIMIT 1000;

    CREATE TABLE test_db.table_02 (n Int32, s String) ENGINE = Log;
    INSERT INTO test_db.table_02 SELECT number, toString(number) FROM system.numbers LIMIT 1000;

    CREATE TABLE test_db.table_03 (n Int32, s String) ENGINE = StripeLog;
    INSERT INTO test_db.table_03 SELECT number, toString(number) FROM system.numbers LIMIT 1000;
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state    | data_count | link_count   |
      | 0   | created  | 0          | 0            |
    When we restore clickhouse backup #0 to clickhouse02
    Then clickhouse02 has same schema as clickhouse01
    But on clickhouse02 tables are empty

  @distributed
  Scenario: Create backup containing distributed tables
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;

    CREATE TABLE test_db.table_01 (n Int32, s String)
    ENGINE = MergeTree() PARTITION BY n % 10 ORDER BY n;
    INSERT INTO test_db.table_01 SELECT number, toString(number) FROM system.numbers LIMIT 1000;

    CREATE TABLE test_db.dtable_with_default_cluster AS test_db.table_01
    ENGINE = Distributed('default', 'test_db', 'table_01', n);

    CREATE TABLE test_db.dtable_with_clickhouse01_cluster AS test_db.table_01
    ENGINE = Distributed('clickhouse01', 'test_db', 'table_01', n);
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state    | data_count | link_count   |
      | 0   | created  | 10         | 0            |
    When we restore clickhouse backup #0 to clickhouse02
    Then clickhouse02 has same schema as clickhouse01
    And we got same clickhouse data at clickhouse01 clickhouse02

  @view
  @require_version_23.3
  @require_version_less_than_25.11
  Scenario: Create backup containing views
    Given ClickHouse settings
    """
    allow_experimental_live_view: 1
    """
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE DATABASE test_db2;

    CREATE TABLE test_db.table_01 (n Int32, s String)
    ENGINE = MergeTree() PARTITION BY n % 10 ORDER BY n;
    INSERT INTO test_db.table_01 SELECT number, toString(number) FROM system.numbers LIMIT 1000;

    CREATE TABLE test_db2.table_02 (n Int32, n2 Int32)
    ENGINE = MergeTree() PARTITION BY n % 10 ORDER BY n;
    INSERT INTO test_db2.table_02 SELECT number, number * number FROM system.numbers LIMIT 1000;

    CREATE VIEW test_db.view_on_single_table
    AS SELECT n, n * n AS "n2"
    FROM test_db.table_01;

    CREATE VIEW test_db2.view_on_multiple_tables
    AS SELECT n, n2, s
    FROM (
        SELECT n, s
        FROM test_db.table_01
    ) subquery1
    ALL LEFT JOIN (
        SELECT n, n2
        FROM test_db2.table_02
    ) subquery2
    USING n;

    CREATE LIVE VIEW test_db.live_view
    AS SELECT n, n * n AS "n2"
    FROM test_db.table_01;

    CREATE VIEW test_db.parametrized_view
    AS WITH {a:UInt32} AS a, {b:UInt32} AS b
    SELECT a + b
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state    | data_count | link_count   |
      | 0   | created  | 20         | 0            |
    When we restore clickhouse backup #0 to clickhouse02
    Then clickhouse02 has same schema as clickhouse01
    And we got same clickhouse data at clickhouse01 clickhouse02

  @view
  @require_version_25.11
  Scenario: Create backup containing views
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE DATABASE test_db2;

    CREATE TABLE test_db.table_01 (n Int32, s String)
    ENGINE = MergeTree() PARTITION BY n % 10 ORDER BY n;
    INSERT INTO test_db.table_01 SELECT number, toString(number) FROM system.numbers LIMIT 1000;

    CREATE TABLE test_db2.table_02 (n Int32, n2 Int32)
    ENGINE = MergeTree() PARTITION BY n % 10 ORDER BY n;
    INSERT INTO test_db2.table_02 SELECT number, number * number FROM system.numbers LIMIT 1000;

    CREATE VIEW test_db.view_on_single_table
    AS SELECT n, n * n AS "n2"
    FROM test_db.table_01;

    CREATE VIEW test_db2.view_on_multiple_tables
    AS SELECT n, n2, s
    FROM (
        SELECT n, s
        FROM test_db.table_01
    ) subquery1
    ALL LEFT JOIN (
        SELECT n, n2
        FROM test_db2.table_02
    ) subquery2
    USING n;

    CREATE VIEW test_db.parametrized_view
    AS WITH {a:UInt32} AS a, {b:UInt32} AS b
    SELECT a + b
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state    | data_count | link_count   |
      | 0   | created  | 20         | 0            |
    When we restore clickhouse backup #0 to clickhouse02
    Then clickhouse02 has same schema as clickhouse01
    And we got same clickhouse data at clickhouse01 clickhouse02

  @view
  Scenario: Create backup containing materialized view with implicit backend table
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE `test-db`;
    CREATE TABLE `test-db`.table_01 (n Int32, s String)
    ENGINE = MergeTree() PARTITION BY n % 10 ORDER BY n;

    CREATE MATERIALIZED VIEW `test-db`.mview_01
    ENGINE = MergeTree() PARTITION BY n % 10 ORDER BY n
    AS SELECT n, n * n AS "n2"
    FROM `test-db`.table_01;

    INSERT INTO `test-db`.table_01 SELECT number, toString(number) FROM system.numbers LIMIT 1000;
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state    | data_count | link_count   |
      | 0   | created  | 20         | 0            |
    When we restore clickhouse backup #0 to clickhouse02
    Then clickhouse02 has same schema as clickhouse01
    And we got same clickhouse data at clickhouse01 clickhouse02

  @view
  Scenario: Create backup containing materialized view with explicit backend table
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;

    CREATE TABLE test_db.table_01 (n Int32, s String)
    ENGINE = MergeTree() PARTITION BY n % 10 ORDER BY n;

    CREATE TABLE test_db.mview_backend_01 (n Int32, n2 Int64)
    ENGINE = MergeTree() PARTITION BY n % 10 ORDER BY n;

    CREATE MATERIALIZED VIEW test_db.mview_01 TO test_db.mview_backend_01
    AS SELECT n, n * n AS "n2"
    FROM test_db.table_01;

    INSERT INTO test_db.table_01 SELECT number, toString(number) FROM system.numbers LIMIT 1000;
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state    | data_count | link_count   |
      | 0   | created  | 20         | 0            |
    When we restore clickhouse backup #0 to clickhouse02
    Then clickhouse02 has same schema as clickhouse01
    And we got same clickhouse data at clickhouse01 clickhouse02

  @view
  Scenario: Create backup containing materialized views and broken view dependencies
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;

    -- Source table that will be selected by materialized views
    CREATE TABLE test_db.table_01 (n Int32, s String)
    ENGINE MergeTree PARTITION BY n % 10 ORDER BY n;

    -- Materialized view with implicit backend table
    CREATE MATERIALIZED VIEW test_db.mview_01
    ENGINE MergeTree PARTITION BY n % 10 ORDER BY n
    AS SELECT n, n * n AS "n2" FROM test_db.table_01;

    -- Materialized view with explicit backend table
    CREATE TABLE test_db.mview_02_backend (n Int32, n2 Int64)
    ENGINE MergeTree PARTITION BY n % 10 ORDER BY n;

    CREATE MATERIALIZED VIEW test_db.mview_02 TO test_db.mview_02_backend
    AS SELECT n, n * n AS "n2" FROM test_db.table_01;

    -- Insert test data to the source table
    INSERT INTO test_db.table_01 SELECT number, toString(number) FROM system.numbers LIMIT 1000;

    -- Drop source table and break dependencies across tables and views
    DROP TABLE test_db.table_01;
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state    | data_count | link_count   |
      | 0   | created  | 20         | 0            |
    When we restore clickhouse backup #0 to clickhouse02
    Then clickhouse02 has same schema as clickhouse01
    And we got same clickhouse data at clickhouse01 clickhouse02

  @require_version_23.12
  @view
  Scenario: Create backup containing refreshable materialized views
    Given ClickHouse settings
    """
    allow_experimental_refreshable_materialized_view: 1
    """
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;

    CREATE TABLE test_db.table_01 (n Int32, s String)
    ENGINE = MergeTree() PARTITION BY n % 10 ORDER BY n;

    INSERT INTO test_db.table_01 SELECT number, toString(number) FROM system.numbers LIMIT 1000;

    CREATE TABLE test_db.mview_backend_01 (n Int32, n2 Int64)
    ENGINE = MergeTree() PARTITION BY n % 10 ORDER BY n;

    CREATE MATERIALIZED VIEW test_db.mview_01
    REFRESH EVERY 1 HOUR TO test_db.mview_backend_01
    AS SELECT n, n * n AS "n2"
    FROM test_db.table_01;

    SYSTEM REFRESH VIEW test_db.mview_01;
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state    | data_count | link_count   |
      | 0   | created  | 20         | 0            |
    When we restore clickhouse backup #0 to clickhouse02
    When we execute queries on clickhouse02
    """
    SYSTEM FLUSH LOGS;
    """
    When we execute query on clickhouse02
    """
    SELECT countIf(query LIKE 'SYSTEM START VIEW %') = 1
      AND minIf(query_start_time_microseconds, query LIKE 'ATTACH MATERIALIZED VIEW%')
        > maxIf(query_start_time_microseconds, query LIKE 'ALTER TABLE%ATTACH PART%')
      AND minIf(query_start_time_microseconds, query LIKE 'SYSTEM START VIEW %')
        > maxIf(query_start_time_microseconds, query LIKE 'ATTACH MATERIALIZED VIEW%')
    FROM system.query_log
    WHERE type = 'QueryFinish'
    """
    Then we get response
    """
    1
    """
    Then clickhouse02 has same schema as clickhouse01
    And we got same clickhouse data at clickhouse01 clickhouse02

  @view @require_version_26.12
  Scenario: Restoring a refreshable materialized view on S3 twice preserves its rows
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;
    CREATE TABLE test_db.src ENGINE = MergeTree ORDER BY number AS SELECT number FROM numbers(100);
    CREATE MATERIALIZED VIEW test_db.mv REFRESH EVERY 100 YEAR
    ENGINE = MergeTree ORDER BY number SETTINGS storage_policy = 's3'
    EMPTY AS SELECT number FROM test_db.src;
    SYSTEM REFRESH VIEW test_db.mv;
    SYSTEM WAIT VIEW test_db.mv;
    TRUNCATE TABLE test_db.src;
    """
    When we create clickhouse01 clickhouse backup
    """
    copy_cloud_storage_data: true
    """
    And we restore clickhouse backup #0 to clickhouse02
    Then we got same clickhouse data at clickhouse01 clickhouse02
    When we restore clickhouse backup #0 to clickhouse02
    And we execute query on clickhouse02
    """
    SELECT count() FROM test_db.mv
    """
    Then we get response
    """
    100
    """

  @rocksdb
  Scenario: Create backup containing tables with EmbeddedRocksDB engine
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;

    CREATE TABLE test_db.table_01 (key String, value UInt32) ENGINE = EmbeddedRocksDB PRIMARY KEY key
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state    | data_count | link_count   |
      | 0   | created  | 0          | 0            |
    When we restore clickhouse backup #0 to clickhouse02
    Then clickhouse02 has same schema as clickhouse01
    But on clickhouse02 tables are empty

  @rabbitmq
  Scenario: Create backup containing tables with RabbitMQ engine
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;

    ATTACH TABLE test_db.rabbitmq_table UUID 'b21b194c-2473-4a7d-b79a-4b2e84c20f72' (`json` String)
    ENGINE = RabbitMQ
    SETTINGS rabbitmq_host_port = 'rabbitmq_host:5672', rabbitmq_exchange_name = 'test_exchange',
             rabbitmq_format = 'TSV', rabbitmq_exchange_type = 'topic', rabbitmq_flush_interval_ms = 5000,
             rabbitmq_persistent = 1;
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state    | data_count | link_count   |
      | 0   | created  | 0          | 0            |
    When we restore clickhouse backup #0 to clickhouse02
    Then clickhouse02 has same schema as clickhouse01

  @merge_tree
  Scenario: Create backup containing merge tree tables with projections
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db;

    CREATE TABLE test_db.table_01 (date Date, n Int32)
    ENGINE = MergeTree() PARTITION BY date ORDER BY date;
    INSERT INTO test_db.table_01 SELECT today(), number FROM system.numbers LIMIT 1000;

    ALTER TABLE test_db.table_01 ADD PROJECTION test_proj (SELECT n, count() GROUP BY n);
    ALTER TABLE test_db.table_01 MATERIALIZE PROJECTION test_proj;
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 1          | 0          |
    When we restore clickhouse backup #0 to clickhouse02
    Then clickhouse02 has same schema as clickhouse01
    And we got same clickhouse data at clickhouse01 clickhouse02

  @storage_proxy
  Scenario Outline: Backup and restore unreachable source with <loading> tables
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE test_db ENGINE = Atomic <settings>;
    CREATE TABLE test_db.table_01 (date Date, n Int32) AS url('http://127.0.0.1:12345/', CSV);
    CREATE TABLE test_db.table_02 (n Int32) ENGINE = MergeTree ORDER BY n;
    INSERT INTO test_db.table_02 VALUES (1), (2), (3);
    DETACH DATABASE test_db;
    ATTACH DATABASE test_db;
    """
    When we create clickhouse01 clickhouse backup
    Then we got the following backups on clickhouse01
      | num | state   | data_count | link_count |
      | 0   | created | 1          | 0          |
    When we restore clickhouse backup #0 to clickhouse02
    Then clickhouse02 has same schema as clickhouse01

    When we execute query on clickhouse02
    """
    SELECT n FROM test_db.table_02 ORDER BY n
    """
    Then we get response
    """
    1
    2
    3
    """

    Examples:
      | loading | settings |
      | eager   |          |

    @require_version_26.2
    Examples:
      | loading | settings                      |
      | lazy    | SETTINGS lazy_load_tables=1   |

  Scenario: Restore quoted identifiers and invoke a parameterized view
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE `db\\name\`1`;
    CREATE TABLE `db\\name\`1`.`table\\name\`2` (n UInt32) ENGINE = MergeTree ORDER BY n;
    INSERT INTO `db\\name\`1`.`table\\name\`2` VALUES (41);
    CREATE VIEW `db\\name\`1`.`view\\name\`3` AS
      SELECT n + {db_name:UInt32} AS result FROM `db\\name\`1`.`table\\name\`2`;
    """
    When we create clickhouse01 clickhouse backup
    And we restore clickhouse backup #0 to clickhouse02
    And we execute query on clickhouse02
    """
    SELECT result FROM `db\\name\`1`.`view\\name\`3`(db_name=1)
    """
    Then we get response
    """
    42
    """

  Scenario Outline: A failed view restore preserves a previously restored MergeTree row
    Given we have executed queries on clickhouse01
    """
    CREATE DATABASE restore_db;
    CREATE TABLE restore_db.saved (n UInt32) ENGINE = MergeTree ORDER BY n;
    INSERT INTO restore_db.saved VALUES (731);
    CREATE VIEW restore_db.v AS SELECT n FROM restore_db.saved;
    """
    When we create clickhouse01 clickhouse backup
    And we restore clickhouse backup #0 to clickhouse02
    """
    table_included_patterns: restore_db.saved
    """
    Given ch-backup configuration on clickhouse02
    """
    clickhouse:
        settings:
            log_queries: 1
            allow_ddl: 0
            log_comment: failed_view_restore
    """
    When we try to execute command on clickhouse02
    """
    ch-backup -c /etc/yandex/ch-backup/ch-backup.conf restore LAST --schema --table-included-patterns restore_db.v <flag>
    """
    When we execute query on clickhouse02
    """
    SYSTEM FLUSH LOGS
    """
    And we execute query on clickhouse02
    """
    SELECT (SELECT n FROM restore_db.saved),
           countIf(startsWith(query, 'CREATE VIEW') AND exception_code = 392) > 0,
           countIf(startsWith(query, 'DROP TABLE'))
    FROM system.query_log WHERE log_comment = 'failed_view_restore'
    """
    Then we get response
    """
    731	1	0
    """

    Examples:
      | flag         |
      |              |
      | --keep-going |
