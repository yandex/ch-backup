@restore_journal
Feature: Resume a committed ClickHouse ATTACH after a lost response

  Scenario Outline: Resume after <first_fault> with query_log <mode>
    Given default configuration
    And a working s3
    And a working zookeeper on zookeeper01
    And a working clickhouse on clickhouse01
    And a working clickhouse on clickhouse02
    And ch-backup configuration on clickhouse02
    """
    clickhouse:
      settings:
        log_queries: 0
        log_comment: journal_attach
    """
    When we execute queries on clickhouse01
    """
    CREATE DATABASE journal;
    CREATE TABLE journal.events (n UInt64) ENGINE=MergeTree ORDER BY n;
    INSERT INTO journal.events SELECT number FROM numbers(100);
    """
    And we create clickhouse01 clickhouse backup
    """
    name: lost_attach
    tables: [journal.events]
    """
    And we run restore with ATTACH response fault <first_fault> on clickhouse02
    """
    -c /etc/yandex/ch-backup/ch-backup.conf restore lost_attach
    """
    Then command exits with code <first_exit>
    And part "all_1_1_0" of journal.events has restore state "attaching" on clickhouse02
    When we execute query on clickhouse02
    """
    SYSTEM FLUSH LOGS
    """
    And we run restore with ATTACH response fault <mode> on clickhouse02
    """
    -c /etc/yandex/ch-backup/ch-backup.conf restore lost_attach --keep-going
    """
    Then command exits with code <exit_code>
    And part "all_1_1_0" of journal.events has restore state "<state>" on clickhouse02
    When we execute query on clickhouse02
    """
    SELECT count(), uniqExact(n), sum(n) FROM journal.events FORMAT CSV
    """
    Then we get response
    """
    <expected_rows>
    """
    When we execute query on clickhouse02
    """
    SYSTEM FLUSH LOGS
    """
    And we execute query on clickhouse02
    """
    SELECT countIf(type IN ('QueryStart', 'ExceptionBeforeStart')), max(exception_code)
    FROM system.query_log WHERE log_comment='journal_attach'
      AND startsWith(query,'ALTER TABLE') AND position(query,'ATTACH PART ')>0 FORMAT CSV
    """
    Then we get response
    """
    1,<exception_code>
    """

    Examples:
      | first_fault  | first_exit | mode    | exit_code | state     | expected_rows | exception_code |
      | interrupt    | 86         | online  | 0         | restored  | 100,100,4950  | 0              |
      | interrupt    | 86         | offline | 1         | attaching | 100,100,4950  | 0              |
      | server_error | 1          | online  | 1         | attaching | 0,0,0         | 164            |
