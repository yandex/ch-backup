"""
Utilities for schema manipulation.
"""

import re

from ch_backup import logging
from ch_backup.clickhouse.ddl import CreateQuery
from ch_backup.clickhouse.models import Database, Table
from ch_backup.clickhouse.storage_schema import find_merge_tree_engine
from ch_backup.util import escape, sql_string_literal


def to_attach_query(create_query: str) -> str:
    """
    Convert CREATE table query to ATTACH one.
    """
    return CreateQuery(create_query).with_command("ATTACH").sql()


def to_create_query(create_query: str) -> str:
    """
    Convert CREATE table query to ATTACH one.
    """
    return CreateQuery(create_query).with_command("CREATE").sql()


def rewrite_table_schema(
    table: Table,
    force_non_replicated_engine: bool = False,
    override_replica_name: str = None,
    add_uuid: bool = False,
    inner_uuid: str = None,
) -> None:
    """
    Rewrite table schema.
    """
    logging.info("Rewriting schema for table {!r}.{!r}", table.database, table.name)
    if force_non_replicated_engine:
        create_statement = table.create_statement
        engine = find_merge_tree_engine(create_statement)
        if engine is not None and engine["engine"].startswith("Replicated"):
            # Default replica arguments can be omitted with or without parentheses.
            # Locate ENGINE outside strings/expressions, then strip explicit replica
            # arguments before its prefix so the original offsets remain valid.
            params = re.match(
                r"\s*\((?P<params>('[^']+', '[^']+'(,\s*|))|)",
                create_statement[engine.end() :],
            )
            if params is not None:
                start, end = params.span("params")
                start, end = engine.end() + start, engine.end() + end
                create_statement = create_statement[:start] + create_statement[end:]
            empty_args = re.match(r"\s*\(\s*\)", create_statement[engine.end() :])
            if empty_args is not None:
                create_statement = (
                    create_statement[: engine.end()]
                    + create_statement[engine.end() + empty_args.end() :]
                )
            start = engine.start("engine")
            table.create_statement = (
                create_statement[:start] + create_statement[start + len("Replicated") :]
            )
            if table.is_replicated():
                table.engine = table.engine.replace("Replicated", "")

    # ReplicaLayout validates the {replica} macro in quoted engine arguments.
    if override_replica_name:
        create_statement = table.create_statement
        match = re.search(
            r"Replicated\S{0,20}MergeTree\('[^']+', (?P<replica>\'\S+\')",
            create_statement,
        )
        if match:
            start, end = match.span("replica")
            table.create_statement = (
                f"{create_statement[:start]}{sql_string_literal(override_replica_name)}"
                f"{create_statement[end:]}"
            )

    query = CreateQuery(table.create_statement)
    if add_uuid and table.uuid:
        query = query.with_uuid_if_missing(
            table.uuid, inner_uuid=inner_uuid if table.is_view() else None
        )
    target = (
        None
        if query.is_qualified
        else f"`{escape(table.database)}`.`{escape(table.name)}`"
    )
    table.create_statement = query.sql(target=target)


def rewrite_database_schema(
    db: Database,
    db_sql: str,
    force_non_replicated_engine: bool = False,
    override_replica_name: str = None,
) -> str:
    """
    Rewrite database schema
    """
    if force_non_replicated_engine:
        db_sql = re.sub(
            r"ENGINE\s*=\s*Replicated\('[^']*'\s*,\s*'[^']*'\s*,\s*'[^']*'\s*\)",
            r"ENGINE=Atomic",
            db_sql,
        )

    # ReplicaLayout validates the {replica} macro in quoted engine arguments.
    if override_replica_name:
        match = re.search(
            r"Replicated\('[^']*'\s*,\s*'[^']*'\s*,\s*(?P<replica>'[^']*'\s*)\)", db_sql
        )
        if match:
            start, end = match.span("replica")
            db_sql = f"{db_sql[:start]}{sql_string_literal(override_replica_name)}{db_sql[end:]}"

    return re.sub(
        r"CREATE\s+DATABASE\s+_\s", f"CREATE DATABASE `{escape(db.name)}` ", db_sql
    )


def embedded_schema_db_sql(db: Database) -> str:
    """
    Returns create statement for db with embedded schema.
    """
    return f"CREATE DATABASE `{db.name}` Engine={db.engine}"
