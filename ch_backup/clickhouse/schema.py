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
    return re.sub("^CREATE", "ATTACH", create_query)


def to_create_query(create_query: str) -> str:
    """
    Convert CREATE table query to ATTACH one.
    """
    return re.sub("^ATTACH", "CREATE", create_query)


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
    query = table.restore_schema
    if force_non_replicated_engine:
        body = query.body
        engine = find_merge_tree_engine(body)
        if engine is not None and engine["engine"].startswith("Replicated"):
            # Default replica arguments can be omitted with or without parentheses.
            # Locate ENGINE outside strings/expressions, then strip explicit replica
            # arguments before its prefix so the original offsets remain valid.
            params = re.match(
                r"\s*\((?P<params>('[^']+', '[^']+'(,\s*|))|)",
                body[engine.end() :],
            )
            if params is not None:
                start, end = params.span("params")
                start, end = engine.end() + start, engine.end() + end
                body = body[:start] + body[end:]
            empty_args = re.match(r"\s*\(\s*\)", body[engine.end() :])
            if empty_args is not None:
                body = body[: engine.end()] + body[engine.end() + empty_args.end() :]
            start = engine.start("engine")
            query.body = body[:start] + body[start + len("Replicated") :]
            if table.is_replicated():
                table.engine = table.engine.replace("Replicated", "")

    # ReplicaLayout validates the {replica} macro in quoted engine arguments.
    if override_replica_name:
        body = query.body
        match = re.search(
            r"Replicated\S{0,20}MergeTree\('[^']+', (?P<replica>\'\S+\')",
            body,
        )
        if match:
            start, end = match.span("replica")
            query.body = (
                f"{body[:start]}{sql_string_literal(override_replica_name)}"
                f"{body[end:]}"
            )

    if add_uuid and not re.search(r"UUID '\w{8}-\w{4}-\w{4}-\w{4}-\w{12}'", query.body):
        uuid_clause = f" UUID '{table.uuid}'"
        if table.is_view() and inner_uuid:
            uuid_clause += f" TO INNER UUID '{inner_uuid}'"
        query.body = uuid_clause + query.body


def rewrite_database_schema(
    db: Database,
    db_sql: str,
    force_non_replicated_engine: bool = False,
    override_replica_name: str = None,
) -> CreateQuery:
    """
    Rewrite database schema
    """
    query = CreateQuery.parse(db_sql, unqualified_target=f"`{escape(db.name)}`")
    if force_non_replicated_engine:
        query.body = re.sub(
            r"ENGINE\s*=\s*Replicated\('[^']*'\s*,\s*'[^']*'\s*,\s*'[^']*'\s*\)",
            r"ENGINE=Atomic",
            query.body,
        )

    # ReplicaLayout validates the {replica} macro in quoted engine arguments.
    if override_replica_name:
        match = re.search(
            r"Replicated\('[^']*'\s*,\s*'[^']*'\s*,\s*(?P<replica>'[^']*'\s*)\)",
            query.body,
        )
        if match:
            start, end = match.span("replica")
            query.body = f"{query.body[:start]}{sql_string_literal(override_replica_name)}{query.body[end:]}"

    return query


def embedded_schema_db_sql(db: Database) -> str:
    """
    Returns create statement for db with embedded schema.
    """
    return f"CREATE DATABASE `{escape(db.name)}` Engine={db.engine}"
