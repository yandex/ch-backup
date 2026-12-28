"""
Utilities for schema manipulation.
"""

import re
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Literal

from ch_backup import logging
from ch_backup.clickhouse.ddl import (
    SQL_QUOTED_OR_COMMENT,
    ddl_target,
    replace_ddl_target,
)
from ch_backup.clickhouse.models import Database, Table
from ch_backup.clickhouse.storage_schema import find_merge_tree_engine, top_level_sql
from ch_backup.exceptions import ClickhouseBackupError
from ch_backup.util import compare_schema, escape, sql_string_literal


@dataclass(frozen=True)
class CreateQuery:
    """A saved CREATE or ATTACH header and the SQL that follows its target."""

    _header: str
    body: str
    is_qualified: bool

    @classmethod
    def parse(cls, statement: str) -> "CreateQuery":
        """Split the saved SQL immediately after the object name."""
        name = ddl_target(statement)
        return cls(
            statement[: name.end()],
            statement[name.end() :],
            name["database"] is not None,
        )

    def with_command(self, command: Literal["CREATE", "ATTACH"]) -> "CreateQuery":
        """Change the leading CREATE or ATTACH keyword."""
        return replace(self, _header=re.sub(r"\S+", command, self._header, count=1))

    def with_uuid_if_missing(
        self, uuid: str, *, inner_uuid: str | None = None
    ) -> "CreateQuery":
        """Add missing UUID clauses. An existing object UUID can follow the column list."""
        surface = (
            top_level_sql(self.body)
            if "UUID" in self.body.upper() or inner_uuid
            else self.body
        )
        if re.match(r"\s*UUID\b", surface, re.IGNORECASE):
            return self
        clause = " UUID " + sql_string_literal(uuid)
        if inner_uuid and not re.match(r"\s*TO\b", surface, re.IGNORECASE):
            clause += " TO INNER UUID " + sql_string_literal(inner_uuid)
        return replace(self, body=clause + self.body)

    def sql(self, *, target: str | None = None, body: str | None = None) -> str:
        """Render the statement with optional replacements for the target and body."""
        header = (
            self._header if target is None else replace_ddl_target(self._header, target)
        )
        return header + (self.body if body is None else body)


def _view_header(table: Table, body: str, inner: Table | None) -> re.Match[str]:
    """Check visible UUIDs against the backup even when SHOW CREATE hides them."""
    header = re.match(
        r"(?:\s*UUID\s+'([^']+)')?(?:(\s*REFRESH\b.*?\bAPPEND)?\s*TO\s+INNER\s+UUID\s+'([^']+)')?",
        body,
        re.I | re.S,
    )
    assert header
    if header[1] not in (None, table.uuid) or (
        inner
        and (inner.uuid or inner.create_statement)
        and header[3] not in (None, inner.uuid)
    ):
        raise ClickhouseBackupError(f"Inconsistent UUIDs for {table.qualified_name}")
    return header


def view_target(query: CreateQuery, db: Database) -> tuple[str, bool]:
    """Identify views with their own storage and check REFRESH support on 26.12."""
    body = top_level_sql(query.body).upper()
    prefix, *target = re.split(
        r"(?<!\S)(TO\s+INNER\s+UUID|TO|ENGINE|AS)\b(?!\.)", body, maxsplit=1
    )
    external = bool(target and target[0] == "TO")
    words = prefix.split()
    if not external and "REFRESH" in words:
        if target and target[0].startswith("TO") and "APPEND" not in words:
            raise ClickhouseBackupError(
                "REFRESH without APPEND cannot use TO INNER UUID"
            )
        if "INCREMENTAL" in words:
            raise ClickhouseBackupError("Missing incremental refresh cursor in backup")
        engine = find_merge_tree_engine(query.body)
        if (
            db.engine != "Atomic"
            or not engine
            or engine["engine"].startswith(("Replicated", "Shared"))
        ):
            raise ClickhouseBackupError(
                "REFRESH requires a local MergeTree in an Atomic database"
            )
    return prefix, external


def bind_inner_table(view: Table, inner: Table | None, db: Database) -> None:
    """Validate the saved pair before CREATE and let the view own its inner table."""
    if not view.create_statement:
        if inner:
            inner.create_statement = ""
        return
    query = CreateQuery.parse(view.create_statement)
    prefix, external = view_target(query, db)
    words = prefix.split()
    view.is_refreshable = "REFRESH" in words
    if external:
        return
    if view.is_refreshable and (not inner or not inner.is_merge_tree()):
        raise ClickhouseBackupError(
            f"Missing MergeTree inner table for {view.qualified_name}"
        )
    if inner and not inner.create_statement:
        view.create_statement = ""
        return
    header = _view_header(view, query.body, inner)
    if not inner:
        logging.warning(
            "No inner table selected for {}; restoring schema only", view.qualified_name
        )
        inner = Table.make_dummy(
            db.name, Table.inner_name(view.name, view.uuid), header[3]
        )
    view.inner_table = inner
    inner.inner_of = view.key
    inner.dynamic_uuid = view.is_refreshable and "APPEND" not in words
    if not header[3] and inner.uuid and not inner.dynamic_uuid:
        pos = len(prefix.rstrip()) if view.is_refreshable else header.end()
        clause = " TO INNER UUID " + sql_string_literal(inner.uuid)
        view.create_statement = query.sql(
            body=query.body[:pos] + clause + query.body[pos:]
        )


def same_table_schema(
    current: Table, saved: Table, data_path: str | None = None
) -> bool:
    """Compare MV pairs, reading the ATTACH statement for a detached view."""
    if not (saved.inner_table or saved.inner_of):
        return compare_schema(current.create_statement, saved.create_statement)

    def tokens(table: Table, ddl: str) -> list[str]:
        """Ignore only hidden UUIDs and formatting outside quoted values."""
        body = CreateQuery.parse(ddl).body
        header = _view_header(table, body, saved.inner_table)
        return re.findall(
            rf"{SQL_QUOTED_OR_COMMENT.pattern}|\w+|\S",
            (header[2] or "") + body[header.end() :],
            re.S,
        )

    if current.key != saved.key or (
        not saved.dynamic_uuid and current.uuid != saved.uuid
    ):
        return False
    if current.engine == saved.engine:
        ddl = current.create_statement
    elif saved.inner_table and not current.engine and data_path is not None:
        try:
            ddl = Path(data_path, current.metadata_path).read_text(
                "utf-8", errors="surrogateescape"
            )
        except OSError:
            return False
        if not ddl.lstrip().startswith("ATTACH MATERIALIZED VIEW "):
            return False
    else:
        return False
    return bool(ddl) and tokens(current, ddl) == tokens(saved, saved.create_statement)


def to_attach_query(create_query: str) -> str:
    """
    Convert CREATE table query to ATTACH one.
    """
    return CreateQuery.parse(create_query).with_command("ATTACH").sql()


def to_create_query(create_query: str) -> str:
    """
    Convert an ATTACH query to CREATE.
    """
    return CreateQuery.parse(create_query).with_command("CREATE").sql()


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
    query = CreateQuery.parse(table.create_statement)
    if table.dynamic_uuid:
        query = replace(
            query, body=query.body[_view_header(table, query.body, None).end() :]
        )
        table.uuid = None
    elif add_uuid and table.uuid:
        query = query.with_uuid_if_missing(
            table.uuid, inner_uuid=inner_uuid if table.is_view() else None
        )
    body = query.body
    if force_non_replicated_engine:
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
            body = body[:start] + body[start + len("Replicated") :]
            if table.is_replicated():
                table.engine = table.engine.replace("Replicated", "")

    # ReplicaLayout validates the {replica} macro in quoted engine arguments.
    if override_replica_name:
        match = re.search(
            r"Replicated\S{0,20}MergeTree\('[^']+', (?P<replica>\'\S+\')",
            body,
        )
        if match:
            start, end = match.span("replica")
            body = (
                f"{body[:start]}{sql_string_literal(override_replica_name)}"
                f"{body[end:]}"
            )

    target = None if query.is_qualified else table.qualified_name
    table.create_statement = query.sql(target=target, body=body)


def rewrite_database_schema(
    db: Database,
    db_sql: str,
    force_non_replicated_engine: bool = False,
    override_replica_name: str = None,
) -> str:
    """
    Rewrite database schema
    """
    query = CreateQuery.parse(db_sql)
    body = query.body
    if force_non_replicated_engine:
        body = re.sub(
            r"ENGINE\s*=\s*Replicated\('[^']*'\s*,\s*'[^']*'\s*,\s*'[^']*'\s*\)",
            r"ENGINE=Atomic",
            body,
        )

    # ReplicaLayout validates the {replica} macro in quoted engine arguments.
    if override_replica_name:
        match = re.search(
            r"Replicated\('[^']*'\s*,\s*'[^']*'\s*,\s*(?P<replica>'[^']*'\s*)\)",
            body,
        )
        if match:
            start, end = match.span("replica")
            body = (
                f"{body[:start]}{sql_string_literal(override_replica_name)}{body[end:]}"
            )

    return query.sql(target=f"`{escape(db.name)}`", body=body)


def embedded_schema_db_sql(db: Database) -> str:
    """
    Returns create statement for db with embedded schema.
    """
    return f"CREATE DATABASE `{escape(db.name)}` Engine={db.engine}"
