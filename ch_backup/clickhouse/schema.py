"""
Utilities for schema manipulation.
"""

import re
from dataclasses import dataclass, replace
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
        r"(?:\s*UUID\s+'([^']+)')?(?:\s*TO\s+INNER\s+UUID\s+'([^']+)')?", body, re.I
    )
    assert header
    if header[1] not in (None, table.uuid) or (
        inner
        and (inner.uuid or inner.create_statement)
        and header[2] not in (None, inner.uuid)
    ):
        raise ClickhouseBackupError(f"Inconsistent UUIDs for {table.qualified_name}")
    return header


def bind_inner_table(view: Table, tables: dict[tuple[str, str], Table]) -> None:
    """Let CREATE own the inner table. A missing selected schema skips both objects."""
    name = f".inner_id.{view.uuid}" if view.uuid else f".inner.{view.name}"
    inner = tables.get((view.database, name))
    if not view.create_statement:
        if inner:
            inner.create_statement = ""
        return
    query = CreateQuery.parse(view.create_statement)
    body = top_level_sql(query.body).upper()
    prefix, *target = re.split(
        r"(?<!\S)(TO\s+INNER\s+UUID|TO|ENGINE|AS)\b(?!\.)", body, maxsplit=1
    )
    view.is_refreshable = "REFRESH" in prefix.split()
    if target and target[0] == "TO":
        return
    if view.is_refreshable:
        raise ClickhouseBackupError(
            f"Cannot safely restore {view.qualified_name}: REFRESH can replace the inner table while loading parts"
        )
    if inner and not inner.create_statement:
        view.create_statement = ""
        return
    header = _view_header(view, query.body, inner)
    view.inner_table = inner or Table.make_dummy(view.database, name, header[2])
    view.inner_table.inner_of = view.key
    if header[1] and not header[2] and view.inner_table.uuid:
        view.create_statement = query.sql(body=query.body[header.end() :])


def same_table_schema(current: Table, saved: Table) -> bool:
    """Compare MV pairs without folding quoted values or relying on visible UUIDs."""
    if not (saved.inner_table or saved.inner_of):
        return compare_schema(current.create_statement, saved.create_statement)

    def tokens(table: Table) -> list[str]:
        """Ignore only hidden UUIDs and formatting outside quoted values."""
        body = CreateQuery.parse(table.create_statement).body
        header = _view_header(saved, body, saved.inner_table)
        return re.findall(
            rf"{SQL_QUOTED_OR_COMMENT.pattern}|\w+|\S", body[header.end() :], re.S
        )

    return (
        current.key == saved.key
        and current.uuid == saved.uuid
        and current.engine == saved.engine
        and bool(current.create_statement)
        and tokens(current) == tokens(saved)
    )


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
    if add_uuid and table.uuid:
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
