"""Header edits for ClickHouse-generated CREATE and ATTACH definitions."""

from __future__ import annotations

import re
from typing import Literal

from ch_backup.clickhouse.storage_schema import (
    SQL_QUOTED_IDENTIFIER,
    SQL_QUOTED_OR_COMMENT,
    top_level_sql,
)
from ch_backup.exceptions import ClickhouseBackupError
from ch_backup.util import sql_string_literal

_IDENTIFIER = rf"(?:{SQL_QUOTED_IDENTIFIER}|\w+)"
_HEADER = re.compile(
    r"\s*(?P<command>CREATE|ATTACH)\s+"
    r"(?:DATABASE|TABLE|DICTIONARY|(?:(?:MATERIALIZED|WINDOW|LIVE)\s+)?VIEW)\s+"
    r"(?:IF\s+NOT\s+EXISTS\s+)?"
    rf"(?P<target>(?:(?P<database>{_IDENTIFIER})\s*\.\s*)?{_IDENTIFIER})(?=[\s(;]|$)",
    re.IGNORECASE | re.DOTALL,
)


class CreateQuery:
    """Edit a saved DDL header while retaining its original SQL definition."""

    def __init__(self, statement: str):
        header = _HEADER.match(statement)
        if header is None:
            raise ClickhouseBackupError("Cannot identify the CREATE or ATTACH header")
        self._header = header
        self._statement = statement

    def with_command(self, command: Literal["CREATE", "ATTACH"]) -> CreateQuery:
        """Return the definition with the requested leading command."""
        start, end = self._header.span("command")
        return CreateQuery(self._statement[:start] + command + self._statement[end:])

    def with_uuid_if_missing(
        self, uuid: str, *, inner_uuid: str | None = None
    ) -> CreateQuery:
        """Insert the object UUID after the target, preserving existing UUID and TO clauses."""
        body = self.body
        # A saved UUID can also follow the column list. Hide column expressions,
        # literals, and comments before checking the first top-level keyword.
        surface = top_level_sql(body) if "UUID" in body.upper() or inner_uuid else body
        if re.match(r"\s*UUID\b", surface, re.IGNORECASE):
            return self
        clause = " UUID " + sql_string_literal(uuid)
        if inner_uuid is not None and not re.match(r"\s*TO\b", surface, re.IGNORECASE):
            clause += " TO INNER UUID " + sql_string_literal(inner_uuid)
        return CreateQuery(self.sql(body=clause + body))

    @property
    def is_qualified(self) -> bool:
        """Whether the saved target specifies its database."""
        return self._header["database"] is not None

    @property
    def body(self) -> str:
        """SQL after the target, including its original whitespace."""
        return self._statement[self._header.end() :]

    def sql(self, *, target: str | None = None, body: str | None = None) -> str:
        """Render the saved header with an optional replacement target and body."""
        if target is None and body is None:
            return self._statement
        header = self._header[0]
        if target is not None:
            header = self._statement[: self._header.start("target")] + target
        return header + (self.body if body is None else body)


def has_query_parameters(statement: str) -> bool:
    """Find a parameter opener outside quoted text and comments."""
    return "{" in statement and "{" in SQL_QUOTED_OR_COMMENT.sub(" ", statement)
