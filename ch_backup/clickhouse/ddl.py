"""Identify the target of a saved ClickHouse CREATE or ATTACH statement."""

from __future__ import annotations

import re
from dataclasses import dataclass

from ch_backup.exceptions import ClickhouseBackupError

SQL_STRING = re.compile(r"'(?:\\.|''|[^'\\])*'", re.DOTALL)
_QUOTED_IDENTIFIER = r'"(?:\\.|""|[^"\\])*"|`(?:\\.|``|[^`\\])*`'
SQL_QUOTED_OR_COMMENT = re.compile(
    rf"{SQL_STRING.pattern}|{_QUOTED_IDENTIFIER}" r"|--[^\n]*|#[^\n]*|/\*.*?\*/",
    re.DOTALL,
)
_DDL_PREFIX = re.compile(
    r"\s*(?:CREATE|ATTACH)\s+"
    r"(?:DATABASE|TABLE|DICTIONARY|VIEW|MATERIALIZED\s+VIEW|WINDOW\s+VIEW|LIVE\s+VIEW)\s+"
    r"(?:IF\s+NOT\s+EXISTS\s+)?",
    re.IGNORECASE,
)
_IDENTIFIER = rf"(?:{_QUOTED_IDENTIFIER}|\w+)"
_DDL_NAME = re.compile(
    rf"(?:(?P<database>{_IDENTIFIER})\s*\.\s*)?{_IDENTIFIER}(?=[\s(;]|$)", re.DOTALL
)


@dataclass
class CreateQuery:
    """The target separates the DDL header from the saved definition."""

    prefix: str
    target: str
    body: str

    @classmethod
    def parse(cls, statement: str, *, unqualified_target: str) -> CreateQuery:
        """Use the metadata name when the saved target omits its database."""
        prefix = _DDL_PREFIX.match(statement)
        name = _DDL_NAME.match(statement, prefix.end()) if prefix else None
        if name is None:
            raise ClickhouseBackupError(
                "Cannot identify the target in the CREATE or ATTACH statement"
            )
        # Atomic metadata can use "_" and Ordinary metadata can omit the database.
        target = name[0] if name["database"] is not None else unqualified_target
        return cls(statement[: name.start()], target, statement[name.end() :])

    def sql(self, target: str) -> str:
        """Render a new target without formatting the saved SQL around it."""
        return self.prefix + target + self.body

    def __str__(self) -> str:
        return self.sql(self.target)

    def has_query_parameters(self) -> bool:
        """Find a parameter opener outside quoted text and comments in the definition."""
        return "{" in self.body and "{" in SQL_QUOTED_OR_COMMENT.sub(" ", self.body)
