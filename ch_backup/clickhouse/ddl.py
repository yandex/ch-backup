"""Identify the target of a saved ClickHouse CREATE or ATTACH statement."""

import re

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


def ddl_target(statement: str) -> re.Match[str]:
    """Locate the possibly qualified object name in the CREATE or ATTACH header."""
    prefix = _DDL_PREFIX.match(statement)
    name = _DDL_NAME.match(statement, prefix.end()) if prefix else None
    if name is None:
        raise ClickhouseBackupError(
            "Cannot identify the target in the CREATE or ATTACH statement"
        )
    return name


def replace_ddl_target(statement: str, target: str) -> str:
    """Replace only the object name, preserving the saved definition verbatim."""
    name = ddl_target(statement)
    return statement[: name.start()] + target + statement[name.end() :]


def has_query_parameters(statement: str) -> bool:
    """Find a parameter opener outside quoted text and comments."""
    return "{" in statement and "{" in SQL_QUOTED_OR_COMMENT.sub(" ", statement)
