"""Database access.

Everything else in the package talks to a `Database`, never to Snowflake directly,
so tests can swap in a local DuckDB database.

SQL uses `?` placeholders (qmark style), which both Snowflake and DuckDB understand.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Protocol

import pandas as pd

Params = Sequence[Any] | None


class Database(Protocol):
    def query_df(self, sql: str, params: Params = None) -> pd.DataFrame: ...

    def execute(self, sql: str, params: Params = None) -> list[tuple]: ...


class SnowflakeDatabase:
    """One Snowflake connection, opened lazily and reused.

    Credentials come from ~/.snowflake/connections.toml (key-pair auth), so nothing
    secret lives in this repository or in environment variables.
    """

    def __init__(self, connection_name: str = "budget") -> None:
        self.connection_name = connection_name
        self._conn = None

    def _connection(self):
        if self._conn is None or self._conn.is_closed():
            import snowflake.connector

            self._conn = snowflake.connector.connect(
                connection_name=self.connection_name,
                paramstyle="qmark",
            )
        return self._conn

    def query_df(self, sql: str, params: Params = None) -> pd.DataFrame:
        with self._connection().cursor() as cur:
            cur.execute(sql, params)
            columns = [c[0].upper() for c in cur.description]
            return pd.DataFrame.from_records(cur.fetchall(), columns=columns)

    def execute(self, sql: str, params: Params = None) -> list[tuple]:
        with self._connection().cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None
