"""Test fixtures: a small in-memory DuckDB copy of BUDGET.MART.BUDGET."""

from __future__ import annotations

from datetime import date

import duckdb
import pandas as pd
import pytest

ROWS = [
    # owner, transaction_date, reporting_date, L1, L2, L3, amount, description, source
    ("Peter", date(2025, 12, 20), date(2025, 12, 1), "Food", "Groceries", None, -999, "old", "CSOB"),
    ("Peter", date(2026, 1, 5), date(2026, 1, 1), "Income", "Salary", None, 3000, "pay", "CSOB"),
    ("Peter", date(2026, 1, 10), date(2026, 1, 1), "Food", "Groceries", None, -200, "shop", "CSOB"),
    ("Peter", date(2026, 1, 12), date(2026, 1, 1), "Housing", "Rent", None, -1000, "rent", "CSOB"),
    ("Peter", date(2026, 2, 5), date(2026, 2, 1), "Income", "Salary", None, 3000, "pay", "CSOB"),
    ("Peter", date(2026, 2, 8), date(2026, 2, 1), "Food", "Restaurants", None, -300, "dinner", "REV"),
    ("Peter", date(2026, 2, 9), date(2026, 2, 1), "Housing", "Rent", None, -1000, "rent", "CSOB"),
    ("Peter", date(2026, 2, 15), date(2026, 2, 1), None, None, None, -50, "mystery", "REV"),
    ("Jan", date(2026, 2, 15), date(2026, 2, 1), "Food", "Groceries", None, -77, "other owner", "CSOB"),
]

COLUMNS = [
    "OWNER",
    "TRANSACTION_DATE",
    "REPORTING_DATE",
    "L1",
    "L2",
    "L3",
    "AMOUNT",
    "DESCRIPTION",
    "SOURCE_SYSTEM",
]


class DuckDBDatabase:
    """Implements budget.db.Database on top of DuckDB."""

    def __init__(self, con: duckdb.DuckDBPyConnection) -> None:
        self.con = con

    def query_df(self, sql, params=None) -> pd.DataFrame:
        df = self.con.execute(sql, params or []).df()
        df.columns = [c.upper() for c in df.columns]
        return df

    def execute(self, sql, params=None):
        return self.con.execute(sql, params or []).fetchall()


@pytest.fixture
def db() -> DuckDBDatabase:
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS BUDGET")
    con.execute("CREATE SCHEMA BUDGET.MART")
    con.execute(
        """
        CREATE TABLE BUDGET.MART.BUDGET (
            OWNER VARCHAR, TRANSACTION_DATE DATE, REPORTING_DATE DATE,
            L1 VARCHAR, L2 VARCHAR, L3 VARCHAR, AMOUNT DECIMAL(12, 2),
            DESCRIPTION VARCHAR, SOURCE_SYSTEM VARCHAR
        )
        """
    )
    con.executemany(
        f"INSERT INTO BUDGET.MART.BUDGET ({', '.join(COLUMNS)}) VALUES ({', '.join('?' * len(COLUMNS))})",
        ROWS,
    )
    return DuckDBDatabase(con)
