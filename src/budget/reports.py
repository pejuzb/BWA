"""Report queries over BUDGET.MART.BUDGET.

Each function takes a `Database`, a year and an owner, and returns a DataFrame or a
small dataclass. Date filters are computed in Python and passed as bind parameters,
so nothing is hard-coded to a specific year and no user input is pasted into SQL.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

import pandas as pd

from budget.db import Database

MART = "BUDGET.MART.BUDGET"


def year_bounds(year: int) -> tuple[date, date]:
    """First day of the year and first day of the next year."""
    return date(year, 1, 1), date(year + 1, 1, 1)


def month_start(d: date, months_back: int = 0) -> date:
    """First day of the month `months_back` months before `d`."""
    index = d.year * 12 + (d.month - 1) - months_back
    return date(index // 12, index % 12 + 1, 1)


def _base_filter(year: int, owner: str) -> tuple[str, list]:
    start, end = year_bounds(year)
    sql = "OWNER = ? AND TRANSACTION_DATE >= ? AND TRANSACTION_DATE < ?"
    return sql, [owner, start, end]


def _num(value) -> float:
    """SUM over no rows is NULL; treat it as 0."""
    return 0.0 if value is None or pd.isna(value) else float(value)


@dataclass(frozen=True)
class Kpis:
    total_expenses: float
    avg_monthly: float
    months_with_data: int
    top_category: str | None
    unclassified_count: int


def kpis(db: Database, year: int, owner: str, income: str = "Income") -> Kpis:
    where, params = _base_filter(year, owner)
    row = db.query_df(
        f"""
        SELECT
            ABS(SUM(CASE WHEN L1 <> ? THEN AMOUNT ELSE 0 END)) AS TOTAL_EXPENSES,
            COUNT(CASE WHEN L1 IS NULL THEN 1 END)             AS UNCLASSIFIED_COUNT,
            COUNT(DISTINCT REPORTING_DATE)                     AS MONTHS
        FROM {MART}
        WHERE {where}
        """,
        [income, *params],
    ).iloc[0]

    top = top_category(db, year, owner, income)
    total = _num(row["TOTAL_EXPENSES"])
    months = int(_num(row["MONTHS"]))
    return Kpis(
        total_expenses=total,
        avg_monthly=total / max(months, 1),
        months_with_data=months,
        top_category=top,
        unclassified_count=int(_num(row["UNCLASSIFIED_COUNT"])),
    )


def top_category(db: Database, year: int, owner: str, income: str = "Income") -> str | None:
    where, params = _base_filter(year, owner)
    df = db.query_df(
        f"""
        SELECT L1, ABS(SUM(AMOUNT)) AS CATEGORY_TOTAL
        FROM {MART}
        WHERE {where} AND L1 <> ?
        GROUP BY L1
        ORDER BY CATEGORY_TOTAL DESC
        LIMIT 1
        """,
        [*params, income],
    )
    return None if df.empty else str(df["L1"].iloc[0])


def monthly_expenses_by_category(db: Database, year: int, owner: str, income: str = "Income") -> pd.DataFrame:
    """REPORTING_DATE, L1, AMOUNT (positive) for every expense category and month."""
    where, params = _base_filter(year, owner)
    return db.query_df(
        f"""
        SELECT REPORTING_DATE, L1, ROUND(ABS(SUM(AMOUNT)), 0) AS AMOUNT
        FROM {MART}
        WHERE {where} AND L1 <> ?
        GROUP BY REPORTING_DATE, L1
        ORDER BY REPORTING_DATE, L1
        """,
        [*params, income],
    )


def monthly_pnl(db: Database, year: int, owner: str) -> pd.DataFrame:
    """REPORTING_DATE, AMOUNT (income minus expenses) per month."""
    where, params = _base_filter(year, owner)
    return db.query_df(
        f"""
        SELECT REPORTING_DATE, ROUND(SUM(AMOUNT), 0) AS AMOUNT
        FROM {MART}
        WHERE {where}
        GROUP BY REPORTING_DATE
        ORDER BY REPORTING_DATE
        """,
        params,
    )


def spending_tree(db: Database, year: int, owner: str, income: str = "Income") -> pd.DataFrame:
    """L1, L2, AMOUNT (positive) for the treemap. Unclassified rows are included."""
    where, params = _base_filter(year, owner)
    return db.query_df(
        f"""
        SELECT
            COALESCE(L1, 'Unclassified') AS L1,
            COALESCE(L2, 'No L2')        AS L2,
            ABS(SUM(AMOUNT))             AS AMOUNT
        FROM {MART}
        WHERE {where} AND COALESCE(L1, 'Unclassified') <> ?
        GROUP BY 1, 2
        HAVING SUM(AMOUNT) < 0
        ORDER BY AMOUNT DESC
        """,
        [*params, income],
    )


def month_over_month(db: Database, year: int, owner: str, income: str = "Income") -> pd.DataFrame:
    """Monthly expenses with change vs the previous month (amount and %)."""
    where, params = _base_filter(year, owner)
    monthly = db.query_df(
        f"""
        SELECT
            REPORTING_DATE,
            ABS(SUM(CASE WHEN L1 <> ? THEN AMOUNT ELSE 0 END)) AS EXPENSES
        FROM {MART}
        WHERE {where}
        GROUP BY REPORTING_DATE
        ORDER BY REPORTING_DATE
        """,
        [income, *params],
    )
    return add_month_over_month(monthly)


def add_month_over_month(monthly: pd.DataFrame) -> pd.DataFrame:
    """Given REPORTING_DATE and EXPENSES, add PREVIOUS, CHANGE and CHANGE_PCT."""
    out = monthly.sort_values("REPORTING_DATE").reset_index(drop=True).copy()
    out["EXPENSES"] = out["EXPENSES"].astype(float)
    out["PREVIOUS"] = out["EXPENSES"].shift(1)
    out["CHANGE"] = (out["EXPENSES"] - out["PREVIOUS"]).round(0)
    previous = out["PREVIOUS"].where(out["PREVIOUS"] != 0)
    out["CHANGE_PCT"] = ((out["EXPENSES"] - previous) / previous * 100).round(2)
    return out


def categories(db: Database, owner: str) -> list[str]:
    df = db.query_df(
        f"SELECT DISTINCT L1 FROM {MART} WHERE OWNER = ? AND L1 IS NOT NULL ORDER BY L1",
        [owner],
    )
    return df["L1"].tolist()


def transactions(
    db: Database,
    year: int,
    owner: str,
    category: str | None = None,
    since: date | None = None,
    limit: int = 100,
) -> pd.DataFrame:
    """Latest transactions, optionally for one category and/or from a date onwards."""
    where, params = _base_filter(year, owner)
    if category is not None:
        where += " AND L1 = ?"
        params.append(category)
    if since is not None:
        where += " AND TRANSACTION_DATE >= ?"
        params.append(since)
    return db.query_df(
        f"""
        SELECT TRANSACTION_DATE, DESCRIPTION, L1, L2, L3, AMOUNT, SOURCE_SYSTEM
        FROM {MART}
        WHERE {where}
        ORDER BY TRANSACTION_DATE DESC
        LIMIT {int(limit)}
        """,
        params,
    )


def unclassified(db: Database, year: int, owner: str) -> pd.DataFrame:
    """Transactions with no L1 category yet."""
    where, params = _base_filter(year, owner)
    return db.query_df(
        f"""
        SELECT *
        FROM {MART}
        WHERE {where} AND L1 IS NULL
        ORDER BY TRANSACTION_DATE DESC
        """,
        params,
    )
