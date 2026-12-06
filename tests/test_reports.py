from datetime import date

import pandas as pd
import pytest

from budget import reports

YEAR, OWNER = 2026, "Peter"


def test_year_bounds():
    assert reports.year_bounds(2026) == (date(2026, 1, 1), date(2027, 1, 1))


@pytest.mark.parametrize(
    ("d", "back", "expected"),
    [
        (date(2026, 3, 15), 0, date(2026, 3, 1)),
        (date(2026, 3, 15), 2, date(2026, 1, 1)),
        (date(2026, 1, 31), 1, date(2025, 12, 1)),
        (date(2026, 1, 1), 13, date(2024, 12, 1)),
    ],
)
def test_month_start(d, back, expected):
    assert reports.month_start(d, back) == expected


def test_kpis(db):
    k = reports.kpis(db, YEAR, OWNER)
    # Food 200 + 300 and Housing 2000. Unclassified (-50) is left out, as before:
    # NULL <> 'Income' is NULL in SQL, so those rows fall into ELSE 0.
    assert k.total_expenses == 2500
    assert k.months_with_data == 2
    assert k.avg_monthly == 1250
    assert k.top_category == "Housing"
    assert k.unclassified_count == 1


def test_kpis_empty_year(db):
    k = reports.kpis(db, 2030, OWNER)
    assert k.total_expenses == 0
    assert k.avg_monthly == 0
    assert k.top_category is None


def test_only_requested_owner_and_year(db):
    df = reports.monthly_expenses_by_category(db, YEAR, OWNER)
    assert set(df["L1"]) == {"Food", "Housing"}
    assert df["REPORTING_DATE"].min() == pd.Timestamp("2026-01-01")
    food_feb = df[(df["L1"] == "Food") & (df["REPORTING_DATE"] == pd.Timestamp("2026-02-01"))]
    assert float(food_feb["AMOUNT"].iloc[0]) == 300  # Jan's 77 not included


def test_monthly_pnl(db):
    df = reports.monthly_pnl(db, YEAR, OWNER)
    assert [float(x) for x in df["AMOUNT"]] == [1800, 1650]


def test_spending_tree_includes_unclassified(db):
    df = reports.spending_tree(db, YEAR, OWNER)
    assert "Unclassified" in set(df["L1"])
    assert "Income" not in set(df["L1"])


def test_month_over_month(db):
    df = reports.month_over_month(db, YEAR, OWNER)
    assert list(df["EXPENSES"]) == [1200, 1300]
    assert pd.isna(df["CHANGE"].iloc[0])
    assert df["CHANGE"].iloc[1] == 100
    assert df["CHANGE_PCT"].iloc[1] == pytest.approx(8.33)


def test_add_month_over_month_handles_zero_previous():
    monthly = pd.DataFrame(
        {"REPORTING_DATE": pd.to_datetime(["2026-02-01", "2026-01-01"]), "EXPENSES": [100, 0]}
    )
    out = reports.add_month_over_month(monthly)
    assert list(out["EXPENSES"]) == [0, 100]  # sorted by month
    assert out["CHANGE"].iloc[1] == 100
    assert pd.isna(out["CHANGE_PCT"].iloc[1])


def test_transactions_filters(db):
    assert len(reports.transactions(db, YEAR, OWNER)) == 7
    food = reports.transactions(db, YEAR, OWNER, category="Food")
    assert set(food["L1"]) == {"Food"} and len(food) == 2
    feb = reports.transactions(db, YEAR, OWNER, since=date(2026, 2, 1))
    assert len(feb) == 4
    assert len(reports.transactions(db, YEAR, OWNER, limit=2)) == 2


def test_category_is_a_bind_parameter_not_sql(db):
    # A quote in a category name must not break or alter the query.
    df = reports.transactions(db, YEAR, OWNER, category="Food' OR '1'='1")
    assert df.empty


def test_categories(db):
    assert reports.categories(db, OWNER) == ["Food", "Housing", "Income"]


def test_unclassified(db):
    df = reports.unclassified(db, YEAR, OWNER)
    assert list(df["DESCRIPTION"]) == ["mystery"]
