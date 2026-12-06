"""Streamlit dashboard. Start it with `budget ui`.

This file only draws things: every query lives in budget.reports.
"""

from __future__ import annotations

from datetime import date

import altair as alt
import plotly.express as px
import streamlit as st

from budget import reports
from budget.config import Settings
from budget.db import SnowflakeDatabase

st.set_page_config(page_title="Budget", page_icon="📊", layout="wide")

settings = Settings.from_env()


@st.cache_resource
def get_db() -> SnowflakeDatabase:
    return SnowflakeDatabase(settings.connection_name)


# Query results are cached for 10 minutes; "Refresh" clears them.
@st.cache_data(ttl=600, show_spinner=False)
def load(name: str, year: int, **kwargs):
    return getattr(reports, name)(get_db(), year, settings.owner, **kwargs)


db = get_db()
income = settings.income_category

with st.sidebar:
    this_year = date.today().year
    year = st.selectbox("Year", list(range(this_year, this_year - 6, -1)))
    if st.button("Refresh data"):
        st.cache_data.clear()
        st.rerun()

st.title(f"📊 Budget {year}")

# KPIs
k = load("kpis", year, income=income)
c1, c2, c3, c4 = st.columns(4)
c1.metric("💰 Total expenses", f"{k.total_expenses:,.0f}")
c2.metric("📅 Avg monthly", f"{k.avg_monthly:,.0f}")
c3.metric("🏆 Top category", k.top_category or "n/a")
c4.metric("⚠️ Unclassified", f"{k.unclassified_count}")

st.divider()

# Monthly expenses by category
with st.container(border=True):
    st.write("Monthly expenses by category (no income)")
    df = load("monthly_expenses_by_category", year, income=income)
    if df.empty:
        st.info("No data for this year.")
    else:
        st.altair_chart(
            alt.Chart(df)
            .mark_bar(size=25)
            .encode(
                x=alt.X("yearmonth(REPORTING_DATE):T", title="Month"),
                y=alt.Y("AMOUNT:Q", title="Amount"),
                color=alt.Color("L1:N", title="Category"),
                tooltip=["yearmonth(REPORTING_DATE):T", "L1:N", "AMOUNT:Q"],
            ),
            use_container_width=True,
        )

# Monthly P&L
with st.container(border=True):
    st.write("Monthly P&L")
    df = load("monthly_pnl", year)
    if not df.empty:
        st.altair_chart(
            alt.Chart(df)
            .mark_bar(size=25)
            .encode(
                x=alt.X("yearmonth(REPORTING_DATE):T", title="Month"),
                y=alt.Y("AMOUNT:Q", title="Amount"),
                color=alt.condition(alt.datum.AMOUNT > 0, alt.value("green"), alt.value("red")),
                tooltip=["yearmonth(REPORTING_DATE):T", "AMOUNT:Q"],
            ),
            use_container_width=True,
        )

# Treemap
with st.container(border=True):
    st.write("🗂️ Spending breakdown")
    df = load("spending_tree", year, income=income)
    if not df.empty:
        fig = px.treemap(
            df, path=["L1", "L2"], values="AMOUNT", color="AMOUNT",
            color_continuous_scale="RdYlGn_r",
        )
        fig.update_layout(height=500, margin=dict(t=10, l=10, r=10, b=10))
        st.plotly_chart(fig, use_container_width=True)

# Month over month
with st.container(border=True):
    st.write("📊 Month-over-month change")
    df = load("month_over_month", year, income=income)
    if not df.empty:
        st.dataframe(
            df,
            column_config={
                "REPORTING_DATE": st.column_config.DateColumn("Month", format="MMM YYYY"),
                "EXPENSES": st.column_config.NumberColumn("Current", format="%.0f"),
                "PREVIOUS": st.column_config.NumberColumn("Previous", format="%.0f"),
                "CHANGE": st.column_config.NumberColumn("Change", format="%+.0f"),
                "CHANGE_PCT": st.column_config.NumberColumn("% change", format="%+.2f%%"),
            },
            hide_index=True,
            use_container_width=True,
        )

# Drilldown
with st.container(border=True):
    st.write("🔍 Transactions")
    f1, f2 = st.columns(2)
    cats = reports.categories(db, settings.owner)
    category = f1.selectbox("Category", ["All", *cats])
    period = f2.selectbox("Period", ["Whole year", "Current month", "Last 3 months"])
    since = None
    if period == "Current month":
        since = reports.month_start(date.today())
    elif period == "Last 3 months":
        since = reports.month_start(date.today(), months_back=2)
    df = load(
        "transactions", year,
        category=None if category == "All" else category,
        since=since,
    )
    st.dataframe(
        df,
        column_config={
            "TRANSACTION_DATE": st.column_config.DateColumn("Date", format="DD/MM/YYYY"),
            "AMOUNT": st.column_config.NumberColumn("Amount", format="%.2f"),
        },
        hide_index=True,
        use_container_width=True,
        height=400,
    )

# Unclassified
with st.expander(f"Unclassified transactions ({k.unclassified_count})"):
    st.dataframe(load("unclassified", year), hide_index=True, use_container_width=True)
