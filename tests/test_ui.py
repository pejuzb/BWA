"""Render the dashboard end to end against the DuckDB fixture."""

from pathlib import Path

from streamlit.testing.v1 import AppTest

import budget.db

APP = Path(__file__).parents[1] / "src" / "budget" / "ui" / "app.py"


def test_dashboard_renders(db, monkeypatch):
    monkeypatch.setattr(budget.db, "SnowflakeDatabase", lambda *_a, **_k: db)
    at = AppTest.from_file(str(APP), default_timeout=30)
    at.run()
    assert not at.exception, at.exception
    at.sidebar.selectbox[0].set_value(2026).run()
    assert not at.exception, at.exception
    labels = {m.label: m.value for m in at.metric}
    assert labels["🏆 Top category"] == "Housing"
    assert labels["⚠️ Unclassified"] == "1"
