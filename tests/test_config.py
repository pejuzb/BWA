from budget.config import Settings


def test_defaults(monkeypatch):
    for var in ("BUDGET_CONNECTION", "BUDGET_OWNER", "BUDGET_INCOME_CATEGORY"):
        monkeypatch.delenv(var, raising=False)
    s = Settings.from_env()
    assert s.connection_name == "budget"
    assert s.owner == "Peter"


def test_env_overrides(monkeypatch):
    monkeypatch.setenv("BUDGET_CONNECTION", "budget_dev")
    assert Settings.from_env().connection_name == "budget_dev"
