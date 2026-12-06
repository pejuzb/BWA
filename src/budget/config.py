"""Settings, read from environment variables with sensible defaults."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    # Name of the connection in ~/.snowflake/connections.toml
    connection_name: str = "budget"
    # Owner value used in BUDGET.MART.BUDGET
    owner: str = "Peter"
    # Category name used for income rows
    income_category: str = "Income"

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            connection_name=os.getenv("BUDGET_CONNECTION", cls.connection_name),
            owner=os.getenv("BUDGET_OWNER", cls.owner),
            income_category=os.getenv("BUDGET_INCOME_CATEGORY", cls.income_category),
        )
