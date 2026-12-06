"""Command line: `budget ui`, `budget report`, `budget check`."""

from __future__ import annotations

import subprocess
import sys
from datetime import date
from pathlib import Path

import typer

from budget import reports
from budget.config import Settings

app = typer.Typer(help="Personal budget app.", no_args_is_help=True)


def _db(settings: Settings):
    from budget.db import SnowflakeDatabase

    return SnowflakeDatabase(settings.connection_name)


@app.command()
def ui(port: int = typer.Option(8501, help="Local port for the dashboard.")) -> None:
    """Open the dashboard in your browser (runs on localhost only)."""
    app_file = Path(__file__).parent / "ui" / "app.py"
    cmd = [
        sys.executable,
        "-m",
        "streamlit",
        "run",
        str(app_file),
        "--server.address",
        "localhost",
        "--server.port",
        str(port),
    ]
    raise typer.Exit(subprocess.call(cmd))


@app.command()
def check() -> None:
    """Test the Snowflake connection."""
    settings = Settings.from_env()
    db = _db(settings)
    user, role, warehouse = db.execute("SELECT CURRENT_USER(), CURRENT_ROLE(), CURRENT_WAREHOUSE()")[0]
    typer.echo(f"Connected as {user} (role {role}, warehouse {warehouse}).")


@app.command()
def report(year: int = typer.Option(date.today().year, help="Year to report on.")) -> None:
    """Print this year's KPIs and monthly expenses."""
    settings = Settings.from_env()
    db = _db(settings)
    k = reports.kpis(db, year, settings.owner, settings.income_category)
    typer.echo(f"Budget {year} ({settings.owner})")
    typer.echo(f"  Total expenses:  {k.total_expenses:,.0f}")
    typer.echo(f"  Avg per month:   {k.avg_monthly:,.0f} over {k.months_with_data} months")
    typer.echo(f"  Top category:    {k.top_category or 'n/a'}")
    typer.echo(f"  Unclassified:    {k.unclassified_count}")
    mom = reports.month_over_month(db, year, settings.owner, settings.income_category)
    if not mom.empty:
        typer.echo("")
        typer.echo(mom[["REPORTING_DATE", "EXPENSES", "CHANGE", "CHANGE_PCT"]].to_string(index=False))


if __name__ == "__main__":
    app()
