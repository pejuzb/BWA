# Budget

Personal budget app. Bank data lives in Snowflake (`BUDGET` database, RAW → CORE → MART);
this package runs on your Mac and gives you a dashboard plus a few terminal commands.

> The old Azure web app (`streamlit_app.py`, `admin/`, `respond/`, the deploy workflow)
> is still in the repo while the new package takes over. See the redesign plan.

## Setup on macOS

1. Install [uv](https://docs.astral.sh/uv/):

   ```sh
   brew install uv
   ```

2. Install the package and its dev tools:

   ```sh
   cd bwa
   make install
   ```

3. Create a key pair for Snowflake (skip if you already have one). Keep the key outside the repo:

   ```sh
   mkdir -p ~/.snowflake/keys && cd ~/.snowflake/keys
   openssl genrsa 2048 | openssl pkcs8 -topk8 -v2 aes256 -inform PEM -out budget_key.p8
   openssl rsa -in budget_key.p8 -pubout -out budget_key.pub
   chmod 600 budget_key.p8
   ```

   In Snowflake, attach the public key (the text between the BEGIN/END lines) to your user:

   ```sql
   ALTER USER <your_user> SET RSA_PUBLIC_KEY='MIIBIjANBgkq...';
   ```

4. Create `~/.snowflake/connections.toml`:

   ```toml
   [budget]
   account = "<org>-<account>"
   user = "<your_user>"
   authenticator = "SNOWFLAKE_JWT"
   private_key_file = "~/.snowflake/keys/budget_key.p8"
   private_key_file_pwd = "<passphrase>"   # or leave out and set PRIVATE_KEY_PASSPHRASE
   role = "PUBLIC"                          # switch to a dedicated BUDGET_APP role later
   warehouse = "SVC_APP_WH"
   database = "BUDGET"
   schema = "MART"
   ```

   ```sh
   chmod 600 ~/.snowflake/connections.toml
   ```

5. Check it works:

   ```sh
   uv run budget check
   ```

## Use

```sh
uv run budget ui                 # dashboard at http://localhost:8501
uv run budget report --year 2026 # KPIs and month-over-month in the terminal
```

Settings can be changed with environment variables:

| Variable | Default | Meaning |
|---|---|---|
| `BUDGET_CONNECTION` | `budget` | connection name in `connections.toml` (e.g. `budget_dev`) |
| `BUDGET_OWNER` | `Peter` | `OWNER` value in `MART.BUDGET` |
| `BUDGET_INCOME_CATEGORY` | `Income` | L1 category treated as income |

## Development

```sh
make help      # list commands
make install   # uv sync
make test      # unit tests, in-memory DuckDB, no Snowflake needed
make lint      # ruff check + format check
make format    # auto-format and fix lint issues
make check     # lint + test, same as CI
make ui        # open the dashboard
```

Layout:

```
src/budget/
  config.py    settings
  db.py        Snowflake connection (one per session, qmark bind parameters)
  reports.py   every dashboard query, parameterised by year and owner
  cli.py       `budget` command
  ui/app.py    Streamlit dashboard (draws only, no SQL)
tests/         DuckDB-backed tests for reports and config
```
