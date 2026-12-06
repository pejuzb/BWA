.PHONY: help install test test-all lint format check ui report clean

help:  ## Show available commands
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  %-10s %s\n", $$1, $$2}'

install:  ## Install the package and dev tools
	uv sync

test:  ## Run unit tests (no Snowflake needed)
	uv run pytest

test-all:  ## Run unit and integration tests (needs Snowflake)
	uv run pytest -m "integration or not integration"

lint:  ## Check code style
	uv run ruff check .
	uv run ruff format --check .

format:  ## Fix formatting and auto-fixable lint issues
	uv run ruff format .
	uv run ruff check --fix .

check: lint test  ## Everything CI runs

ui:  ## Open the dashboard
	uv run budget ui

report:  ## Print this year's report
	uv run budget report

clean:  ## Remove caches
	rm -rf .pytest_cache .ruff_cache build dist
	find . -name __pycache__ -type d -prune -exec rm -rf {} +
