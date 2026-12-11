#!/usr/bin/env bash
# BeanStream P04 wrapper for the P02 dbt build command (Task 3).
# Dependency: the P02 checkout must exist and its Postgres container
# beanstream-dbt-postgres-1 must be running. Override the checkout with P02_DIR.
# Runs `dbt build --profiles-dir .` inside the P02 directory and propagates
# the dbt exit code unchanged.
set -euo pipefail

P02_DIR="${P02_DIR:-$HOME/projects/beanstream-dbt}"

if [ ! -d "$P02_DIR" ]; then
    printf 'P02 directory not found: %s\n' "$P02_DIR" >&2
    printf 'Set P02_DIR to the beanstream-dbt checkout (default: $HOME/projects/beanstream-dbt).\n' >&2
    exit 1
fi

DBT_EXEC="$P02_DIR/.venv/bin/dbt"
if [ ! -x "$DBT_EXEC" ]; then
    printf 'dbt executable not found: %s\n' "$DBT_EXEC" >&2
    printf 'Run make setup in the P02 checkout first.\n' >&2
    exit 1
fi

cd "$P02_DIR"
printf 'command: %s build --profiles-dir . (cwd: %s)\n' "$DBT_EXEC" "$PWD"
exec "$DBT_EXEC" build --profiles-dir .