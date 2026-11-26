#!/usr/bin/env bash
# Dependency: the P02 container beanstream-dbt-postgres-1 must already be running.
# Start it from ~/projects/beanstream-dbt with `make up`; override with P02_CONTAINER.
# Python dependencies: run `make setup` to create .venv and install requirements.txt.
set -u

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd)"
ROOT="$(cd -- "$SCRIPT_DIR/.." >/dev/null 2>&1 && pwd)"
PYTHON="${PYTHON:-python3}"
DAGSTER_DETAIL="python import works"
if [ -x "$ROOT/.venv/bin/python" ]; then
    PYTHON="$ROOT/.venv/bin/python"
    DAGSTER_DETAIL="project .venv"
fi
EXPECTED_COUNTS="40/12/4/362/270"
P02_DIR="${P02_DIR:-$HOME/projects/beanstream-dbt}"

P02_CONTAINER="${P02_CONTAINER:-beanstream-dbt-postgres-1}"
PGUSER="${PGUSER:-learner}"
PGPASSWORD="${PGPASSWORD:-learner}"
PGDATABASE="${PGDATABASE:-warehouse}"
export P02_CONTAINER PGUSER PGPASSWORD PGDATABASE

FAILED=0
WARNED=0

line() {
    local label="$1"
    local status="$2"
    local detail="${3:-}"
    if [ -n "$detail" ]; then
        printf '%-32s%s  %s\n' "$label" "$status" "$detail"
    else
        printf '%-32s%s\n' "$label" "$status"
    fi
}

if [ -f "$ROOT/Makefile" ] && [ -d "$ROOT/orchestration" ]; then
    line "[1/8] repo root" "PASS"
else
    line "[1/8] repo root" "FAIL" "run from the project checkout"
    FAILED=1
fi

if command -v python3 >/dev/null 2>&1; then
    line "[2/8] python3" "PASS"
else
    line "[2/8] python3" "FAIL" "install Python 3"
    FAILED=1
fi

if "$PYTHON" -c "import dagster" >/dev/null 2>&1; then
    line "[3/8] Dagster" "PASS" "$DAGSTER_DETAIL"
else
    line "[3/8] Dagster" "WARN" "run make setup before Task 2"
    WARNED=1
fi

if [ -x "$P02_DIR/.venv/bin/dbt" ]; then
    line "[4/8] dbt (P02 venv)" "PASS" "P02 venv"
elif command -v dbt >/dev/null 2>&1; then
    line "[4/8] dbt (P02 venv)" "PASS" "on PATH"
else
    line "[4/8] dbt (P02 venv)" "WARN" "run make setup in ~/projects/beanstream-dbt before Task 3"
    WARNED=1
fi

HAS_DOCKER=0
if command -v docker >/dev/null 2>&1; then
    HAS_DOCKER=1
    line "[5/8] docker CLI" "PASS" "on PATH"
else
    line "[5/8] docker CLI" "FAIL" "install Docker"
    FAILED=1
fi

REACHABLE=0
if [ "$HAS_DOCKER" -eq 1 ]; then
    state="$(docker inspect -f '{{.State.Running}}' "$P02_CONTAINER" 2>/dev/null || true)"
    if [ "$state" = "true" ]; then
        REACHABLE=1
        line "[6/8] P02 Postgres" "PASS" "$P02_CONTAINER running"
    else
        line "[6/8] P02 Postgres" "FAIL" "start it: cd ~/projects/beanstream-dbt && make up"
        FAILED=1
    fi
else
    line "[6/8] P02 Postgres" "FAIL" "cannot check the container without docker"
    FAILED=1
fi

if [ "$REACHABLE" -eq 1 ]; then
    counts="$("$ROOT/scripts/p02_psql.sh" -At -F/ -c "select (select count(*) from marts.dim_customer), (select count(*) from marts.dim_product), (select count(*) from marts.dim_channel), (select count(*) from marts.dim_date), (select count(*) from marts.fct_sales);" 2>/dev/null)" || counts=""
    total=0
    valid=1
    IFS=/ read -r c1 c2 c3 c4 c5 <<< "$counts"
    for n in "${c1:-}" "${c2:-}" "${c3:-}" "${c4:-}" "${c5:-}"; do
        case "$n" in
            ''|*[!0-9]*) valid=0 ;;
            *) total=$((total + n)) ;;
        esac
    done
    if [ "$valid" -eq 1 ] && [ "$counts" = "$EXPECTED_COUNTS" ]; then
        line "[7/8] marts row counts" "PASS" "$counts ($total total)"
    else
        line "[7/8] marts row counts" "FAIL" "expected $EXPECTED_COUNTS"
        FAILED=1
    fi
else
    line "[7/8] marts row counts" "FAIL" "cannot query without P02 Postgres"
    FAILED=1
fi

if command -v bq >/dev/null 2>&1; then
    line "[8/8] BigQuery CLI (bq)" "PASS"
else
    line "[8/8] BigQuery CLI (bq)" "WARN" "install before Task 5"
    WARNED=1
fi

if [ "$FAILED" -ne 0 ]; then
    printf 'RESULT: NOT READY — fix FAIL items above\n'
    exit 1
elif [ "$WARNED" -ne 0 ]; then
    printf 'RESULT: READY FOR TASK 1 — write the run contract\n'
else
    printf 'RESULT: READY FOR TASK 1\n'
fi
