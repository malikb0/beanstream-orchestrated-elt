#!/usr/bin/env bash
# BeanStream P04 parity gate (Task 6).
# Requires BQ_PROJECT to be set in the environment; never contains a
# literal project ID. READ-ONLY against BigQuery: runs the six-KPI query
# from sql/kpi_parity.sql (on stdin, because the bq CLI parses argv as
# flags and would reject SQL whose first line is a "--" comment) plus one
# integrity query (five row counts, four FK orphan checks on fct_sales,
# five duplicate-PK checks), compares every result against the Task 4
# baseline constants embedded below, writes data/parity/cloud_kpis.csv,
# and exits non-zero on ANY mismatch. No retries on purpose: a mismatch
# means the data or the logic is wrong, and retrying would only
# reproduce the same wrong number. order_id is a degenerate dimension
# and is NOT tested for uniqueness. Prints "parity OK: ..." on success.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
KPI_SQL="$REPO_ROOT/sql/kpi_parity.sql"
PARITY_DIR="$REPO_ROOT/data/parity"
CLOUD_KPIS="$PARITY_DIR/cloud_kpis.csv"

if [ -z "${BQ_PROJECT:-}" ]; then
    printf 'BQ_PROJECT is not set. Export the target BigQuery project id in your shell before running this script (it is never stored in a tracked file).\n' >&2
    exit 1
fi

if ! command -v bq >/dev/null 2>&1; then
    printf 'missing dependency: bq (BigQuery CLI) not on PATH\n' >&2
    exit 1
fi

if ! command -v python3 >/dev/null 2>&1; then
    printf 'missing dependency: python3 (needed to compare the parity results)\n' >&2
    exit 1
fi

if [ ! -f "$KPI_SQL" ]; then
    printf 'missing SQL: %s\n' "$KPI_SQL" >&2
    exit 1
fi

mkdir -p "$PARITY_DIR"

# 1. Six KPIs -> data/parity/cloud_kpis.csv (gitignored). The SQL goes in
#    on stdin for the reason given in the header comment.
printf 'running KPI query (sql/kpi_parity.sql)\n'
kpi_csv="$(bq --project_id="$BQ_PROJECT" query --use_legacy_sql=false --format=csv < "$KPI_SQL")"
printf '%s\n' "$kpi_csv" > "$CLOUD_KPIS"

# 2. Integrity checks in one UNION ALL query: five row counts, four FK
#    orphan checks on fct_sales (each must be 0), five duplicate-PK
#    checks (each must be 0). order_id uniqueness is deliberately not
#    checked: order_id is a degenerate dimension and repeats by design.
printf 'running integrity checks (counts, orphans, duplicate PKs)\n'
integrity_csv="$(bq --project_id="$BQ_PROJECT" query --use_legacy_sql=false --format=csv <<'SQL'
SELECT 'count.dim_customer' AS check_name, COUNT(*) AS check_value FROM beanstream_marts.dim_customer
UNION ALL SELECT 'count.dim_product', COUNT(*) FROM beanstream_marts.dim_product
UNION ALL SELECT 'count.dim_channel', COUNT(*) FROM beanstream_marts.dim_channel
UNION ALL SELECT 'count.dim_date', COUNT(*) FROM beanstream_marts.dim_date
UNION ALL SELECT 'count.fct_sales', COUNT(*) FROM beanstream_marts.fct_sales
UNION ALL SELECT 'orphan.customer_id', COUNT(*) FROM beanstream_marts.fct_sales f LEFT JOIN beanstream_marts.dim_customer d ON f.customer_id = d.customer_id WHERE d.customer_id IS NULL
UNION ALL SELECT 'orphan.product_id', COUNT(*) FROM beanstream_marts.fct_sales f LEFT JOIN beanstream_marts.dim_product p ON f.product_id = p.product_id WHERE p.product_id IS NULL
UNION ALL SELECT 'orphan.channel_id', COUNT(*) FROM beanstream_marts.fct_sales f LEFT JOIN beanstream_marts.dim_channel c ON f.channel_id = c.channel_id WHERE c.channel_id IS NULL
UNION ALL SELECT 'orphan.date_id', COUNT(*) FROM beanstream_marts.fct_sales f LEFT JOIN beanstream_marts.dim_date d ON f.date_id = d.date_id WHERE d.date_id IS NULL
UNION ALL SELECT 'dup.dim_customer.customer_id', COUNT(*) - COUNT(DISTINCT customer_id) FROM beanstream_marts.dim_customer
UNION ALL SELECT 'dup.dim_product.product_id', COUNT(*) - COUNT(DISTINCT product_id) FROM beanstream_marts.dim_product
UNION ALL SELECT 'dup.dim_channel.channel_id', COUNT(*) - COUNT(DISTINCT channel_id) FROM beanstream_marts.dim_channel
UNION ALL SELECT 'dup.dim_date.date_id', COUNT(*) - COUNT(DISTINCT date_id) FROM beanstream_marts.dim_date
UNION ALL SELECT 'dup.fct_sales.order_item_id', COUNT(*) - COUNT(DISTINCT order_item_id) FROM beanstream_marts.fct_sales
SQL
)"

# 3. Compare every result against the Task 4 baseline constants (input
#    contract; never edit them to make a run pass), print one PASS/FAIL
#    line per metric, and exit 1 on any mismatch. Comparison is numeric
#    at the contract scale: BigQuery CSV drops trailing zeros (0.1750
#    prints as 0.175, 7261.50 as 7261.5), and cancellation_rate is a
#    FRACTION at 4 dp - a percentage value like 17.50 is a failure, not
#    a formatting quirk.
if ! INTEGRITY_CSV="$integrity_csv" python3 - "$CLOUD_KPIS" <<'PY'
import csv
import io
import os
import sys

kpis_path = sys.argv[1]

# Task 4 baseline (input contract): (name, target float, target display,
# tolerance). Tolerances are half of the last reported decimal place, so
# a legitimately re-printed value (7261.5 for 7261.50, 0.175 for 0.1750)
# passes while a wrong scale (17.50 for 0.1750) fails.
KPI_TARGETS = [
    ("revenue", 7261.50, "7261.50", 0.005),
    ("orders", 99, "99", 0),
    ("units", 448, "448", 0),
    ("aov", 73.35, "73.35", 0.005),
    ("cancellation_rate", 0.1750, "0.1750", 0.00005),
    ("customers_with_orders", 39, "39", 0),
]
EXPECTED_HEADER = [name for name, _, _, _ in KPI_TARGETS]

COUNT_TARGETS = [
    ("dim_customer", 40),
    ("dim_product", 12),
    ("dim_channel", 4),
    ("dim_date", 362),
    ("fct_sales", 270),
]

ORPHAN_CHECKS = [
    ("customer_id", "dim_customer"),
    ("product_id", "dim_product"),
    ("channel_id", "dim_channel"),
    ("date_id", "dim_date"),
]

DUP_CHECKS = [
    "dim_customer.customer_id",
    "dim_product.product_id",
    "dim_channel.channel_id",
    "dim_date.date_id",
    "fct_sales.order_item_id",
]

failures = []


def report(kind, name, cloud, target, ok):
    verdict = "PASS" if ok else "FAIL"
    print(f"{kind} {name}: cloud={cloud} target={target} {verdict}")
    if not ok:
        failures.append(f"{kind} {name}: cloud={cloud} != target={target}")


def is_zero(raw):
    return raw is not None and raw.lstrip("+-").isdigit() and int(raw) == 0


integrity = {}
for row in csv.reader(io.StringIO(os.environ.get("INTEGRITY_CSV", ""))):
    if len(row) != 2:
        continue
    name, value = row[0].strip(), row[1].strip()
    if name == "check_name" or not name:
        continue
    integrity[name] = value

# KPIs: header plus exactly one data row, columns in the contract order.
# A missing or mis-shaped row is a failure, never a silent pass.
try:
    with open(kpis_path, newline="", encoding="utf-8") as handle:
        rows = list(csv.reader(handle))
except OSError as exc:
    print(f"KPI query output unreadable: {exc}")
    sys.exit(1)
if len(rows) != 2 or len(rows[0]) != 6 or len(rows[1]) != 6:
    print(
        f"KPI query output malformed: expected header + 1 row of 6 columns, "
        f"got {len(rows)} rows"
    )
    sys.exit(1)
if rows[0] != EXPECTED_HEADER:
    print(f"KPI column order violated: header {rows[0]} != {EXPECTED_HEADER}")
    sys.exit(1)
values = dict(zip(rows[0], rows[1]))
for name, target, display, tol in KPI_TARGETS:
    raw = values[name]
    try:
        cloud_val = float(raw)
    except ValueError:
        report("KPI", name, repr(raw), display, False)
        continue
    report("KPI", name, raw, display, abs(cloud_val - target) <= tol)

# Counts: exact match against the 40/12/4/362/270 contract.
for table, target in COUNT_TARGETS:
    raw = integrity.get(f"count.{table}")
    ok = raw is not None and raw.lstrip("+-").isdigit() and int(raw) == target
    report("COUNT", table, raw if raw is not None else "<missing>", target, ok)

# FK orphans: every fct_sales FK must resolve to its dimension; each
# check must be exactly 0.
for column, table in ORPHAN_CHECKS:
    raw = integrity.get(f"orphan.{column}")
    label = f"fct_sales.{column}->{table}.{column}"
    report("ORPHAN", label, raw if raw is not None else "<missing>", 0, is_zero(raw))

# Duplicate primary keys: each key column must be unique; each check
# must be exactly 0.
for label in DUP_CHECKS:
    raw = integrity.get(f"dup.{label}")
    report("DUPPK", label, raw if raw is not None else "<missing>", 0, is_zero(raw))

if failures:
    print(f"parity FAILED: {len(failures)} check(s) failed:")
    for failure in failures:
        print(f"  - {failure}")
    sys.exit(1)

print("parity OK: 6/6 KPIs, 5/5 counts, 0 orphans, 0 duplicate PKs")
PY
then
    exit 1
fi