#!/usr/bin/env bash
# BeanStream P04 export of the five P02 marts to CSV plus a checksum
# manifest (Task 4).
# Dependency: the P02 container beanstream-dbt-postgres-1 must already be
# running (scripts/p02_psql.sh checks it). Each mart is read with
# COPY ... TO STDOUT (FORMAT csv, HEADER true) through scripts/p02_psql.sh,
# written to data/export/<table>.csv, then validated (headers, primary-key
# order, row counts, the 688-row contract, UTF-8/LF/no-BOM) and
# data/export/manifest.json is written last with rows, bytes, sha256, and
# columns per table.
# Formatting contract: ISO YYYY-MM-DD dates, lowercase true/false booleans
# (CASE WHEN, never psql's t/f), money exactly as stored with two decimals,
# fct_sales not pre-filtered (all 270 lines, cancellations included).
# Prints "export OK: 5 tables, 688 rows" on success; exits non-zero on any
# error so the Dagster asset can fail the run.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PSQL="$REPO_ROOT/scripts/p02_psql.sh"
EXPORT_DIR="$REPO_ROOT/data/export"

if ! command -v python3 >/dev/null 2>&1; then
    printf 'missing dependency: python3 (needed to build and validate the manifest)\n' >&2
    exit 1
fi

if [ ! -f "$PSQL" ]; then
    printf 'missing helper: scripts/p02_psql.sh\n' >&2
    exit 1
fi

mkdir -p "$EXPORT_DIR"

printf 'exporting five P02 marts to data/export\n'

# dim_customer: 40 rows, ordered by customer_id, signup_date as ISO date.
"$PSQL" -c "
COPY (
    SELECT customer_id, full_name, email, city, country, signup_date
    FROM marts.dim_customer
    ORDER BY customer_id
) TO STDOUT WITH (FORMAT csv, HEADER true)" > "$EXPORT_DIR/dim_customer.csv"

# dim_product: 12 rows, ordered by product_id; unit_price is numeric(10,2)
# and prints with exactly two decimals as stored.
"$PSQL" -c "
COPY (
    SELECT product_id, product_name, category, unit_price
    FROM marts.dim_product
    ORDER BY product_id
) TO STDOUT WITH (FORMAT csv, HEADER true)" > "$EXPORT_DIR/dim_product.csv"

# dim_channel: 4 rows, ordered by channel_id.
"$PSQL" -c "
COPY (
    SELECT channel_id, channel
    FROM marts.dim_channel
    ORDER BY channel_id
) TO STDOUT WITH (FORMAT csv, HEADER true)" > "$EXPORT_DIR/dim_channel.csv"

# dim_date: 362 rows, ordered by date_id. is_weekend is forced to lowercase
# true/false (raw COPY would emit t/f); month_start is stored as a timestamptz
# holding midnight UTC and is exported as an ISO date via an explicit UTC
# conversion that does not depend on the session timezone.
"$PSQL" -c "
COPY (
    SELECT date_id, full_date, year, quarter, month, month_name, day,
           day_of_week, day_name,
           CASE WHEN is_weekend THEN 'true' ELSE 'false' END AS is_weekend,
           to_char(month_start AT TIME ZONE 'UTC', 'YYYY-MM-DD') AS month_start
    FROM marts.dim_date
    ORDER BY date_id
) TO STDOUT WITH (FORMAT csv, HEADER true)" > "$EXPORT_DIR/dim_date.csv"

# fct_sales: 270 rows, ordered by order_item_id, NOT pre-filtered -
# cancellations stay in the export. unit_price and line_amount are exported
# exactly as stored (both verified to carry two decimals); no recomputation.
"$PSQL" -c "
COPY (
    SELECT order_item_id, order_id, date_id, customer_id, product_id,
           channel_id, order_status, quantity, unit_price, line_amount
    FROM marts.fct_sales
    ORDER BY order_item_id
) TO STDOUT WITH (FORMAT csv, HEADER true)" > "$EXPORT_DIR/fct_sales.csv"

# Validate the five CSVs against the contract and write manifest.json only
# when all of them agree; a failure here exits non-zero before the manifest
# is (re)written, so a stale manifest can never describe unvalidated files.
python3 - "$EXPORT_DIR" <<'PY'
import csv
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

export_dir = Path(sys.argv[1])
expected = {
    "dim_customer": (40, ["customer_id", "full_name", "email", "city", "country", "signup_date"]),
    "dim_product": (12, ["product_id", "product_name", "category", "unit_price"]),
    "dim_channel": (4, ["channel_id", "channel"]),
    "dim_date": (362, ["date_id", "full_date", "year", "quarter", "month", "month_name",
                        "day", "day_of_week", "day_name", "is_weekend", "month_start"]),
    "fct_sales": (270, ["order_item_id", "order_id", "date_id", "customer_id", "product_id",
                        "channel_id", "order_status", "quantity", "unit_price", "line_amount"]),
}

def fail(message):
    raise SystemExit(f"export validation failed: {message}")

tables = {}
total = 0
for name, (rows, columns) in expected.items():
    path = export_dir / f"{name}.csv"
    if not path.is_file():
        fail(f"{name}: {path} missing")
    payload = path.read_bytes()
    if payload.startswith(b"\xef\xbb\xbf"):
        fail(f"{name}: BOM detected")
    if b"\r" in payload:
        fail(f"{name}: CR byte found; line endings must be LF")
    try:
        payload.decode("utf-8")
    except UnicodeDecodeError as exc:
        fail(f"{name}: not valid UTF-8 ({exc})")
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.reader(handle)
        header = next(reader)
        data_rows = list(reader)
    if header != columns:
        fail(f"{name}: header {header} != {columns}")
    if len(data_rows) != rows:
        fail(f"{name}: {len(data_rows)} data rows != {rows}")
    keys = []
    for row in data_rows:
        if len(row) != len(columns):
            fail(f"{name}: row width {len(row)} != {len(columns)}")
        try:
            keys.append(int(row[0]))
        except ValueError:
            fail(f"{name}: primary key {row[0]!r} is not an integer")
    if keys != sorted(keys):
        fail(f"{name}: rows are not ordered by primary key")
    if len(set(keys)) != len(keys):
        fail(f"{name}: duplicate primary keys")
    tables[name] = {
        "file": f"{name}.csv",
        "rows": len(data_rows),
        "bytes": len(payload),
        "sha256": hashlib.sha256(payload).hexdigest(),
        "columns": columns,
    }
    total += len(data_rows)

if total != 688:
    fail(f"total data rows {total} != 688")

manifest = {
    "source": "postgres:marts (P02 warehouse via scripts/p02_psql.sh)",
    "exported_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "tables": tables,
}
(export_dir / "manifest.json").write_text(
    json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
)
PY

printf 'export OK: 5 tables, 688 rows\n'