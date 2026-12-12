# BeanStream P04 — BigQuery load log (Task 5)

Run record for the `bq_load` asset: the five exported P02 marts loaded into the
BigQuery Sandbox dataset `beanstream_marts` (location `US`) with explicit typed
schemas and `--replace`. The project id is supplied only through the `BQ_PROJECT`
environment variable and is redacted here as `$BQ_PROJECT`; it is never committed.

## 📊 Run summary

| Item | Value |
|---|---|
| Asset | `bq_load` (depends on `export_marts`) |
| Dataset | `beanstream_marts` |
| Location | `US` |
| Project | `$BQ_PROJECT` (redacted; from `BQ_PROJECT` env var) |
| Loaded at (UTC) | 2026-12-11T04:17:08Z |
| `bq` version | BigQuery CLI 2.1.41 |
| Tables loaded | 5 (`dim_customer`, `dim_product`, `dim_channel`, `dim_date`, `fct_sales`) |
| Rows total | 688 |
| Billing | BigQuery Sandbox — no billing account attached |

## 🚦 Preflight

- `bq --project_id="$BQ_PROJECT" query --use_legacy_sql=false --format=csv "SELECT 1 AS ok"` → `ok` / `1` (CLI installed and authenticated).
- Billing check: `gcloud billing projects describe "$BQ_PROJECT"` returns `SERVICE_DISABLED` / no permission — the Cloud Billing API is not enabled and no billing account is attached. This is the Sandbox-only state required by the task; the load proceeded.
- Dataset check: `beanstream_marts` already existed in location `US` (empty), so it was reused. The load script reuses a `US` dataset and refuses any non-`US` location.
- Local export: `data/export/manifest.json` validates at 5 tables / 688 rows; the five CSVs are present.
- `make check` → `40/12/4/362/270 (688 total)`, `RESULT: READY FOR TASK 1`.

## 💻 Commands run

```bash
# 1. Create/reuse the US dataset and load the five marts (dimensions first, fact last).
#    Every load uses --replace, --source_format=CSV, --skip_leading_rows=1, and an
#    explicit schema file under bq/schemas/. No project id is stored in the script.
bash scripts/load_marts.sh

# 2. Verify the cloud row counts (count the loaded tables, not the manifest).
bq --project_id="$BQ_PROJECT" query --use_legacy_sql=false --format=csv "
SELECT 'dim_customer' AS table_name, COUNT(*) AS row_count FROM \`$BQ_PROJECT.beanstream_marts.dim_customer\`
UNION ALL SELECT 'dim_product', COUNT(*) FROM \`$BQ_PROJECT.beanstream_marts.dim_product\`
UNION ALL SELECT 'dim_channel', COUNT(*) FROM \`$BQ_PROJECT.beanstream_marts.dim_channel\`
UNION ALL SELECT 'dim_date', COUNT(*) FROM \`$BQ_PROJECT.beanstream_marts.dim_date\`
UNION ALL SELECT 'fct_sales', COUNT(*) FROM \`$BQ_PROJECT.beanstream_marts.fct_sales\`
ORDER BY table_name"

# 3. Verify money/key/date/bool types on the loaded tables.
bq --project_id="$BQ_PROJECT" show --schema --format=prettyjson "$BQ_PROJECT:beanstream_marts.dim_product"
bq --project_id="$BQ_PROJECT" show --schema --format=prettyjson "$BQ_PROJECT:beanstream_marts.fct_sales"
```

## 🔢 Count results (cloud tables)

| table_name | row_count | expected | match |
|---|---:|---:|---|
| dim_channel | 4 | 4 | ✓ |
| dim_customer | 40 | 40 | ✓ |
| dim_date | 362 | 362 | ✓ |
| dim_product | 12 | 12 | ✓ |
| fct_sales | 270 | 270 | ✓ |

Total: **688**. Each name/value pair was checked, not only the sequence.

## 🧬 Schema check (types on the loaded tables)

`bq show --schema` reports the canonical BigQuery type names. `INTEGER` is the
synonym of `INT64` and `BOOLEAN` is the synonym of `BOOL`; the schema files under
`bq/schemas/` declare `INT64`/`BOOL` literally, and BigQuery stores/renders them
as `INTEGER`/`BOOLEAN`. Money is `NUMERIC` (never `STRING`/`FLOAT`), keys and
quantities are integer, dates are `DATE`, and `is_weekend` is boolean.

### `dim_product` (project id redacted)

| field | type | mode |
|---|---|---|
| product_id | INT64 (INTEGER) | NULLABLE |
| product_name | STRING | NULLABLE |
| category | STRING | NULLABLE |
| unit_price | **NUMERIC** | NULLABLE |

### `fct_sales` (project id redacted)

| field | type | mode |
|---|---|---|
| order_item_id | INT64 (INTEGER) | NULLABLE |
| order_id | INT64 (INTEGER) | NULLABLE |
| date_id | INT64 (INTEGER) | NULLABLE |
| customer_id | INT64 (INTEGER) | NULLABLE |
| product_id | INT64 (INTEGER) | NULLABLE |
| channel_id | INT64 (INTEGER) | NULLABLE |
| order_status | STRING | NULLABLE |
| quantity | INT64 (INTEGER) | NULLABLE |
| unit_price | **NUMERIC** | NULLABLE |
| line_amount | **NUMERIC** | NULLABLE |

Spot-checks: `dim_date.month_start` = `DATE`, `dim_date.full_date` = `DATE`,
`dim_date.is_weekend` = `BOOL` (BOOLEAN), `dim_customer.signup_date` = `DATE`.

## 🔁 Second-load (rerun-safety) proof

`bash scripts/load_marts.sh` was run a second time. The script reused the `US`
dataset and reloaded every table with `--replace` (overwrite, never append). The
count query was repeated afterwards and returned the identical results:

| table_name | row_count (1st load) | row_count (2nd load) |
|---|---:|---:|
| dim_customer | 40 | 40 |
| dim_product | 12 | 12 |
| dim_channel | 4 | 4 |
| dim_date | 362 | 362 |
| fct_sales | 270 | 270 |

Counts are unchanged — no duplicates, no appends. `--replace` is what makes the
load rerun-safe.

## ⛓️ Dagster chain evidence

`dagster asset materialize -m orchestration.definitions --select "dbt_build++"`
materialized the three-asset chain in one run:

- `dbt_build` → exit 0, dbt tests `PASS=95 ... TOTAL=95`.
- `export_marts` → exit 0, `rows_total=688 tables=5`.
- `bq_load` → exit 0, `dataset=beanstream_marts location=US rows_total=688
  counts={'dim_channel': 4, 'dim_customer': 40, 'dim_date': 362, 'dim_product': 12,
  'fct_sales': 270}`.

Note on the select expression: in Dagster 1.13.28 each `+` adds one downstream
level, so `dbt_build+` resolves to `{dbt_build, export_marts}` only; `dbt_build++`
resolves to the full three-asset chain `{dbt_build, export_marts, bq_load}` and was
used here. (`parity_gate` and `notify` came later in Tasks 6 and 8; this Task 5 run
proved the load chain.)

The `bq_load` asset attaches dataset, location, per-table counts, `rows_total`
(688), and the load-log path as asset metadata via `context.add_asset_metadata`
(same mechanism as the accepted `dbt_build`/`export_marts` assets), and streams the
load output to `data/runs/bq_load/<run_id>.log` (gitignored). It raises if
`BQ_PROJECT` is unset or the load script exits non-zero.

## 🧯 Failure proof

With `BQ_PROJECT` unset, `bash scripts/load_marts.sh` prints
`BQ_PROJECT is not set. Export the target BigQuery project id in your shell ...`
and exits 1. The `bq_load` asset likewise fails the run with a clear
`RuntimeError` (`environment variable BQ_PROJECT is not set ...`) rather than
passing silently. `bash -n scripts/load_marts.sh` passes.

## ⏳ Sandbox expiry note

This project is BigQuery **Sandbox**: it has no billing account attached, and
Sandbox tables expire **60 days** after creation. The `beanstream_marts` tables
must be re-loaded (re-run `scripts/load_marts.sh`, or materialize `bq_load`) if
the dataset expires or is deleted; verify the current Sandbox limit in the live
Google Cloud docs. Parity (Task 6) compares against these tables, so an expired
dataset would make parity fail for the wrong reason.