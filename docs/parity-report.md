# BeanStream P04 — Parity report (Task 6)

Run record for the `parity_gate` asset: the BigQuery copy in dataset `beanstream_marts` was proven equal to the tested local marts on six KPIs, five row counts, four FK orphan checks, and five duplicate-PK checks. The project id is supplied only through the `BQ_PROJECT` environment variable and is redacted here as `$BQ_PROJECT`; it never appears in any tracked file.

## ✅ Result

**PASS — 6/6 KPIs, 5/5 counts, 0 orphans, 0 duplicate PKs.** The gate exited 0. A deliberate mismatch (one target changed in a temporary copy) made the gate exit 1, so the gate is a hard stop, not a warning.

## 📊 Six KPIs — baseline vs cloud

Targets are the Task 4 baseline (input contract, `docs/data-dictionary.md`); cloud values are what `sql/kpi_parity.sql` returned from `beanstream_marts.fct_sales` on 2026-12-11.

| KPI | Definition | Scope | Baseline target | Cloud value | Result |
|---|---|---|---:|---:|---|
| revenue | `ROUND(SUM(line_amount), 2)` | non-cancelled | 7261.50 | 7261.5 | PASS |
| orders | `COUNT(DISTINCT order_id)` | non-cancelled | 99 | 99 | PASS |
| units | `SUM(quantity)` | non-cancelled | 448 | 448 | PASS |
| aov | `ROUND(SAFE_DIVIDE(SUM(line_amount), COUNT(DISTINCT order_id)), 2)` | non-cancelled | 73.35 | 73.35 | PASS |
| cancellation_rate | `ROUND(SAFE_DIVIDE(cancelled distinct orders, all distinct orders), 4)` | all rows | 0.1750 | 0.175 | PASS |
| customers_with_orders | `COUNT(DISTINCT customer_id)` | non-cancelled | 39 | 39 | PASS |

BigQuery CSV drops trailing zeros (`7261.50` prints as `7261.5`, `0.1750` as `0.175`), so the gate compares numerically at the contract scale with a half-unit tolerance on the last reported decimal place. `0.175` equals `0.1750` (a fraction, 21 ÷ 120); a percentage-scale value like `17.50` would fail.

## 🔢 Five row counts

| Table | Target | Cloud | Result |
|---|---:|---:|---|
| dim_customer | 40 | 40 | PASS |
| dim_product | 12 | 12 | PASS |
| dim_channel | 4 | 4 | PASS |
| dim_date | 362 | 362 | PASS |
| fct_sales | 270 | 270 | PASS |

Total 688 rows, matching the export manifest.

## 🔗 FK orphan checks (each must be 0)

| Check | Cloud | Result |
|---|---:|---|
| fct_sales.customer_id → dim_customer.customer_id | 0 | PASS |
| fct_sales.product_id → dim_product.product_id | 0 | PASS |
| fct_sales.channel_id → dim_channel.channel_id | 0 | PASS |
| fct_sales.date_id → dim_date.date_id | 0 | PASS |

## 🪪 Duplicate-PK checks (each must be 0)

| Check | Cloud | Result |
|---|---:|---|
| dim_customer.customer_id | 0 | PASS |
| dim_product.product_id | 0 | PASS |
| dim_channel.channel_id | 0 | PASS |
| dim_date.date_id | 0 | PASS |
| fct_sales.order_item_id | 0 | PASS |

`order_id` is a degenerate dimension and repeats by design; it is deliberately **not** tested for uniqueness.

## 🧪 Method

- **Cancelled filter.** Revenue, orders, units, AOV, and customers-with-orders use `order_status <> 'cancelled'`; cancelled lines stay in `fct_sales` (21 cancelled orders, 40 cancelled lines) and are filtered in the query, never deleted. Cancellation rate deliberately uses all rows: cancelled distinct orders ÷ all distinct orders.
- **Distinct counts.** Orders, cancellation rate, and customers use `COUNT(DISTINCT ...)` so a multi-line order counts once; `order_item_id` stays the fact grain.
- **SAFE_DIVIDE and ROUND.** Both divisions go through `SAFE_DIVIDE`; `ROUND` fixes the scale at 2 dp for revenue/AOV and 4 dp for cancellation rate. Money stays `NUMERIC` end to end — no float arithmetic.
- **Numeric comparison at the contract scale.** Cloud CSV values are compared to the targets as numbers with a half-unit tolerance on the last reported decimal (0.005 for 2 dp, 0.00005 for 4 dp, exact for integers), which accepts BigQuery's trailing-zero dropping and rejects a wrong scale.
- **Hard fail, no retries.** The script exits 1 on any mismatch; the Dagster asset raises on a non-zero gate exit and also raises if a zero exit did not carry the full 6+5+4+5 PASS set. A mismatch is debugged, never papered over, and the baseline targets are never edited to make a run pass.
- **Query transport.** The KPI SQL is piped to `bq query` on stdin: the bq CLI parses argv as flags and rejects a query whose first line is a `--` comment, so the commented SQL file cannot be passed as an argument.

## 💻 Commands run

```bash
# Preflight
python3 -c "import json; m=json.load(open('data/export/manifest.json')); ..."   # 5 tables / 688 rows
export BQ_PROJECT="${BQ_PROJECT:-$(gcloud config get-value project 2>/dev/null)}"
bq --project_id="$BQ_PROJECT" query --use_legacy_sql=false --format=csv \
  "SELECT COUNT(*) AS fct_rows FROM \`$BQ_PROJECT.beanstream_marts.fct_sales\`"  # -> 270
make check                                                                        # -> 688 rows

# 1. KPI query, once manually (also written by the gate on every run)
bq --project_id="$BQ_PROJECT" query --use_legacy_sql=false --format=csv < sql/kpi_parity.sql > data/parity/cloud_kpis.csv

# 2. The gate
bash scripts/parity_gate.sh; echo "parity exit=$?"                                # -> parity exit=0

# 3. Deliberate mismatch proof: temporary copy with revenue target 7261.50 -> 7261.51
#    (script + sql copied to a scratch dir, sed applied to the copy only)
bash /tmp/parity_mismatch_proof/scripts/parity_gate.sh; echo "exit=$?"            # -> exit=1, see below
bash scripts/parity_gate.sh; echo "parity exit=$?"                                # -> real script still 0

# 4. Four-asset chain (Dagster 1.13.28: --select "dbt_build+" resolves only one level
#    downstream and -w workspace.yaml is rejected by asset materialize, so the module
#    form with +++ is used)
.venv/bin/dagster asset materialize -m orchestration.definitions --select "dbt_build+++"

# 5. Post-checks
make check                                                                        # -> 688 rows
.venv/bin/dagster definitions validate -w workspace.yaml                          # -> exit 0
```

## 🚫 Deliberate mismatch proof

A temporary copy of `scripts/parity_gate.sh` with one target changed (revenue `7261.50` → `7261.51`) was run against the same cloud data. The gate failed loudly instead of warning and continuing:

```text
KPI revenue: cloud=7261.5 target=7261.51 FAIL
...
parity FAILED: 1 check(s) failed:
  - KPI revenue: cloud=7261.5 != target=7261.51
mismatch-proof exit=1
```

The real script (targets untouched) re-ran afterwards and still exited 0 with `parity OK: 6/6 KPIs, 5/5 counts, 0 orphans, 0 duplicate PKs`. The temporary copy was deleted; no baseline file was edited.

## ⛓️ Four-asset chain result

`.venv/bin/dagster asset materialize -m orchestration.definitions --select "dbt_build+++"` materialized the four assets in order, RUN_SUCCESS:

| Asset | Evidence |
|---|---|
| dbt_build | `Done. PASS=95 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=95` |
| export_marts | `export OK: 5 tables, 688 rows` |
| bq_load | `load OK: 5 tables loaded`, counts 40/12/4/362/270 |
| parity_gate | `parity OK: 6/6 KPIs, 5/5 counts, 0 orphans, 0 duplicate PKs`; asset metadata `kpi_passed=6/6`, `counts_passed=5/5`, orphan/duplicate results, `report_path=docs/parity-report.md`, run log under `data/runs/parity_gate/` |

## 📝 Porting note

BigQuery's CSV output drops trailing zeros (`0.1750` → `0.175`, `7261.50` → `7261.5`), so the gate compares numerically at the contract scale — a fraction at 4-dp tolerance for cancellation rate — rather than by string equality, which keeps `0.175` passing while `17.50` fails.

## 📦 Generated artifacts (gitignored)

- `data/parity/cloud_kpis.csv` — the KPI query's header + one row, rewritten on every gate run.
- `data/runs/parity_gate/<run_id>.log` — the full gate output per Dagster run.