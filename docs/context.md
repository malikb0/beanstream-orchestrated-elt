# Context — BeanStream Orchestrated ELT

P04 is the orchestration layer over two published BeanStream predecessors: it schedules and observes the tested P02 marts as they are copied to a P03-style BigQuery Sandbox table set, and refuses to announce success unless every inherited number survives the trip.

## 🧵 Lineage

| Project | Repo | What it handed over |
|---|---|---|
| **P02 — BeanStream dbt** | [github.com/malikb0/beanstream-dbt](https://github.com/malikb0/beanstream-dbt) | The tested PostgreSQL 16 warehouse: five marts (`dim_customer`, `dim_product`, `dim_channel`, `dim_date`, `fct_sales`), 688 rows, and a `dbt build` that passes 95/95 checks. This is the local source of truth in `warehouse.marts`. |
| **P03 — BeanStream Cloud Warehouse** | [github.com/malikb0/beanstream-cloud-warehouse](https://github.com/malikb0/beanstream-cloud-warehouse) | The BigQuery copy and parity design: dataset `beanstream_marts` in `US`, explicit typed schemas, and the six-KPI parity contract. |
| **P04 — this repo** | [github.com/malikb0/beanstream-orchestrated-elt](https://github.com/malikb0/beanstream-orchestrated-elt) | Reads the running P02 container, copies the marts to BigQuery under the P03 contract, gates on parity, and records every run. It does not transform. |

P04 reads the **running** P02 container `beanstream-dbt-postgres-1` from `~/projects/beanstream-dbt`; it does not pin a predecessor commit. Whatever P02 has built and tested is the baseline it orchestrates.

## 📦 Inherited contract

| Artifact | Rows / values | Inherited from (repo + path) | Verified on |
|---|---|---|---|
| `dim_customer` | 40 rows | P02 `beanstream-dbt` · `warehouse.marts.dim_customer` | 2026-12-11 |
| `dim_product` | 12 rows | P02 `beanstream-dbt` · `warehouse.marts.dim_product` | 2026-12-11 |
| `dim_channel` | 4 rows | P02 `beanstream-dbt` · `warehouse.marts.dim_channel` | 2026-12-11 |
| `dim_date` | 362 rows (2024-01-01 → 2024-12-27) | P02 `beanstream-dbt` · `warehouse.marts.dim_date` | 2026-12-11 |
| `fct_sales` | 270 rows (order-line grain) | P02 `beanstream-dbt` · `warehouse.marts.fct_sales` | 2026-12-11 |
| **Total** | **688 rows** | P02 `warehouse.marts` via `data/export/manifest.json` | 2026-12-11 |
| dbt build | 95/95 checks, 0 errors | P02 `dbt build` (invoked by `scripts/dbt_build.sh`) | 2026-12-11 |
| Revenue | 7261.50 | P02/P03 KPI contract (`docs/data-dictionary.md`) | 2026-12-11 |
| Orders | 99 | P02/P03 KPI contract | 2026-12-11 |
| Units | 448 | P02/P03 KPI contract | 2026-12-11 |
| AOV | 73.35 (7261.50 ÷ 99) | P02/P03 KPI contract | 2026-12-11 |
| Cancellation rate | 0.1750 (21 ÷ 120) | P02/P03 KPI contract | 2026-12-11 |
| Customers with orders | 39 | P02/P03 KPI contract | 2026-12-11 |

"Verified on 2026-12-11" means the P04 gate reproduced the value, not that the value was redefined: cloud counts are in [docs/load-log.md](load-log.md) and the six-KPI result is in [docs/parity-report.md](parity-report.md).

## 🔢 Source of every number

| Number | Computed by (file/command) | Owner doc |
|---|---|---|
| Row counts 40 / 12 / 4 / 362 / 270 and 688 total | `scripts/export_marts.sh` writes `data/export/manifest.json`; `./scripts/p02_psql.sh` counts `marts.*` directly; `make check` compares | [Data dictionary](data-dictionary.md) — 🧭 At a glance |
| 95/95 dbt checks | P02 `dbt build`, called by `scripts/dbt_build.sh`; the result is copied into the run metadata | [Data dictionary](data-dictionary.md) — ✅ Verification |
| Revenue, orders, units, AOV, cancellation rate, customers with orders | `sql/kpi_parity.sql` run through `scripts/parity_gate.sh`; baseline targets come from the dictionary | [Data dictionary](data-dictionary.md) — 🧮 Rules and KPI formulas |
| Cloud row counts and the 6/6 + 5/5 parity result | The same gate query against `<BQ_PROJECT>.beanstream_marts` | [Parity report](parity-report.md) and [load log](load-log.md) |

No number on this page is new. Each one traces to a file or command above; the dictionary is the single owner of the values and formulas.

## 🔀 What changed and why

**Nothing was transformed.** P04 reads the five P02 marts exactly as they were built and tested — same models, same columns, same grain, same 688 rows — and re-applies the P03 cloud contract instead of redesigning it.

| P02/P03 already had | P04 adds |
|---|---|
| Tested marts and 95/95 checks | One five-asset job: `dbt_build → export_marts → bq_load → parity_gate → notify` |
| Manual export, load, and parity steps | Schedule and manual trigger, transient-only retries (max 2, 30 s), and a no-retry parity gate |
| A one-off parity proof | A recorded run history, per-run metadata and logs, and a local dry-run notification |
| The cloud contract (`beanstream_marts`, `US`, typed schemas) | The same contract, enforced on every run before any notification |

The reason is scope: P02 and P03 already own the tested data and cloud contracts. Re-modeling them would add work without adding the capability P04 is about — operations, observability, and a hard stop on drift.

## ▶️ How to regenerate

```bash
# 1. Rebuild the tested P02 marts (the source of truth).
cd ~/projects/beanstream-dbt
make up                    # start beanstream-dbt-postgres-1 if it is not running
make raw && make build     # five marts, 95/95 checks

# 2. From P04, re-run the same chain the assets run.
cd ~/projects/beanstream-orchestrated-elt
bash scripts/dbt_build.sh      # wrapper around P02 `dbt build --profiles-dir .`
bash scripts/export_marts.sh   # five CSVs + manifest.json, 688 rows
bash scripts/load_marts.sh     # BigQuery Sandbox load (needs BQ_PROJECT)
bash scripts/parity_gate.sh    # 6/6 KPIs, 5/5 counts, 0 orphans, 0 duplicates

# 3. Read a source table directly (docker exec; no host psql needed).
./scripts/p02_psql.sh -c "SELECT COUNT(*) AS fct_rows FROM marts.fct_sales;"  # 270
```

`scripts/dbt_build.sh`, `scripts/load_marts.sh`, and `scripts/parity_gate.sh` take their P02 path from `P02_DIR` and their container from `P02_CONTAINER`; the defaults are `~/projects/beanstream-dbt` and `beanstream-dbt-postgres-1`. The load and parity steps also need `BQ_PROJECT` exported in the shell.

## ⚠️ Known drift

- **BigQuery Sandbox expiry.** This project is BigQuery Sandbox with no billing account attached, so the `beanstream_marts` tables expire **60 days** after creation. Last checked 2026-12-11, when the dataset was present in `US`. If it expires or is deleted, the parity gate fails for the wrong reason; re-run `scripts/load_marts.sh` (or materialize `bq_load`) before debugging parity. Confirm the current Sandbox limit in the live Google Cloud docs. Source: [load log](load-log.md) — Sandbox expiry note.
- **Predecessor path.** The commands above assume the P02 checkout at `~/projects/beanstream-dbt`. If it lives elsewhere, set `P02_DIR` (and `P02_CONTAINER` if the container name differs) rather than editing the scripts.
