# Data — BeanStream Orchestrated ELT

This folder holds the generated export, parity, and run artifacts for the orchestrated BeanStream pipeline.

## 📦 What is here

| Directory | What lives there | Git handling |
|---|---|---|
| `data/export/` | Five generated mart CSVs plus `manifest.json` from the export asset | Ignored except `.gitkeep` |
| `data/parity/` | Generated cloud KPI output from the parity gate | Ignored except `.gitkeep` |
| `data/runs/` | Per-run command logs and artifact metadata | Ignored except `.gitkeep` |
| `data/notifications/` | Local dry-run notification records | Ignored except `.gitkeep` |

The column-level contract is in the [data dictionary](../docs/data-dictionary.md).

## 🎬 What each stage leaves behind

Each stage writes a small, inspectable artifact. Together they let a reviewer follow one run from the local build to the cloud check without trusting a screenshot.

| Artifact | What it is | Why it exists | What it proves |
|---|---|---|---|
| Export manifest (`data/export/manifest.json`) | Five CSV file names with row count, byte size, SHA-256, and column list from `export_marts`. | It is the fixed contract between the local export and the cloud load, so the load reads exactly the files the export validated. | The five marts were exported once, completely, and the files the load used are the files the exporter produced. |
| Parity outputs (`data/parity/cloud_kpis.csv`) | The six cloud KPI values written by the `parity_gate` run. | The gate compares these numbers with the inherited P02/P03 targets instead of eyeballing BigQuery. | The cloud tables still carry the same revenue, orders, units, AOV, cancellation rate, and customer count as the source. |
| Run records (`data/runs/<asset>/`) | Per-run command output and metadata written by each Dagster asset. | A failed run needs the command, exit code, and log path, not just a red square in the UI. | The run can be reconstructed and debugged after the fact, including retry attempts and the final status. |
| Notification records (`data/notifications/`) | Local dry-run records with run ID, status, and parity summary from `notify`. | A real channel is out of scope, but the "what was announced" step still needs an audit trail. | The notifier wrote only after parity passed, and it reported the run it actually observed. |

These files are **evidence, not source**. The source of truth is the P02 warehouse and the P04 code that reproduces it; deleting a generated file loses the proof of a past run, not the data itself. They are gitignored because they are run-specific, can be large, and go stale the moment the pipeline changes. Re-running the matching asset recreates them; editing them by hand would fake a result the pipeline did not produce.

## 🔤 Source and provenance

The source is the P02 synthetic dataset, seed 42, 2024, read from PostgreSQL 16 `warehouse.marts` through the running P02 container `beanstream-dbt-postgres-1` via `docker exec`. Start it from `~/projects/beanstream-dbt` with `make up`.

| Item | Value |
|---|---|
| Source | P02 synthetic CSVs, seed 42, 2024 |
| Local warehouse | `warehouse.marts`, PostgreSQL 16 |
| Predecessor path | `~/projects/beanstream-dbt` |
| Predecessor repo | [github.com/malikb0/beanstream-dbt](https://github.com/malikb0/beanstream-dbt) |
| Cloud contract | BigQuery Sandbox dataset `beanstream_marts`, location `US` |
| Predecessor cloud repo | [github.com/malikb0/beanstream-cloud-warehouse](https://github.com/malikb0/beanstream-cloud-warehouse) |

The data is synthetic and contains no real people. The code is MIT, 2026; the data is synthetic.

## 📊 Row counts

Five marts, 688 rows in total. These counts are reconciliation targets inherited from P02/P03 — and they are now measured P04 results as well: the BigQuery load verified them in the cloud ([docs/load-log.md](../docs/load-log.md)), and the parity gate re-verified them together with all six KPIs ([docs/parity-report.md](../docs/parity-report.md)).

| Table | Grain | Expected rows |
|---|---|---:|
| `dim_customer` | one customer | 40 |
| `dim_product` | one product | 12 |
| `dim_channel` | one channel | 4 |
| `dim_date` | one day | 362 |
| `fct_sales` | one order line | 270 |
| **Total** | **five marts** | **688** |

## 🔐 Licence and privacy

- Code: MIT, 2026.
- Data: synthetic, 2024, seed 42.
- No real people, personal data, or production records are present.

## 🚫 What is not committed

- GCP project IDs; `BQ_PROJECT` supplies the project at run time.
- Credentials, tokens, `.env` files, and service-account keys.
- Generated exports, manifests, parity CSVs, run logs, and notification records.

The generated files are reproducible by the export, load, and parity assets and must not be hand-edited.
