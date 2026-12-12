# Run Contract — BeanStream Orchestrated ELT

> **Status:** implemented and verified. Every asset, the schedule, and the notification below are built and exercised end-to-end; [STATUS.md](../STATUS.md) owns the live state.

## 🧭 Purpose

This document defines the operational contract for a five-asset orchestration chain that moves verified marts from P02 (PostgreSQL) through P03 (BigQuery cloud copy) to P04 (local orchestration and parity validation). The chain ends with a hard parity gate: if local counts or KPIs disagree with BigQuery, the run fails immediately. This is not an optional warning; it is a deterministic check for data integrity across environments, and any mismatch must be investigated before downstream consumption.

## 🕸️ Asset Graph

| Asset key | Upstream | P04 owns | Input | Output | On failure | Status |
|---|---|---|---|---|---|---|
| dbt_build | P02 container (beanstream-dbt-postgres-1) and dbt project | Invoking the build command, recording exit code and metadata | Read-only access to PostgreSQL 16 via Docker host port 5434 | Exit code (0 = success) and test result 95/95 | Fail the run; no export | `implemented` |
| export_marts | dbt_build | CSV files, manifest export, filesystem write | Five marts in PostgreSQL (marts.dim_customer, dim_product, dim_channel, dim_date, fct_sales) + dbt project root | data/export/*.csv and data/export/manifest.json | Fail the run; no load | `implemented` |
| bq_load | export_marts | BigQuery dataset creation and typed table loading via the `bq` CLI | CSV files and manifest from export; explicit schemas in bq/schemas/ | Five BigQuery tables in dataset beanstream_marts (US) | Fail the run; no parity | `implemented` |
| parity_gate | bq_load | KPI aggregation, count verification, FK orphan checks, duplicate-PK checks | Local target counts from export + cloud table metadata and sample aggregates | docs/parity-report.md, data/parity/cloud_kpis.csv, and exit code (0 = pass) | Fail the run; no notification | `implemented` |
| notify | parity_gate | Local dry-run record only | Run ID (Dagster-generated), status, parity summary counts and KPIs | data/notifications/run_<run_id>.json | Fail the run; keep all evidence intact | `implemented` |

## 🚧 Boundaries

**P04 owns:**
- Invoking commands in a reproducible local environment
- Reading from P02 via Docker host port 5434 (no direct schema edits)
- Writing CSVs and manifests to ~/projects/beanstream-orchestrated-elt/data/export
- Creating BigQuery tables with the `bq` CLI using the caller's authenticated project via `BQ_PROJECT`
- Aggregating KPIs deterministically from either local or cloud data
- Recording run metadata for observability in this repository only

**P02 owns (read-only predecessors):**
- The five marts and their exact column definitions as documented in docs/data-dictionary.md
- Row counts, primary keys, foreign key relationships, and business logic for KPI computation
- Test results (95/95) produced by P02's dbt test suite

**P03 owns (read-only predecessors):**
- The BigQuery dataset beanstream_marts in location US with the same five table names and schema
- Cloud query latency, cache behavior, and per-query cost as context only
- Parity targets that P04 must validate against each run

What is not owned: Any transform logic inside marts (belongs to P02), any cloud infrastructure provisioning or IAM policy management (outside this repo's scope). This contract deliberately names the read-only boundary so that no later task silently assumes ownership of an upstream project.

## 📜 Data Contracts

### Five Marts — Source Facts from P02
| Mart | Grain | Key | Rows | Columns |
|---|---|---|:--:|---|
| dim_customer | one customer | customer_id | 40 | full_name, email, city, country, signup_date |
| dim_product | one product | product_id | 12 | product_name, category, unit_price |
| dim_channel | one channel | channel_id | 4 | channel (app=1, partner=2, retail=3, web=4) |
| dim_date | one day | date_id | 362 | full_date, year, quarter, month, month_name, day, day_of_week, day_name, is_weekend, month_start |
| fct_sales | one order line | order_item_id | 270 | order_id, date_id, customer_id, product_id, channel_id, order_status, quantity, unit_price, line_amount |

Expected totals: five marts, 688 rows. P02 dbt build produces 95/95 tests passing. Column definitions are recorded in the [data dictionary](data-dictionary.md).

### KPI Targets — Source Facts from P03
| Metric | Target |
|---|:--|
| Revenue (non-cancelled line_amount sum) | 7,261.50 |
| Orders (distinct non-cancelled order_id) | 99 |
| Units sold (quantity sum for non-cancelled) | 448 |
| AOV (revenue / orders, rounded to cents) | 73.35 |
| Cancellation rate (cancelled distinct orders ÷ all distinct orders, four decimals) | 0.1750 |
| Customers with orders (distinct non-cancelled customer_id) | 39 |

These six numbers are the reconciliation baseline; any deviation must be investigated before the run is considered successful.

### Foreign Key and Duplicate Checks — Reconciliation Rules
- Orphan checks (four): zero rows in fct_sales.date_id, fct_sales.customer_id, fct_sales.product_id, and fct_sales.channel_id that do not exist in their respective dimension tables dim_date, dim_customer, dim_product, and dim_channel (counts only; no null propagation).
- Duplicate PK checks (five): dim_customer.customer_id, dim_product.product_id, dim_channel.channel_id, dim_date.date_id, and fct_sales.order_item_id must each appear exactly once. Any violation fails the run.

## ⚖️ Reconciliation

The parity gate validates these five counts, six KPIs, four orphan checks, and five duplicate-PK checks against BigQuery's cloud tables after load. A mismatch is a hard failure — it signals either a data defect (wrong grain, stale table), a logic error in the export/load path, or an environment drift that must be fixed before any business decision is made.

| Check type | Quantity |
|---|:--|
| Row counts per mart | 5 |
| KPI targets | 6 |
| FK orphan checks (3 dimensions + fact) | 4 |
| Duplicate PK checks (5 marts) | 5 |
| Total | 20 |

## 🔁 Retry Policy

- dbt_build, export_marts, and bq_load: up to 2 retries, with a 30-second delay between attempts. These three steps involve transient network or filesystem conditions that may resolve on retry.
- parity_gate: no retries. A mismatch is deterministic — the data or logic disagrees — so repeating the same check only delays detection and risks masking a real defect as "retry noise".
- notify: at most 1 retry for local filesystem write failures. The notification itself has no downstream impact if it fails once, but evidence must be preserved.

## 🛑 Failure Semantics

| What happens | Consequence |
|---|---|
| dbt_build exits non-zero or tests fail | Run terminates; export and all downstream steps are skipped |
| Export fails (file write error, schema mismatch) | No BigQuery load occurs; parity gate is not reached |
| Load fails (BigQuery quota, malformed CSV, column type error) | Parity checks do not run; operator sees the exact exit code and command output |
| parity_gate detects any KPI/count/orphan/duplicate-PK mismatch | Run terminates immediately; notification step does not execute |
| Any asset fails after retry exhaustion | The failed asset names itself, reports the last command, its exit code, and a one-line summary of what must be done next (e.g., "verify the P02 dbt command and log path" or "verify export CSV column headers match the manifest") |

What stops the chain: parity_gate is the final gate. If it passes, the run succeeds; if it fails, no notification is sent and the operator must resolve the mismatch before proceeding.

What is safe to rerun: dbt_build, export_marts, and bq_load are safe to rerun after a transient failure because each rebuilds or overwrites its own output. parity_gate is safe to rerun only after the underlying data, export, or load defect is fixed. notify may be rerun to rewrite the local dry-run record.

## 🗓️ Schedule Intent

- Frequency: once per day at 06:00 Asia/Karachi (UTC+5)
- Environment: local development only — this is not a production SLA; schedules are stopped by default in Dagster and started manually when needed
- Timezone handling: all timestamps recorded in UTC, converted to Asia/Karachi for human-readable reporting only

## 📣 Notification Contract

Notifications are local dry-run records only. No email, Slack webhook, or external channel is configured.

| Field | Description |
|---|---|
| run_id | Dagster-generated run ID (UUID) |
| status | one of: success, retry_exhausted, parity_mismatch |
| asset_summary | JSON array with key, attempt count, and final status for each asset in order |
| counts | { dim_customer, dim_product, dim_channel, dim_date, fct_sales } — row counts from local export |
| kpi_summary | { revenue, orders, units, aov, cancellation_rate, customers_with_orders } — target vs actual if parity ran; otherwise empty object |
| parity_result | one of: passed, mismatch, with optional { mismatch_type } (e.g., "KPI_revenue", "orphan_dim_customer") |

The local record proves the notification contract works without storing credentials or sending real messages.

## 🔍 Run Metadata — Observability Fields

Every asset must append these fields to its run metadata so that operators and analysts can trace a failure back to an exact command, environment snapshot, and evidence path:

| Field | Format |
|---|---|
| run_id | Dagster UUID |
| asset_key | e.g., dbt_build, export_marts |
| start_time | ISO 8601 UTC timestamp |
| end_time | ISO 8601 UTC timestamp (null if failed early) |
| command | The exact shell or Python command executed |
| exit_code | Integer; null for non-command assets like notify |
| evidence_path | Repository-relative subpath, or a `~/projects/...` path, for logs, CSVs, manifests, and parity reports generated by this asset |

## 🚫 Out of Scope

- Production deployment (Docker Compose production stack, Kubernetes jobs, cloud-native scheduling)
- Real alerting channels (email SMTP credentials, Slack webhook URLs, PagerDuty integrations)
- Streaming or real-time ingestion from Kafka/Pulsar sources
- BI dashboards and ad-hoc analysis tools on top of BigQuery
- New transforms beyond the five verified marts documented in P02
- Claims about scale handling; this contract assumes batch processing at current volume levels only

## ❓ Open Questions

| Question | Default (if not confirmed) |
|---|---|
| Which dbt command should `dbt_build` invoke? | `dbt build --profiles-dir .` from the P02 checkout; no `--models` or `--full-refresh` flag in the first implementation |
| Should the export step be full or incremental? | Full export of all five marts every run; no incremental export |
| What is the BigQuery project ID for Sandbox testing? | Injected via `BQ_PROJECT` at runtime; dataset `beanstream_marts` in `US`; no project ID in the repo |
