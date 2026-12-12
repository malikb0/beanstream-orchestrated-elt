# BeanStream Orchestrated ELT

Schedule and observe the tested BeanStream chain — `dbt build → export marts → BigQuery load → parity gate → notify` — in a local Dagster instance, with retries, run history, a hard parity gate, and a runbook. This repository is **build complete and published**: all five stations are wired, the full chain passes end-to-end over the 688-row contract with a hard parity gate (6/6 KPIs, 5/5 counts), and the public repo is live at [github.com/malikb0/beanstream-orchestrated-elt](https://github.com/malikb0/beanstream-orchestrated-elt).

[![Dagster](https://img.shields.io/badge/Dagster-local-654FF0)](https://dagster.io/)
[![dbt](https://img.shields.io/badge/dbt-1.12.6-FF694A)](https://www.getdbt.com/)
[![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL-16-4169E1)](https://www.postgresql.org/)
[![BigQuery Sandbox](https://img.shields.io/badge/BigQuery-Sandbox-4285F4)](https://cloud.google.com/bigquery/docs/sandbox)
[![status published](https://img.shields.io/badge/status-published-brightgreen)](#status)
[![licence MIT](https://img.shields.io/badge/licence-MIT-blue)](LICENSE)

> **Original work.** An independent Dagster orchestration learning project over the synthetic BeanStream retailer (2024, seed 42). It builds on the published [P02 dbt project](https://github.com/malikb0/beanstream-dbt) and the [P03 cloud warehouse lift](https://github.com/malikb0/beanstream-cloud-warehouse). No client data, employer code, or vendor affiliation.

> **Social preview:** [`assets/og-orchestrated-elt.png`](assets/og-orchestrated-elt.png) — the 1200×630 Open Graph card for this repository.

![Architecture poster: the five stations on one line — dbt_build, export_marts, bq_load, parity_gate, notify — with the parity gate marked as a hard gate](assets/poster-orchestration.png)

*Caption: the five-station line, drawn to the project's visual tokens. Orange marks the parity gate, the only go/no-go moment; green marks the PASS verdict. The notifier sits downstream of the gate, so a failed parity cannot announce success. Source: [`assets/poster-orchestration.svg`](assets/poster-orchestration.svg).*

**Jump to:** [Why this project exists](#why) · [Architecture](#architecture) · [A run, start to finish](#run) · [Data model](#data-model) · [Quickstart](#quickstart) · [Result or contract](#contract) · [Status](#status) · [Data](#data) · [What is inside](#inside) · [Decisions](#decisions) · [Limits](#limits) · [What I would do next](#next) · [Documentation map](#documentation-map) · [Licence](#licence)

<a id="why"></a>
## 🧠 Why this project exists

P02 is the kitchen: five tested marts, 688 rows, 95/95 checks. P03 is the delivery route: a BigQuery copy and a parity proof that the numbers survived the trip. Both work, but the analyst is still the scheduler — running the dbt build, the export, the cloud load, the parity check, and the team message by hand. Nobody can see from one place whether today's marts and cloud copy are current, and when a step breaks the business usually notices before the analyst does.

P04 is the operations layer around that same chain: when it runs, in what order, what happens on failure, and how the operator proves it. "Orchestrated" here does not mean new transforms or a new warehouse. It means one trigger, a visible dependency graph, a flight recorder of every run, retries only for transient command failures, and a hard parity gate that refuses to ship a wrong number just because it arrived on time.

<a id="architecture"></a>
## 🏗️ Architecture

```mermaid
flowchart LR
    P02["P02 PostgreSQL 16<br/>beanstream-dbt-postgres-1<br/>5 marts · 688 rows"]
    DBT["dbt_build<br/>dbt build · 95/95 checks"]
    EXP["export_marts<br/>5 CSVs + manifest"]
    BQ["bq_load<br/>beanstream_marts · US"]
    PAR["parity_gate<br/>6 KPIs · 5 counts<br/>0 orphans · 0 duplicate keys"]
    NOTIFY["notify<br/>local dry-run log"]
    RUNLOG["Dagster run history<br/>logs · retries · metadata"]
    REPORT["Parity report<br/>data/parity + docs"]

    P02 -->|"reads marts"| DBT
    DBT -->|"95/95 pass"| EXP
    EXP -->|"CSV + checksum manifest"| BQ
    BQ -->|"typed tables"| PAR
    PAR -->|"PASS"| NOTIFY
    PAR -->|"evidence"| REPORT
    DBT --> RUNLOG
    EXP --> RUNLOG
    BQ --> RUNLOG
    PAR --> RUNLOG
    NOTIFY --> RUNLOG
```

*Caption: Dagster is the control plane. It calls the tested P02 build, owns the export, load, and parity gates, stops the chain when a number disagrees, and records every run. The only notification in scope is a local dry-run log.*

The pipeline is deliberately split into five assets:

| Asset | Depends on | Owns | Fails the run when |
|---|---|---|---|
| `dbt_build` | P02 container and dbt project | Invoking P02's `dbt build` and recording the check result | The dbt command exits non-zero |
| `export_marts` | `dbt_build` | Five CSVs plus a checksum manifest | A row count, header, checksum, or formatting rule is wrong |
| `bq_load` | `export_marts` | Dataset creation and five typed table loads | The dataset location, schema, or row count is wrong |
| `parity_gate` | `bq_load` | Six KPIs, five counts, four orphan checks, five duplicate-key checks | Any comparison disagrees |
| `notify` | `parity_gate` | A local dry-run notification record | The record cannot be written |

The chain is intentionally linear: a later asset never runs on a failed earlier asset, and the notifier cannot announce success before the parity gate passes.

<a id="run"></a>
## 🎬 A run, start to finish

This walkthrough is now a recorded run: the full five-station chain has been exercised inside Dagster and passed the hard parity gate. One trigger starts a single line, and each station depends on the one before it.

| # | Station | What it does | What the owner sees | If it fails |
|---|---|---|---|---|
| 1 | `dbt_build` | Calls P02's tested `dbt build` and records the 95/95 result | Build log, exit code, and check count in run metadata | Run stops; export never starts |
| 2 | `export_marts` | Writes five CSVs and a checksum manifest for the 688-row contract | Export log, row/byte/hash summary, and manifest path | Run stops; nothing is loaded |
| 3 | `bq_load` | Creates or reuses `beanstream_marts` in `US` and loads five typed tables | Load log, five counts, and dataset/location | Run stops; parity never runs |
| 4 | `parity_gate` | Recomputes six KPIs plus all count, orphan, and duplicate checks, then compares them to the target | Per-check PASS/FAIL lines and a parity report | Hard stop; notify never runs |
| 5 | `notify` | Writes a local dry-run record of run ID, status, and parity summary | A record under `data/notifications/` | Run fails and keeps the evidence |

A failed station stops the line: downstream assets do not run, so a half-finished day cannot be mistaken for a delivered one. Retries are reserved for transient command failures on the first three stations — never for a wrong number. If `parity_gate` disagrees, the run fails immediately, because a wrong number delivered on time is worse than a late number. Dagster is the control room and flight recorder: the graph shows what depends on what, and run history holds the logs, metadata, attempts, and final status.

![RUN A: one end-to-end run, all five assets materialized, green parity, notification record written](screenshots/02-successful-run.png)

*Caption: RUN A (`07968490`) — one trigger, all five stations materialized on first attempt, parity green, and the dry-run notification record written. Local paths are redacted.*

<a id="data-model"></a>
## 🔗 Data model

Four dimensions — `dim_customer`, `dim_product`, `dim_channel`, and `dim_date` — describe one fact, `fct_sales`, at order-line grain. `order_id` is a degenerate dimension and is never joined. The grain, keys, columns, ERD, sample rows, and KPI formulas live in [docs/data-dictionary.md](docs/data-dictionary.md).

<a id="quickstart"></a>
## 🚀 Quickstart

```bash
cd ~/projects/beanstream-orchestrated-elt
make setup    # one-time: create .venv and install requirements
make check    # verify repo, Python, Dagster, the P02 container, and the 688-row marts
```

For first run, everyday commands, reset/rebuild, change recipes, and troubleshooting, read [docs/guide.md](docs/guide.md).

<a id="contract"></a>
## 🎯 Result or contract

Every station is measured: the table below mixes contracts with the results the verified chain produced.

| Stage | Contract | Status |
|---|---|---|
| `dbt_build` | P02 `dbt build` exits 0 and records **95/95** checks with `ERROR=0` | `verified` — materializes 95/95, ERROR=0 in Dagster |
| `export_marts` | Five CSVs plus `manifest.json`, **688 rows**, exact headers, PK order, ISO dates, lowercase booleans, 2-decimal money | `verified` — validator prints `manifest OK: 5 tables, 688 rows` |
| `bq_load` | Dataset `beanstream_marts` in `US`, five typed tables at **40 / 12 / 4 / 362 / 270** | `verified` — five typed tables loaded; `dim_date.month_start` typed `DATE`, money `NUMERIC` |
| `parity_gate` | **6/6** KPIs, **5/5** counts, four orphan checks at **0**, five duplicate-PK checks at **0**; fails the run on mismatch | `verified` — PASS 6/6, 5/5, 0, 0; deliberate mismatch → exit 1 |
| `notify` | Local dry-run record with run ID, status, and parity summary; no real credentials | `verified` — dry-run record written for the full-chain run |
| Retry drill | Three attempts on an injected transient failure, final `FAILURE`, then a clean recovery run | `done` — four drills recorded in `docs/failure-drills.md` |
| Schedule | A local daily schedule with an explicit timezone, stopped by default | `done` — `beanstream_daily`, 06:00 Asia/Karachi, stopped by default |
| Runbook | Normal run, failure, retry, recovery, BigQuery expiry, pause/resume | `done` — `docs/runbook.md` |

The six KPI targets and the values P04 reproduced are owned by [docs/data-dictionary.md](docs/data-dictionary.md) and proven in [docs/parity-report.md](docs/parity-report.md); the gate returned **6/6 PASS**.

<a id="status"></a>
## ✅ Status

**Published and build-complete:** the full five-asset chain is verified end-to-end with parity PASS, and the repo is live at [github.com/malikb0/beanstream-orchestrated-elt](https://github.com/malikb0/beanstream-orchestrated-elt). The authoritative state, blockers, and dated log are in [STATUS.md](STATUS.md).

<a id="data"></a>
## 🧪 Data

The data is synthetic BeanStream data, 2024 only, seed 42. It is not real customer data and contains no real people.

| Mart set | Rows | Contract owner |
|---|---:|---|
| Five marts | **688** (40 / 12 / 4 / 362 / 270) | [docs/data-dictionary.md](docs/data-dictionary.md) |

Source: the P02 PostgreSQL 16 `marts` schema, reached through the running container `beanstream-dbt-postgres-1` with `docker exec`. Destination: BigQuery Sandbox dataset `beanstream_marts` in `US`, supplied by `BQ_PROJECT` at run time. Cancelled lines stay in `fct_sales`; every KPI except cancellation rate excludes `order_status = 'cancelled'`.

Read the columns, keys, relationships, sample rows, and KPI rules in [docs/data-dictionary.md](docs/data-dictionary.md). Read the generated-artifact contract in [data/README.md](data/README.md).

<a id="inside"></a>
## 📦 What is inside

| Path | What it owns | State |
|---|---|---|
| `orchestration/` | Dagster package: `assets.py`, `jobs.py`, `resources.py`, `definitions.py`, `schedules.py` | All five assets wired and verified; `schedules.py` defines the stopped-by-default daily schedule |
| `scripts/` | Health check, P02 SQL helper, dbt build wrapper, marts export, BigQuery load, parity gate | `check_env.sh`, `p02_psql.sh`, `dbt_build.sh`, `export_marts.sh`, `load_marts.sh`, and `parity_gate.sh` all ready |
| `docs/` | Documentation hub, operator guide, data dictionary, glossary, run contract, load log, parity report, failure drills, runbook, build walkthrough | Ready |
| `data/` | Generated export, parity, run, and notification artifacts | Gitignored generated records; the committed docs (`docs/parity-report.md`, `docs/failure-drills.md`, `docs/load-log.md`) carry the measured results |
| `screenshots/` | Capture plan and provenance contract | Five real captures with provenance ([screenshots/README.md](screenshots/README.md)) |
| `sql/`, `bq/schemas/` | KPI parity SQL and the five typed BigQuery schemas | Implemented |
| `Makefile` | `setup`, `check`, and `tree` targets | Ready |
| `dagster.yaml`, `workspace.yaml` | Local Dagster config | `workspace.yaml` wires the code location; `dagster.yaml` is scaffold config |
| `requirements.txt` | Dagster, dbt, Postgres, BigQuery, and dotenv dependencies | Pin set; `make setup` installs |

<a id="decisions"></a>
## 🧭 Decisions worth knowing

- **Dagster for orchestration.** It is Python-native, models the pipeline as assets, provides asset lineage, and runs a local UI with run history. This project does not benchmark orchestrators.
- **Assets over opaque tasks.** The five asset keys are the contract: `dbt_build`, `export_marts`, `bq_load`, `parity_gate`, `notify`. A reader can see the order in the graph and in the run metadata.
- **Orchestrate the tested commands; do not rewrite the warehouse.** P02 owns the dbt models and P03 owns the cloud contract. P04 owns scheduling, retries, gates, logs, and the runbook.
- **The parity gate is a hard dependency.** A failed number stops the chain; the notifier cannot run before it passes.
- **Retries are for transient command failures, not data failures.** A parity mismatch is a bug, not a flaky network.
- **Local dry-run notifications.** No real email, Slack, or webhook credentials belong in a public portfolio repo. The local record is the honest evidence.
- **One project, one repo.** P04 is independent; it does not copy P02 or P03 into this repository.

<a id="limits"></a>
## ⚠️ Limits, stated honestly

- **688 rows is not a scale test.** It proves orchestration and contracts, not throughput, concurrency, or latency.
- **Local Dagster only.** There is no production deployment, high availability, distributed execution, on-call rotation, or SLA.
- **No real alerting.** The notifier is a local dry run; no email, Slack, or webhook credential is used or stored.
- **Sandbox constraints apply.** BigQuery Sandbox has no billing, no streaming inserts, and 60-day table expiry; verify the live Google docs.
- **The schedule is not production uptime.** It is a local demonstration of a trigger and a run record.
- **Synthetic data only.** Seed 42, 2024 only, one currency, no payments, delivery, invoices, returns, or prior years.
- **No CI yet.** There is no green CI badge until a workflow actually runs.

> **What this project does not do.** It does not transform data (P02 owns the models and tests), it does not define a new cloud contract (P03 owns the load and parity design), and it does not offer production scheduling, alerting, or a service-level guarantee. It orchestrates the tested pieces, makes their order and failure rules explicit, and proves the chain can be run and observed.

<a id="next"></a>
## 🔜 What I would do next

1. **Add a sensor for upstream readiness.** Trigger the chain when the P02 build artifact or raw load changes, instead of only on a clock.
2. **Partition the fact asset by date.** Re-run only the affected dates once the dataset is large enough to justify it.
3. **Send a real notification through a secret-backed channel.** Keep the dry-run mode as the public default.
4. **Add asset checks and freshness policies.** Make the parity gate one of several data-quality signals, not the only one.
5. **Add CI with a pinned Postgres service and a mocked BigQuery boundary.** Keep the cloud credentials out of CI.
6. **Record a short demo.** A 60-second lineage-to-run-to-failure walkthrough is stronger than a static screenshot alone.

<a id="documentation-map"></a>
## 🗺️ Documentation map

| Document | Use it when |
|---|---|
| [STATUS.md](STATUS.md) | You need the authoritative state, blockers, and next action |
| [CASE-STUDY.md](CASE-STUDY.md) | You want the full evidence narrative |
| [docs/README.md](docs/README.md) | You need the documentation hub and the full reading order |
| [docs/guide.md](docs/guide.md) | You need first run, commands, reset, changes, or troubleshooting |
| [docs/data-dictionary.md](docs/data-dictionary.md) | You need grain, keys, columns, sample rows, or KPI formulas |
| [docs/glossary.md](docs/glossary.md) | A Dagster, dbt, cloud, or observability term is unfamiliar |
| [screenshots/README.md](screenshots/README.md) | You need the capture contract and provenance record |
| [data/README.md](data/README.md) | You need the generated artifact layout and provenance |
| [P02 — BeanStream dbt](https://github.com/malikb0/beanstream-dbt) | You need the upstream warehouse and its tests |
| [P03 — BeanStream Cloud Warehouse](https://github.com/malikb0/beanstream-cloud-warehouse) | You need the cloud load, parity, benchmark, and cost contract |

Follow [docs/README.md](docs/README.md) for the complete reading order and the narrower reference docs (parity report, failure drills, runbook, load log, build walkthrough).

<a id="licence"></a>
## ⚖️ Licence and provenance

MIT Licence, 2026, Muhammad Awais Rasheed. See [LICENSE](LICENSE).

The data is synthetic (2024, seed 42) and was created for the BeanStream exercises. It contains no real customers, orders, or personal data. The upstream warehouse and its tests live in [P02 — BeanStream dbt](https://github.com/malikb0/beanstream-dbt); the cloud contract lives in [P03 — BeanStream Cloud Warehouse](https://github.com/malikb0/beanstream-cloud-warehouse).

This is an independent learning project. It is not affiliated with, endorsed by, or sponsored by Dagster Labs, dbt Labs, Google LLC, or the PostgreSQL Global Development Group.
