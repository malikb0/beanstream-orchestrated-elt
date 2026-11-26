# BeanStream Orchestrated ELT — Glossary

BeanStream Orchestrated ELT (P04) is a local Dagster project that schedules and observes the tested BeanStream chain from dbt marts to a BigQuery parity gate.

This glossary defines the orchestration, data, and cloud terms used by the task cards, so no card depends on prior reading.

## 🧠 The five words that carry this project

| Word | Plain English | Why it matters here |
|---|---|---|
| **Asset** | One named thing the pipeline produces or operates, such as `bq_load`. | The five asset keys are the contract; the graph and every run are read through them. |
| **Materialization** | One successful production of an asset, recorded with a time, run ID, metadata, and logs. | It separates "the code exists" from "this run actually produced this result." |
| **Dependency** | The rule that one asset may not start until the asset before it succeeds. | It is why a failed station stops the line and why the notifier cannot announce success early. |
| **Retry** | A limited automatic rerun after a failure. | It rescues a cold container or a dropped network, but must never paper over a bad number. |
| **Parity gate** | The check that the BigQuery copy still matches the local targets. | It is the stop/go moment: a mismatch fails the run and blocks the notification. |

## 🎬 The terms in one run

When the local schedule is started, at 06:00 it asks Dagster to start the full **job**. That produces a **run**, which walks the **asset graph** in order; each **dependency** is the reason the next station waits. `dbt_build` uses the P02 **resource** to call the tested build, and its **materialization** records 95/95 and the run ID. `export_marts` packs the five marts into a manifest; `bq_load` uses the BigQuery resource and `BQ_PROJECT` to write five typed tables. If a command fails for a transient reason, the **retry policy** gives it at most two more attempts with a 30-second delay. The **parity gate** then compares cloud and local: on a match the run is `SUCCESS` and `notify` writes the local record; on a mismatch there is no retry, the run is `FAILURE`, and the record is never written. The run history, logs, metadata, and **lineage** are the **observability** evidence that all of this happened the way the story says.

## 🎛️ Orchestration

| Term | Meaning in this project |
|---|---|
| **Dagster** | A Python-native data orchestrator. Here it runs the local asset graph, stores run history, applies retries, and serves the UI. |
| **Asset** | A data or operational artifact produced by the pipeline, such as `dbt_build` or `parity_gate`. An asset has a key, dependencies, metadata, and a materialization function. |
| **Asset graph** | The directed graph of assets and their dependencies. In P04 the order is `dbt_build → export_marts → bq_load → parity_gate → notify`. |
| **Asset key** | The stable name that identifies an asset, such as `dbt_build`. The README, run contract, and code must use the same keys. |
| **Materialization** | One successful production of an asset. A materialization records a run ID, timestamp, metadata, and logs; for example, a `dbt_build` materialization records that this run completed with 95/95 checks and `ERROR=0`. |
| **Job** | A runnable selection of assets. P04 defines one job for the full chain plus targeted runs for development. |
| **Op** | A lower-level unit of computation. P04 prefers assets; ops are not the design unit. |
| **Resource** | An external dependency or shared client, such as the P02 dbt workspace, the BigQuery project, or the notifier. Resources are injected into assets instead of hardcoded; here that means the P02 dbt directory, the `BQ_PROJECT` value, and the local notification output directory. |
| **Code location** | The importable Python module Dagster loads. P04's location is `orchestration.definitions`, wired through `workspace.yaml`. |
| **Definitions** | The object that registers assets, jobs, schedules, resources, and sensors for a code location. |
| **Run** | One execution of a job or a targeted asset materialization. A run has a status, logs, and metadata. |
| **Run ID** | The unique identifier for one run, used in logs, notifications, and screenshots. |
| **Run status** | The outcome of a run: success, failure, or in progress. A failed parity gate must produce a failed run. |
| **Retry policy** | A rule that reruns a failed step a limited number of times, usually for transient infrastructure errors. P04 uses retries for command steps, not for parity mismatches: a cold P02 container might get two retries, while a parity mismatch gets zero. |
| **Backfill** | A run over historical partitions or dates. P04 does not implement backfills; it is a future extension. |
| **Partition** | A logical slice of an asset, usually by date. P04 runs the full small dataset; partitioning is out of scope. |
| **Schedule** | A time-based trigger for a job, defined with a cron expression and timezone. P04's local schedule is daily at 06:00 Asia/Karachi and stopped by default. |
| **Sensor** | An event-driven trigger that watches for a condition, such as a new file or a source update. P04 does not implement sensors; it is a future extension. |
| **Observability** | The ability to see what ran, when, with what inputs, what happened, and whether the result passed. Run history, logs, metadata, and the parity report are the evidence; in P04 the run metadata plus the parity report plus the notification record show what ran and whether the cloud matched local. |
| **Lineage** | The upstream/downstream relationships between assets. The Dagster graph and the dbt lineage are both lineage views; in P04 the arrow from `export_marts` to `bq_load` is lineage. |
| **Failure injection** | A deliberate, controlled failure used to prove the retry and alert path. P04 injects one failure in Task 7. |
| **Dry run** | An execution that records what would happen without sending a real notification or changing an external system. P04's notifier is a local dry run: it writes a record under `data/notifications/` instead of emailing or posting. |
| **Runbook** | The operator guide for normal runs, failures, retries, recovery, and handover. It is not a tutorial; it is the on-call procedure. |

## 🧱 Data and transformation

| Term | Meaning in this project |
|---|---|
| **dbt** | The transformation tool that builds the P02 staging views, dimensions, and fact in PostgreSQL. P04 calls it; it does not own the models. |
| **dbt build** | The combined command that runs seeds, models, and tests. P02's build passes **95/95** checks. |
| **Model** | A dbt SQL definition that produces a view or table. |
| **Test** | A dbt assertion about the data, such as unique keys, relationships, or accepted values. |
| **Mart** | A modelled table intended for analytics. The five P04 marts are `dim_customer`, `dim_product`, `dim_channel`, `dim_date`, and `fct_sales`. |
| **Grain** | What one row means, such as one order line in `fct_sales`. |
| **Key** | A column or set of columns that identifies a row or joins two tables. |
| **Primary key** | The key that uniquely identifies every row in its table. |
| **Foreign key** | A column that points to a primary key in another table, such as `fct_sales.customer_id`. |
| **Degenerate dimension** | An identifier kept on a fact table without its own dimension table, such as `fct_sales.order_id`. |
| **ERD** | An entity-relationship diagram that shows tables, keys, and relationship cardinality. |
| **Cardinality** | How many rows can match on each side of a relationship, drawn in the ERD legend as `||--o{` for one-to-many and `}o--||` for many-to-one. |
| **ELT** | Extract, load, transform: load raw data first, then transform it in the warehouse. The BeanStream chain is ELT-shaped. |
| **ETL** | Extract, transform, load: transform before loading. P02 replaced part of the earlier hand-written ETL with dbt. |
| **Idempotent** | Safe to run repeatedly, producing the same end state instead of duplicates. P04's load uses replace semantics, so a second `bq_load` must still leave 40 / 12 / 4 / 362 / 270. |
| **Reconciliation** | Comparing a produced number to a known target, such as revenue 7,261.50. |
| **KPI** | A published business number that the pipeline must preserve: revenue, orders, units, AOV, cancellation rate, and customers with orders. |

## ☁️ Cloud and BigQuery

| Term | Meaning in this project |
|---|---|
| **BigQuery** | Google Cloud's serverless analytics warehouse. P04 loads the five marts into it. |
| **BigQuery Sandbox** | The free BigQuery mode for a project with no billing account. It has no streaming inserts and 60-day table expiry; verify live docs. |
| **Dataset** | A named container for tables inside a BigQuery project, here `beanstream_marts` in `US`. |
| **Table** | A named set of typed rows inside a dataset. |
| **Schema** | The column names and data types for a table, stored here as one JSON file per table. |
| **Load job** | A BigQuery job that reads a file and writes rows into a table. |
| **`bq` CLI** | The Google Cloud command-line client for queries and load jobs. |
| **`BQ_PROJECT`** | The environment variable that supplies the cloud project at run time. The real ID is never committed. |
| **NUMERIC** | BigQuery's exact decimal type, used for prices and money so cents do not drift. |
| **INT64** | BigQuery's 64-bit integer type, used for IDs, quantities, and `YYYYMMDD` date keys. |
| **DATE** | BigQuery's calendar-date type with no time or timezone. |
| **BOOL** | BigQuery's boolean type, used for `is_weekend`. |
| **Bytes processed** | The data volume a query reads, which is the basis for on-demand cost. |
| **Parity** | Exact agreement between the local marts and the cloud copy on row counts, KPIs, and key integrity. P04's parity gate is the stop/go check; for example, cloud revenue must be 7261.50, not 7261.5. |
| **Orphan** | A fact row whose foreign key has no matching dimension row. The parity gate requires zero orphans. |
| **Duplicate primary key** | Two rows with the same primary-key value. The parity gate requires zero duplicates. |

## 💸 Cost, limits, and safety

| Term | Meaning in this project |
|---|---|
| **Free tier** | The no-charge monthly allowance, including BigQuery query processing and storage. Verify live docs before quoting values. |
| **Quota** | A usage limit that can stop work or trigger charges when exceeded. |
| **Expiry** | Automatic deletion of a table after a set time, such as 60 days in Sandbox. |
| **Secret** | A credential or token that must never be committed. A project ID is an identifier, not a password, but this public repo keeps it out for privacy and portability. |
| **Redaction** | Removing secrets, project IDs, emails, and local paths from logs, docs, and screenshots before sharing. |
| **SLA** | A promised service level. P04 has no production SLA; the schedule is local only. |

## 🧭 Where to go next

Start with the [operator guide](guide.md) for first run, reset, change, and recovery steps, and use the [data dictionary](data-dictionary.md) for columns, keys, sample rows, and the ERD. Current progress lives in [STATUS](../STATUS.md).
