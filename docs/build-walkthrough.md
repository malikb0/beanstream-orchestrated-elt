# BeanStream Orchestrated ELT — Build Walkthrough

This walkthrough explains what P04 is, what the five stations do, how the three BeanStream projects share a boundary, where files live, and the order in which the build proceeds. It is explanatory documentation for a builder who has finished Task 1 locally and is preparing for Task 2. The task cards in `TASKS.md` remain authoritative for every task's prerequisites, steps, stop conditions, and handoff; this document only gives the surrounding picture.

## What you are building

P04 is the operations layer around P02 and P03. P02 supplies five tested marts, and P03 supplies the BigQuery copy and the parity design that proves the numbers survived the trip. P04 adds the schedule, the visible dependency graph, the run record, retries for transient command failures, and a hard parity gate that stops the line on a mismatch. The repository starts as a scaffold: the contracts, config, health check, and documentation exist, but no pipeline code has been implemented yet. Building P04 means turning that scaffold into a runnable chain without rewriting the upstream work.

## The five stations

Each asset is a station with one job. It consumes the previous station's output and refuses to run when that input is not ready.

| Station | Plain-language question it answers | Input | Output | What stops the line |
|---|---|---|---|---|
| `dbt_build` | Is the source warehouse healthy? | P02 container and dbt project | Exit code and the 95/95 check result in metadata | A non-zero dbt exit |
| `export_marts` | Did the five marts pack correctly? | Five P02 marts | Five CSVs plus `manifest.json` | Wrong count, header, checksum, or format |
| `bq_load` | Is there a typed cloud copy? | CSVs, manifest, and explicit schemas | Five typed tables in `beanstream_marts` (`US`) | Wrong dataset location, schema, or row count |
| `parity_gate` | Did the numbers survive the trip? | Local targets and cloud tables | Parity report and a passing exit code | Any KPI, count, orphan, or duplicate-key mismatch |
| `notify` | Did the run leave evidence? | Run ID, status, and parity summary | Local dry-run record under `data/notifications/` | The record cannot be written |

The parity gate is the hard stop. It is not retried, because a mismatch is a data or logic defect rather than a transient command failure.

## The three projects and the boundary

| Project | Owns | Read or write in P04 |
|---|---|---|
| P02 (`~/projects/beanstream-dbt`) | The five tested marts, their grain and keys, and the 95/95 test result | Calls the tested build and reads the marts; P04 does not edit P02 files |
| P03 (`~/projects/beanstream-cloud-warehouse`) | The BigQuery copy, the dataset and table contract, and the parity design and targets | Read-only: P04 reproduces the cloud contract and validates against the inherited targets |
| P04 (`~/projects/beanstream-orchestrated-elt`) | Orchestration, retries, run logs, the hard parity gate, and the runbook | Write: assets, scripts, generated artifacts, and run records stay in this repository |

P04 does not rewrite P02 models and does not redefine P03 cloud contracts. It calls the tested build, loads according to the existing cloud contract, and proves the result with its own gate.

## How one run flows

1. **Build.** `dbt_build` calls P02's tested `dbt build`, streams the output, and records the exit code and the 95/95 check result. A non-zero exit stops the run before export.
2. **Export.** `export_marts` copies the five marts to CSV and writes a checksum manifest, validating the 688-row contract. A wrong count, header, checksum, or format stops the run before any load.
3. **Load.** `bq_load` creates or reuses `beanstream_marts` in `US` and loads the five CSVs with explicit schemas and replace semantics. A wrong location, schema, or row count stops the run before parity.
4. **Parity.** `parity_gate` checks six KPIs, five row counts, four foreign-key orphan checks, and five duplicate-primary-key checks against the cloud copy. Any mismatch fails the run immediately, with no retry.
5. **Notify.** `notify` writes one local dry-run record with the run ID, status, counts, and parity summary. It runs only after parity passes.

The schedule sits around this same job: one local daily trigger at 06:00 Asia/Karachi, stopped by default, and started manually when evidence is needed. It is a local demonstration, not production uptime. A failed station stops downstream work because a later station is allowed to assume the earlier answer is true; passing a half-finished result forward would let a bad day look delivered.

```mermaid
flowchart LR
    P02["P02 tested marts"] --> DBT["dbt_build"]
    DBT --> EXP["export_marts"]
    EXP --> BQ["bq_load"]
    BQ --> PAR["parity_gate"]
    PAR -->|"PASS"| NOTIFY["notify"]
    PAR -->|"FAIL"| HALT["notify does not run"]
```

## Where everything lives

| Path | What it is now | What it becomes | Task |
|---|---|---|---|
| `orchestration/` | Placeholder modules only; no `definitions.py` | Asset, job, resource, schedule, and definitions code | Tasks 2–8 |
| `scripts/` | `check_env.sh` and `p02_psql.sh` ready; pipeline scripts absent | Build, export, load, and parity wrappers | Tasks 3–6 |
| `sql/` | `.gitkeep` only | `kpi_parity.sql` for the cloud KPI query | Task 6 |
| `bq/schemas/` | `.gitkeep` only | Five JSON schemas, one per mart | Task 5 |
| `data/export/` | `.gitkeep` only | Five CSVs plus `manifest.json` | Task 4 |
| `data/parity/` | `.gitkeep` only | Cloud KPI output and parity artifacts | Task 6 |
| `data/runs/` | `.gitkeep` only | Per-asset run logs written by the command assets | Tasks 3–7 |
| `data/notifications/` | `.gitkeep` only | Local dry-run `run_<run_id>.json` records | Task 8 |
| `docs/run-contract.md` | Present; the agreed design from Task 1 | The stable contract, corrected only if a boundary genuinely changes | Task 1 (complete locally; awaiting review) |
| `workspace.yaml` | `load_from: []` | Loads the `orchestration.definitions` code location | Task 2 |
| `dagster.yaml` | Telemetry disabled only | Local Dagster configuration; may remain as is | Task 2 |
| `docs/runbook.md` | Absent | Operator runbook for normal runs, failure, retry, recovery, expiry, and pause/resume | Task 8 (started in Task 7) |

Most of these paths are empty placeholders or do not exist yet. That is the scaffold state, not a broken build.

## Build order at a glance

| Task | Outcome | Main files | Proof it passed |
|---|---|---|---|
| Task 1 | The run contract and a proven local source | `docs/run-contract.md` | Marts at 688 rows, KPIs match, all required sections present, identifier scan clean |
| Task 2 | A loadable code location with five skeleton assets in dependency order, one job, and typed resources | `orchestration/assets.py`, `jobs.py`, `resources.py`, `definitions.py`, `workspace.yaml` | `dagster definitions validate -w workspace.yaml` exits 0 and the UI shows the five assets with correct links |
| Task 3 | A real `dbt_build` that wraps P02 and records the 95/95 result | `scripts/dbt_build.sh`, `orchestration/assets.py`, `resources.py` | A real run exits 0 with 95/95 and `ERROR=0`; a deliberately broken command fails readably |
| Task 4 | A real `export_marts` that writes five CSVs and a manifest at 688 rows | `scripts/export_marts.sh`, `orchestration/assets.py`, `data/export/` | `manifest OK: 5 tables, 688 rows`; headers, PK order, dates, booleans, and money format match |
| Task 5 | A real `bq_load` that creates or reuses the dataset and loads five typed tables | `bq/schemas/*.json`, `scripts/load_marts.sh`, `orchestration/assets.py`, `docs/load-log.md` | Five tables at 40 / 12 / 4 / 362 / 270, money is `NUMERIC`, a second load changes nothing |
| Task 6 | A real `parity_gate` that runs all 20 checks and fails the run on mismatch | `sql/kpi_parity.sql`, `scripts/parity_gate.sh`, `orchestration/assets.py`, `docs/parity-report.md` | 6/6 KPIs, 5/5 counts, 0 orphans, 0 duplicate keys, asset exits 0 |
| Task 7 | Retry policy on transient command assets plus a deliberate failure drill | `orchestration/assets.py`, `docs/failure-drills.md`, `docs/runbook.md` | The drill shows three attempts, final `FAILURE`, a named injected failure, and a clean recovery run |
| Task 8 | A local daily schedule, a local dry-run notifier, and the operator runbook | `orchestration/schedules.py`, `orchestration/resources.py`, `orchestration/assets.py`, `definitions.py`, `docs/runbook.md` | The schedule shows the intended cron and timezone, a manual run writes a real record, and the runbook covers the required scenarios |
| Task 9 | Published, verified docs, screenshots, and case study | `README.md`, `STATUS.md`, `CASE-STUDY.md`, `screenshots/`, `docs/guide.md`, `docs/data-dictionary.md` | `check_project_docs.py` prints `PROJECT DOCS: OK`, Mermaid renders, the secret scan is clean, and the screenshots are real |

## Task-by-task build path

> `TASKS.md` is the authoritative card for every gate. This section is the map; open the card for exact checklists and stop conditions. Task 1 is included for completeness and is already complete locally; Task 2 is the next build gate after the Task 1 handoff is accepted.
>
> All `dagster` commands in this section assume an active project virtual environment. `make setup` creates `.venv/` but does not activate it; run `source .venv/bin/activate` in each new terminal before any `dagster` command.

### Task 1 — Run contract

**Goal:** Write the agreed run contract for the five-asset chain and prove the local P02 source stack before any Dagster code exists.

**You will create:**
- `docs/run-contract.md` — the design contract every later task implements.

**Run:**

```bash
cd ~/projects/beanstream-orchestrated-elt
make check
./scripts/p02_psql.sh -At -F/ -c "select (select count(*) from marts.dim_customer), (select count(*) from marts.dim_product), (select count(*) from marts.dim_channel), (select count(*) from marts.dim_date), (select count(*) from marts.fct_sales);"
./scripts/p02_psql.sh -At -F, -c "select round(sum(line_amount) filter (where order_status <> 'cancelled'), 2), count(distinct order_id) filter (where order_status <> 'cancelled'), sum(quantity) filter (where order_status <> 'cancelled'), round(sum(line_amount) filter (where order_status <> 'cancelled') / count(distinct order_id) filter (where order_status <> 'cancelled'), 2), round(count(distinct order_id) filter (where order_status = 'cancelled')::numeric / count(distinct order_id), 4), count(distinct customer_id) filter (where order_status <> 'cancelled') from marts.fct_sales;"
# then run the section, identifier, and git-status checks from START-HERE.md, step 5
```

**Expected:** `make check` shows the P02 marts at `40/12/4/362/270 (688 total)`; the counts query returns `40/12/4/362/270`; the KPI query returns `7261.50,99,448,73.35,0.1750,39`; every required section and asset key is present in the contract; the identifier scan is clean; and there are no unexpected new files.

**What it proves:** It fixes the asset names, boundaries, retry rules, failure semantics, and success criteria before any code exists, so later gates build against a written contract instead of a moving idea.

**Common mistake:** Writing the contract around a broken source, or creating assets, scripts, or a schedule in this gate. Task 1 is documentation only.

### Task 2 — Dagster asset skeleton and contracts

**Goal:** Produce a loadable Dagster code location with five skeleton assets in dependency order, one asset job, typed resources, and metadata — no real pipeline work yet.

**You will create:**
- `orchestration/resources.py` — config contracts for the P02 workspace, BigQuery project/dataset, and local notifier.
- `orchestration/assets.py` — five `@asset` skeletons with keys, groups, deps, and metadata.
- `orchestration/jobs.py` — one `define_asset_job` selecting all five assets.
- `orchestration/definitions.py` — a `Definitions` object registering assets, job, resources, and an empty schedule list.
- `workspace.yaml` — edited to load `orchestration.definitions`.

**Run:**

```bash
cd ~/projects/beanstream-orchestrated-elt
make setup
source .venv/bin/activate
.venv/bin/dagster --version
dagster definitions validate -w workspace.yaml
dagster dev -w workspace.yaml
```

**Expected:** `dagster definitions validate -w workspace.yaml` exits 0 and reports that the code location loaded. The UI shows five assets with `dbt_build → export_marts → bq_load → parity_gate → notify` and correct upstream links. No asset executes a dbt, export, load, or parity command.

**What it proves:** It pins the five names and the chain before any command runs, so a later failure means bad data or a bad command, not a naming argument.

**Common mistake:** Implementing real dbt, export, load, or parity logic (Task 3 or later), or defining a schedule/notifier (Task 8) instead of empty skeletons.

### Task 3 — dbt build asset wrapping P02

**Goal:** Make `dbt_build` run the tested P02 `dbt build` as a subprocess, stream its output, fail on a non-zero exit, and record 95/95 in run metadata.

**You will create:**
- `scripts/dbt_build.sh` — fail-fast wrapper that runs the P02 build and preserves the exit code.
- `orchestration/assets.py` — replaces the `dbt_build` skeleton with the real subprocess call.
- `orchestration/resources.py` — confirms the P02 directory and dbt executable config.
- `data/runs/dbt_build/` — generated per-run log directory (gitignored).
- `docs/run-contract.md` — only if the command boundary needs a correction.

**Run:**

```bash
cd ~/projects/beanstream-dbt
.venv/bin/dbt build --profiles-dir .
cd ~/projects/beanstream-orchestrated-elt
chmod +x scripts/dbt_build.sh
P02_DIR="${P02_DIR:-$HOME/projects/beanstream-dbt}" bash scripts/dbt_build.sh
dagster asset materialize -w workspace.yaml --select dbt_build
P02_DIR=/tmp/does-not-exist dagster asset materialize -w workspace.yaml --select dbt_build
make check
```

**Expected:** The P02 build reports **95/95** checks with `ERROR=0`. The Dagster run succeeds, `dbt_build` materializes, and metadata records `exit_code=0`, `checks_total=95`, `checks_passed=95`, plus command, duration, and log path. The invalid `P02_DIR` run ends `FAILURE` with a readable "dbt directory not found" or "command failed" message and no downstream work. `make check` still shows `40/12/4/362/270 (688 total)`.

**What it proves:** It confirms Dagster actually invoked the tested command and captured its exit code, so every later station sits on a trusted "parts are good" signal.

**Common mistake:** Letting the asset succeed when dbt exits non-zero — swallowing the exit code turns a red build into a green run.

### Task 4 — Export marts asset

**Goal:** Make `export_marts` depend on `dbt_build`, write the five marts to CSV plus a checksum manifest, and validate the 688-row contract.

**You will create:**
- `scripts/export_marts.sh` — exports five CSVs and builds `manifest.json` with rows, bytes, and SHA-256.
- `orchestration/assets.py` — replaces the `export_marts` skeleton with the real call.
- `data/export/*.csv` — the five generated CSVs (gitignored).
- `data/export/manifest.json` — the generated checksum manifest (gitignored).
- `data/runs/export_marts/` — generated per-run log directory (gitignored).

**Run:**

```bash
cd ~/projects/beanstream-orchestrated-elt
chmod +x scripts/export_marts.sh
bash scripts/export_marts.sh
# then run the manifest validator from TASKS.md, Task 4, step 2
dagster asset materialize -w workspace.yaml --select "dbt_build+"
```

**Expected:** The script prints `export OK: 5 tables, 688 rows`; the validator prints `manifest OK: 5 tables, 688 rows`; both `dbt_build` and `export_marts` materialize. Headers, PK order, ISO dates, lowercase booleans, and two-decimal money match the contract, and the export metadata shows 688 rows.

**What it proves:** It catches format and count problems locally, where a bad header or checksum is a script fix instead of a cloud cleanup.

**Common mistake:** Hand-editing a generated CSV, or a manifest byte/hash/row/column mismatch, instead of fixing the exporter and rerunning the checker.

### Task 5 — BigQuery load asset

**Goal:** Make `bq_load` depend on `export_marts`, create or reuse `beanstream_marts` in `US`, and load the five CSVs with explicit schemas and `--replace`.

**You will create:**
- `bq/schemas/dim_customer.json` — six fields; `bq/schemas/dim_product.json` four; `bq/schemas/dim_channel.json` two.
- `bq/schemas/dim_date.json` — eleven fields; `bq/schemas/fct_sales.json` ten.
- `scripts/load_marts.sh` — idempotent dataset create plus five loads.
- `orchestration/assets.py` — replaces the `bq_load` skeleton with the real call.
- `data/runs/bq_load/` — generated per-run log directory (gitignored).
- `docs/load-log.md` — run record: dataset, location, counts, schema, rerun proof.

**Run:**

```bash
cd ~/projects/beanstream-orchestrated-elt
test -n "${BQ_PROJECT:-}" || export BQ_PROJECT="$(gcloud config get-value project 2>/dev/null)"
test -n "$BQ_PROJECT" && echo "BQ_PROJECT is set"
for f in bq/schemas/*.json; do python3 -m json.tool "$f" >/dev/null || exit 1; done
echo "schemas: valid JSON"
chmod +x scripts/load_marts.sh
bash scripts/load_marts.sh
# then run the count query and schema checks from TASKS.md, Task 5, steps 3–4
dagster asset materialize -w workspace.yaml --select "dbt_build+"
```

**Expected:** `schemas: valid JSON`; five successful load jobs with no schema, duplicate-table, or billing error. `beanstream_marts` is in `US` with five tables at **40 / 12 / 4 / 362 / 270** (total 688), money is `NUMERIC`, keys/quantities `INT64`, dates `DATE`, `is_weekend` `BOOL`. A second load leaves the counts unchanged.

**What it proves:** It checks the actual cloud tables — types, counts, and rerun behavior — so parity cannot compare against a warehouse you never inspected.

**Common mistake:** Skipping `--replace` or loading without explicit schemas, so a second run appends duplicates or a money column silently loads as `STRING`.

### Task 6 — Parity gate asset

**Goal:** Turn "the load succeeded" into "the cloud copy still matches the tested local marts" with a gate that fails the run on any mismatch.

**You will create:**
- `sql/kpi_parity.sql` — BigQuery Standard SQL returning one row with the six KPI columns.
- `scripts/parity_gate.sh` — runs the KPI query, five counts, four orphan checks, and five duplicate-PK checks; exits non-zero on failure.
- `data/parity/cloud_kpis.csv` — the generated cloud KPI row (gitignored).
- `orchestration/assets.py` — replace the `parity_gate` skeleton with the real call and metadata.
- `docs/parity-report.md` — the actual values, method, result, and any porting note.
- `data/runs/parity_gate/` — generated per-run logs (gitignored).

**Run:**

```bash
cd ~/projects/beanstream-orchestrated-elt
test -n "${BQ_PROJECT:-}" || export BQ_PROJECT="$(gcloud config get-value project 2>/dev/null)"
test -n "$BQ_PROJECT" && echo "BQ_PROJECT is set"
mkdir -p data/parity
bq --project_id="$BQ_PROJECT" query --use_legacy_sql=false --format=csv "$(< sql/kpi_parity.sql)" > data/parity/cloud_kpis.csv
chmod +x scripts/parity_gate.sh
bash scripts/parity_gate.sh; echo "parity exit=$?"
dagster asset materialize -w workspace.yaml --select "dbt_build+"
```

**Expected:** six per-metric `PASS` lines; 6/6 KPIs at 7261.50 / 99 / 448 / 73.35 / 0.1750 / 39; 5/5 counts at 40 / 12 / 4 / 362 / 270; all four orphan checks at 0; all five duplicate-PK checks at 0; `parity exit=0`. A deliberately wrong target or temporary mismatch must fail the gate and is not retried. See `TASKS.md`, Task 6, step 6 for the mismatch check.

**What it proves:** The cloud copy is equal to the tested local marts, not merely loaded, so no success message can outrun bad data.

**Common mistake:** Adding a retry to `parity_gate` or editing the baseline to match the cloud result; a mismatch is a data or logic defect and must stop the line.

### Task 7 — Retries and deliberate failure injection

**Goal:** Prove that a transient command failure retries a bounded number of times, fails visibly, and recovers cleanly, while a data failure does not retry.

**You will create:**
- `orchestration/assets.py` — add `RetryPolicy` and the `P04_FAIL_STAGE` hook to the intended assets.
- `docs/failure-drills.md` — the real command, attempts, run ID, final status, and recovery.
- `data/runs/failure_drills/` — generated drill logs (gitignored).
- `docs/run-contract.md` — only if the retry contract needs a correction.
- `docs/runbook.md` — start the failure and recovery path; finish it in Task 8.

**Run:**

```bash
cd ~/projects/beanstream-orchestrated-elt
P04_FAIL_STAGE=bq_load dagster asset materialize -w workspace.yaml --select bq_load
unset P04_FAIL_STAGE
dagster asset materialize -w workspace.yaml --select "dbt_build+"
```

**Expected:** `dbt_build`, `export_marts`, and `bq_load` carry `RetryPolicy(max_retries=2, delay=30)`; `parity_gate` has none. The drill shows three attempts, a final `FAILURE`, and a log line naming the injected `bq_load` failure. Unset the hook, rerun, and all five assets materialize with parity green. A parity mismatch fails immediately with no retry attempts. See `TASKS.md`, Task 7, step 6 for the no-retry proof.

**What it proves:** Retries rescue a stuck command rather than hiding a wrong number, and the chain fails safely and recovers honestly.

**Common mistake:** Applying the retry policy to `parity_gate` or faking the drill output; retry only transient command failures and record a real run ID.

### Task 8 — Schedule, local notification, and runbook

**Goal:** Make the proven chain operable: a stopped daily schedule, a local dry-run record, and a runbook someone else can follow.

**You will create:**
- `orchestration/schedules.py` — `ScheduleDefinition` with cron, timezone, and the full job.
- `orchestration/resources.py` — confirm or extend the notifier resource (`local` mode, output dir).
- `orchestration/assets.py` — replace the `notify` skeleton with the real local write.
- `orchestration/definitions.py` — register the schedule and notifier resource.
- `docs/runbook.md` — normal run, failure, retry, recovery, expiry, pause/resume, handover.
- `data/notifications/` — generated local records (gitignored).

**Run:**

```bash
cd ~/projects/beanstream-orchestrated-elt
dagster definitions validate -w workspace.yaml
dagster asset materialize -w workspace.yaml --select "dbt_build+"
ls -1 data/notifications | tail -n 3
grep -RIn "dry-run" data/notifications | tail -n 3
# then open the UI in a second terminal (blocks until Ctrl-C):
dagster dev -w workspace.yaml
```

**Expected:** the code location validates and the local UI lists a stopped daily schedule at 06:00 `Asia/Karachi`. A manual full run materializes all five assets, and `data/notifications/` holds a real `dry-run` record with the run ID, status, five counts, six KPI summary, and parity result, with no credential or project ID. Re-running the failure drill produces no success notification. See `TASKS.md`, Task 8, step 7 for the re-run check.

**What it proves:** The pipeline has a trigger, a go/no-go record, and an operator path, so it is an operation rather than a hand-run demo.

**Common mistake:** Starting the schedule by default or letting `notify` write success after a parity failure; keep it stopped and keep the notifier downstream of a green gate.

### Task 9 — Docs, screenshots, case study, and publication

**Goal:** Publish a public repository whose claims match frozen evidence, with real captures and clean redactions.

**You will create:**
- `README.md`, `STATUS.md`, and the docs/data pages updated to measured results rather than scaffold wording.
- `CASE-STUDY.md` — manual chain, operational pain, assets, schedule, injected failure, retry and stop/go, parity, notification, next.
- `screenshots/01-dagster-lineage.png`, `02-successful-run.png`, `03-parity-gate.png`, `04-retry-failure.png` — four real captures.
- `screenshots/README.md` — provenance, capture method, and redactions.
- The independent public repo `beanstream-orchestrated-elt`.
- CV tracker, evidence ledger, catalog, and orchestration log entries.

**Run:**

```bash
cd ~/projects/beanstream-orchestrated-elt
python3 ~/projects/CV/tools/check_project_docs.py ~/projects/beanstream-orchestrated-elt
mermaid-lint README.md --render
mermaid-lint docs/guide.md --render
mermaid-lint docs/data-dictionary.md --render
mermaid-lint docs/build-walkthrough.md --render
git ls-files -z --cached --others --exclude-standard -- '*.md' '*.py' '*.sh' '*.json' '*.yml' '*.yaml' | xargs -0 -r nbtool secret-scan
# then stage and run the redaction checks in TASKS.md, Task 9, step 6:
#   git add .
gh repo view malikb0/beanstream-orchestrated-elt --json url,visibility
python3 ~/projects/CV/tools/doc_sync.py
```

**Expected:** `PROJECT DOCS: OK`; every Mermaid diagram renders with no parse or render error; the secret scan is clean and the redaction checks report `project id: 0 matches`, `personal paths/contact: 0 matches`, and `credentials: none tracked`. Four real PNGs show lineage, five materializations, 6/6 KPIs with 5/5 counts and zero integrity failures, and the injected failure plus recovery. `gh repo view` returns `"visibility":"PUBLIC"` and `https://github.com/malikb0/beanstream-orchestrated-elt`; `doc_sync.py` prints `DOC SYNC: OK`. No screenshot, URL, CI run, production schedule, or real alert is claimed without evidence.

**What it proves:** A stranger can check the public URL, the captures, and the docs against the same frozen run evidence, so the portfolio claims are defensible line by line.

**Common mistake:** Publishing a mockup, stale screenshot, or missing evidence file; leave the slot pending and fix the matching gate instead of inventing a claim.

## How to know the project is done

- [ ] The five materializations appear in order: `dbt_build → export_marts → bq_load → parity_gate → notify`.
- [ ] `dbt_build` records the P02 95/95 result with `ERROR=0`.
- [ ] `data/export/manifest.json` is the valid 688-row manifest.
- [ ] BigQuery holds the five typed tables in `beanstream_marts` at 40 / 12 / 4 / 362 / 270.
- [ ] The parity report shows 6/6 KPIs, 5/5 counts, zero orphans, and zero duplicate keys.
- [ ] The retry drill shows three attempts, a final `FAILURE`, and a clean recovery, with no retry on `parity_gate`.
- [ ] The schedule exists at 06:00 `Asia/Karachi`, is stopped by default, and is visible in the local UI.
- [ ] `data/notifications/` holds a real dry-run record with the run ID, status, counts, KPI summary, and parity result.
- [ ] `docs/runbook.md` covers normal run, failure, retry, recovery, BigQuery expiry, pause/resume, and handover.
- [ ] The four screenshots are real, readable, and redacted, with provenance in `screenshots/README.md`.
- [ ] The public URL resolves and reports `PUBLIC`.
- [ ] `PROJECT DOCS: OK`, Mermaid renders, the secret/redaction scans are clean, and `DOC SYNC: OK`.

## When you are stuck

| Symptom | Where to look | Fix |
|---|---|---|
| P02 container down (`[6/8] P02 Postgres FAIL`) | `docs/guide.md` troubleshooting; `make check` | `cd ~/projects/beanstream-dbt && make up`, then `make check`; every later station needs the source. |
| Marts missing or stale (`[7/8] marts row counts FAIL`) | `docs/guide.md` troubleshooting | `cd ~/projects/beanstream-dbt && make raw && make build`; do not export stale marts. |
| Dagster WARN (`[3/8] Dagster WARN`) | `docs/guide.md`; `Makefile` | Run `make setup` from the project root before Task 2; no asset loads without the package. |
| dbt WARN (`[4/8] dbt WARN`) | `docs/guide.md`; P02 setup | `cd ~/projects/beanstream-dbt && make setup`; install in P02, not P04. |
| BigQuery auth or project error | `docs/guide.md` troubleshooting; Task 5 card | Check `gcloud config get-value project`, enable BigQuery, and re-check; retrying auth does not fix a project or API mismatch. |
| Parity mismatch | Task 6 card; `docs/parity-report.md` | Debug the asset in the card's order; never edit the baseline to match the cloud result. |
| Retry loop never stops | `docs/run-contract.md`; Task 7 card | Retry only transient command failures and keep the max attempt count; `parity_gate` gets no retry. |
| Notification missing | `docs/guide.md` troubleshooting; `data/notifications/` | The load should fail before the notifier when `BQ_PROJECT` or auth is missing; fix auth, do not fake a run. |
| Code location not loading | `docs/guide.md`; `workspace.yaml`; Task 2 card | Check the module path and code location; the scaffold intentionally starts with `load_from: []`. |

## Reading map

| Document | Use it when |
|---|---|
| `README.md` | You need the project promise, architecture, result table, decisions, limits, and documentation map. |
| `STATUS.md` | You need the authoritative current state, blockers, evidence links, and next action. |
| `START-HERE.md` | You are starting Task 1 and need the run-contract steps. |
| `TASKS.md` | You are on Tasks 2–9 and need the authoritative card for your gate. |
| `docs/guide.md` | You need the first run, everyday commands, reset and rebuild recipes, or troubleshooting. |
| `docs/run-contract.md` | You need the agreed asset graph, boundaries, retry rules, and failure semantics. |
| `docs/data-dictionary.md` | You need table grain, keys, columns, relationships, or KPI formulas. |
| `docs/glossary.md` | A Dagster, dbt, cloud, or observability term is unfamiliar. |
| `docs/build-walkthrough.md` | You want the long-form narrative that connects the gates into one end-to-end build. |
