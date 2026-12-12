# BeanStream Orchestrated ELT — Task Cards

This file is the cold-start build ladder for P04: define the Dagster asset graph, wrap the tested P02 build, export the marts, load BigQuery, gate on parity, prove retries with a deliberate failure, add a schedule and a local notifier, then publish the evidence.

> **Tasks 2–9, one card per gate — all completed and published.** Task 1 lives in [START-HERE.md](START-HERE.md), which now holds the post-build verification card. The five-station chain is built and verified at HEAD `b4e600d`, and the repo is public at [github.com/malikb0/beanstream-orchestrated-elt](https://github.com/malikb0/beanstream-orchestrated-elt). Each card carries a **Status** line with the commit that landed it and records the gate as it was executed: its *Where you are* and *What must already exist* describe the repo at the moment that gate opened, not today's state. Live state is owned by [STATUS.md](STATUS.md). The P02/P03 numbers are inherited verified facts; P04 results below are measured, not targets.

> **Read only the active card.** A card opens only after the previous card's review gate and handoff are accepted. Do not read ahead, pre-build the next gate, or keep a second copy of the project.

## 🧭 The story of a run

Think of the whole chain as one assembly line. P02 is the kitchen: it turns raw orders into five tested marts — **688 rows** — and runs **95/95** checks. P03 is the delivery route: it copies those marts to BigQuery and proves the numbers still match. P04, the project in this repository, is the operations layer: it decides when the chain runs, in what order, what happens when a station fails, and how to prove what happened.

The five assets are stations on that line. `dbt_build` makes the parts from the tested P02 build. `export_marts` packs them into five CSVs plus a checksum manifest. `bq_load` ships them to BigQuery. `parity_gate` inspects the delivered tables against the local baseline. `notify` tells the team what happened. Each station owns one job, takes the previous station's output as its input, and has no business running before that input is ready.

A failed station stops the line. Nothing downstream runs on bad parts: a red `dbt_build` means no export, a bad checksum means no load, a failed load means no parity, and a failed parity means no notification. Retries are for a stuck delivery truck — a transient command failure — never for a wrong part. A wrong number delivered on time is worse than a late number, so the parity gate is a hard stop with no retry.

Dagster is the control room and the flight recorder. It holds the order, applies the retries, keeps the logs, and shows the run history. You do not have to remember what ran or trust a claim after the fact; the run record is the evidence. That is why every card below ends with a gate and a handoff, not just working code.

## 🧭 How to use these cards

- Run every command from `~/projects/beanstream-orchestrated-elt`.
- Open only the card for the gate you are on. Each card repeats its prerequisites and checks; do not infer them from memory.
- Run the **What must already exist** block first. If it fails, stop and return to the previous card. A failed check is not a hint to improvise.
- If a target file already exists, inspect it, keep the correct parts, and fix only the deviation. Never create `-v2`, `-old`, `-copy`, or a parallel project folder.
- Stop at **Stop conditions** and post the **Handoff**. Do not start the next gate early.
- Label every result as measured only after you run the check and record the output. Before that, it is a target or pending.

## 🗺️ Card map

| Card | Gate | Adds | Opens only after |
|---|---|---|---|
| [Task 2](#task-2) | Gate 2 | Five asset definitions, one job, resources, and the code location | Task 1 accepted |
| [Task 3](#task-3) | Gate 3 | `dbt_build` asset wrapping P02 | Task 2 accepted |
| [Task 4](#task-4) | Gate 4 | `export_marts` asset and manifest | Task 3 accepted |
| [Task 5](#task-5) | Gate 5 | `bq_load` asset and typed BigQuery tables | Task 4 accepted |
| [Task 6](#task-6) | Gate 6 | `parity_gate` asset and parity report | Task 5 accepted |
| [Task 7](#task-7) | Gate 7 | Retry policy and a deliberate failure drill | Task 6 accepted |
| [Task 8](#task-8) | Gate 8 | Schedule, local dry-run notifier, and runbook | Task 7 accepted |
| [Task 9](#task-9) | Gate 9 | Docs, screenshots, case study, and publication | Task 8 accepted |

The non-negotiables for every gate:

- Five marts, **688 rows total** — per-table counts owned by [docs/data-dictionary.md](docs/data-dictionary.md).
- Six KPIs — values, formulas, and the reproduced results owned by [docs/data-dictionary.md](docs/data-dictionary.md) and [docs/parity-report.md](docs/parity-report.md).
- `dbt_build` records the P02 **95/95** result, `ERROR=0`.
- No project ID, credential, token, personal email, `.env`, or absolute local path in a committed file.
- The parity gate fails the run on mismatch and has no retry.
- No result, screenshot, dataset, URL, or CI run may be claimed before it exists and has been checked.

---

<a id="task-2"></a>
## 🪜 Task 2 — Dagster asset skeleton and contracts

**Status:** completed 2026-11-26 (commit `4b61685`).

**Outcome:** A loadable Dagster code location with five asset definitions in dependency order, one asset job, typed resources, and metadata. The assets are skeletons: they log and return, and do not run the real pipeline yet.
**Timebox:** 90–120 minutes.
**Prerequisite:** Task 1 is accepted: `docs/run-contract.md` exists and the asset graph is agreed.
**Review gate:** `dagster definitions validate -w workspace.yaml` exits 0 (or the UI loads the code location), and the graph shows `dbt_build → export_marts → bq_load → parity_gate → notify` with correct upstream links. No asset executes a dbt, export, load, or parity command.

### 🧠 Why this gate exists

Without an agreed graph, every later card would invent its own asset names, upstream links, and resource fields. You would only discover the mismatch when a real command failed — after export, load, or parity code already depended on the wrong shape. This gate pins the five names and the chain before any command runs, so a later failure means bad data or a bad command, not a naming argument.

### 🔗 Where it sits in the pipeline

This is the first P04 gate. It reads the Task 1 run contract and produces the code location: five empty asset definitions, one job, typed resources, and the wiring in `workspace.yaml`. Task 3 fills in `dbt_build`, and every later asset inherits these keys and links. If a key or an upstream arrow is wrong here, the graph still loads, but the wrong station runs and every downstream gate validates the wrong thing.

### 📈 What changes when it passes

Dagster loaded a real code location and drew the line `dbt_build → export_marts → bq_load → parity_gate → notify`. You could open the UI and see five assets, their groups, and their lineage; at that gate no materialization existed yet. The next gate inherited stable asset keys and resource contracts, and the portfolio story gained its first true sentence: the pipeline has an explicit, validated topology before it has behaviour.

### 📍 Where you are

**Completed (commit `4b61685`).** Task 1 produced the run contract. When this gate opened, the repo still had scaffold placeholders: `orchestration/assets.py`, `jobs.py`, `schedules.py`, and `resources.py` held docstrings only, `workspace.yaml` had an empty `load_from`, and there was no `orchestration/definitions.py`. This gate added the five asset definitions, the job, the typed resources, and the code-location wiring; it added no real command execution, schedule, or notifier — those arrived in Tasks 3–8.

### ✅ What must already exist

| Path | Contained when this gate opened |
|---|---|
| `docs/run-contract.md` | The five asset keys, dependencies, retry policy, failure semantics, and schedule intent |
| `orchestration/assets.py` | Placeholder docstring only |
| `orchestration/jobs.py` | Placeholder docstring only |
| `orchestration/resources.py` | Placeholder docstring only |
| `workspace.yaml` | `load_from: []` at scaffold time |
| P02 container | `beanstream-dbt-postgres-1` running, marts at 688 rows |

Check the completed state:

```bash
cd ~/projects/beanstream-orchestrated-elt
test -f docs/run-contract.md && echo "run contract: present"
grep -Fq "dbt_build" docs/run-contract.md && echo "asset keys: agreed"
test -f orchestration/definitions.py && echo "definitions: present"
make check
```

**Expected:** `run contract: present`, `asset keys: agreed`, `definitions: present`, and the health check shows the P02 marts at `40/12/4/362/270 (688 total)`. If the run contract is missing, return to Task 1. If P02 is down, start it from `~/projects/beanstream-dbt` with `make up`.

### 🚦 Before you start

- Create the project virtual environment and install the pinned requirements:

  ```bash
  cd ~/projects/beanstream-orchestrated-elt
  make setup
  ```

  **Expected:** a `Dependencies installed in .venv.` line. `make setup` creates `.venv/` (git-ignored) and installs `requirements.txt`; it is safe to re-run.

- Confirm Dagster imports from that environment:

  ```bash
  .venv/bin/dagster --version
  ```

  **Expected:** a Dagster version line. If the command is missing, run `make setup` again before opening an issue.

- Re-read the asset table in `docs/run-contract.md`. Do not invent a different key, upstream link, or group.

### 🗂️ What to create

| Path | Purpose |
|---|---|
| `orchestration/resources.py` | Config contracts for the P02 workspace, BigQuery project/dataset, and local notifier |
| `orchestration/assets.py` | Five `@asset` skeletons with keys, groups, deps, and metadata |
| `orchestration/jobs.py` | One `define_asset_job` selecting all five assets |
| `orchestration/definitions.py` | `Definitions` object registering assets, job, resources, and an empty schedule list |
| `workspace.yaml` | Edit to load `orchestration.definitions` |

### 📥 Input contract

The input is the run contract, not the data itself. Each asset must declare:

| Field | Contract |
|---|---|
| Asset key | Exactly `dbt_build`, `export_marts`, `bq_load`, `parity_gate`, `notify` |
| Upstream | The previous asset in the chain; `dbt_build` has no P04 upstream |
| Group | `transform`, `publish`, `cloud`, `quality`, or `ops` |
| Metadata | Owner, predecessor, contract document, and the expected output |
| Resources | Config objects for P02, BigQuery, and the notifier; no credentials in code |

The skeleton functions must not run a command. Log a "not implemented in Task 2" message and return a small dictionary or `None`. The graph and contracts are the deliverable.

### 📤 Output contract

- `orchestration/assets.py` defines exactly five assets with the agreed keys and dependency order.
- `orchestration/jobs.py` defines one asset job selecting all five assets.
- `orchestration/resources.py` defines config/resource classes with the fields below; values are resolved at run time, not hardcoded.
- `orchestration/definitions.py` exposes a `defs` object.
- `workspace.yaml` loads the code location.
- `dagster definitions validate -w workspace.yaml` exits 0; the UI shows five assets and the chain arrows.

Resource fields: P02 container name, P02 dbt directory, P02 database/user; BigQuery project environment variable name (`BQ_PROJECT`), dataset (`beanstream_marts`), location (`US`); notifier mode (`local`) and output directory.

### 🪜 Steps

1. Read the run contract and write the resource contracts first. Use config fields, not literals:

   ```bash
   sed -n '1,200p' docs/run-contract.md
   ```

   **Expected:** the five asset keys, the retry policy, and the environment names are visible. If a field is missing, fix the contract before writing code.

2. Replace the `resources.py` placeholder with the three resource/config classes. Do not put a project ID or password in the file. Resources come first because they are how the assets stay honest: each asset asks for a configured value instead of embedding a path, project ID, or password in code.

3. Replace the `assets.py` placeholder with five skeleton assets. Use `@asset` with `deps`, `group_name`, and `metadata`. Log a clear "not implemented" message; do not call `subprocess`, `dbt`, `bq`, or a script. Empty functions are deliberate here: this gate proves the names, links, and resources load, so Task 3 can add behaviour without renaming the graph.

   **Checkpoint:**

   ```bash
   python3 -c "import orchestration.assets as a; print('assets module imports')"
   ```

   **Expected:** `assets module imports`.

4. Replace the `jobs.py` placeholder with the asset job. Replace the `schedules.py` docstring with a comment or an empty list, but do not define a schedule yet.

5. Create `orchestration/definitions.py` with the `Definitions` object. Edit `workspace.yaml` to load the module.

6. Validate the code location. Validation is the cheap check: it proves the module imports and the graph is registered before you spend time looking at the UI.

   ```bash
   dagster definitions validate -w workspace.yaml
   ```

   **Expected:** the command exits 0 and reports that the code location loaded. If your Dagster version does not expose `definitions validate`, run `dagster dev -w workspace.yaml`, open the UI, and record the command you used.

7. Open the UI and inspect the graph:

   ```bash
   dagster dev -w workspace.yaml
   ```

   **Expected:** five assets appear. `export_marts` points to `dbt_build`, `bq_load` to `export_marts`, `parity_gate` to `bq_load`, and `notify` to `parity_gate`. No asset has run yet.

### 🏁 Definition of done

- [ ] `orchestration/assets.py` defines exactly five assets with the agreed keys.
- [ ] The dependency order is `dbt_build → export_marts → bq_load → parity_gate → notify`.
- [ ] `orchestration/jobs.py` defines one job selecting all five assets.
- [ ] `orchestration/resources.py` exposes the P02, BigQuery, and notifier config without secrets.
- [ ] `orchestration/definitions.py` loads through `workspace.yaml`.
- [ ] `dagster definitions validate` exits 0, or the UI loads the code location.
- [ ] The skeleton functions do not call dbt, BigQuery, or a pipeline script.
- [ ] No project ID, credential, or absolute path is in the code.
- [ ] You can explain why the assets are the contract and the functions are still empty.

### 🛑 Stop conditions

Stop if any of these is true:

- `docs/run-contract.md` is missing or does not name all five assets.
- `make check` fails on the P02 container or marts counts.
- The code location does not load after two fixes.
- You are implementing real dbt, export, load, or parity logic. That is Task 3 or later.
- You are defining a schedule or notifier. That is Task 8.
- You are tempted to hardcode a project ID, password, or local absolute path.

### 📬 Handoff

Post the five asset keys, the job name, the resource fields, the workspace wiring, the `dagster definitions validate` output (or the UI evidence), and a screenshot-free description of the graph. State that no asset ran a real command. A reviewer must be able to load the code location and see the same graph.

**Next:** [Task 3](#task-3), locked until this gate passes.

---

<a id="task-3"></a>
## 🪜 Task 3 — dbt build asset wrapping P02

**Status:** completed 2026-12-11 (commit `c79131b`).

**Outcome:** The `dbt_build` asset runs the tested P02 `dbt build` as a subprocess, streams the command output to the Dagster log, fails on a non-zero exit, and records the 95/95 check result in run metadata. No export, load, or parity work.
**Timebox:** 90–120 minutes.
**Prerequisite:** Task 2 is accepted: the five assets load, and `dbt_build` has no P04 upstream.
**Review gate:** A real Dagster run of `dbt_build` exits 0, the materialization metadata records 95/95 and `ERROR=0`, and a deliberately broken dbt command fails the asset with a readable error.

### 🧠 Why this gate exists

A green dbt build outside the orchestrator proves nothing about the orchestrated run. Without this gate you could not tell whether Dagster actually invoked the tested command, captured its exit code, or recorded the 95/95 result. If you skip ahead, every later gate sits on an unproven first station, and a failed load might really be a dbt failure in disguise.

### 🔗 Where it sits in the pipeline

`dbt_build` is the first station. It reads the P02 checkout, container, and dbt executable from the Task 2 resources, then produces a real build, a per-run log, and materialization metadata (`exit_code=0`, `checks_total=95`, `checks_passed=95`). `export_marts` depends on this result. If `dbt_build` is wrong or swallows a non-zero exit, `export_marts` packs stale or untested marts and every number after it is suspect.

### 📈 What changes when it passes

You can point to a Dagster run where `dbt_build` materialized, the log lives under `data/runs/dbt_build/`, and metadata records 95/95 with `ERROR=0`. A deliberately broken P02 directory shows a failed run with a readable error and no downstream work. The next gate inherits a trusted "parts are good" signal, and the portfolio story gains its first real materialization.

### 📍 Where you are

**Completed (commit `c79131b`).** When this gate opened, the five-asset skeleton loaded but `dbt_build` only logged "not implemented". P02 is the tested predecessor: its `dbt build` passes 95/95 checks and produces the five marts. This gate made `dbt_build` call that command; it added no export or BigQuery work.

### ✅ What must already exist

| Path / state | Must contain |
|---|---|
| `orchestration/assets.py` | Five skeleton assets, including `dbt_build` |
| `orchestration/resources.py` | P02 dbt directory and container config |
| `workspace.yaml` | A loadable code location |
| P02 checkout | `~/projects/beanstream-dbt` with `.venv/bin/dbt` and `profiles.yml` |
| P02 container | `beanstream-dbt-postgres-1` running with the marts |

Check them:

```bash
cd ~/projects/beanstream-orchestrated-elt
dagster definitions validate -w workspace.yaml
test -x ~/projects/beanstream-dbt/.venv/bin/dbt && echo "dbt: present"
test -f ~/projects/beanstream-dbt/profiles.yml && echo "profiles: present"
make check
```

**Expected:** the code location validates; `dbt: present`; `profiles: present`; the health check shows the marts at 688 rows. If P02's venv is missing, run `make setup` in `~/projects/beanstream-dbt`; the agent does not install it for you.

### 🚦 Before you start

- Run the P02 build once outside Dagster to prove the command and the expected result:

  ```bash
  cd ~/projects/beanstream-dbt
  .venv/bin/dbt build --profiles-dir .
  ```

  **Expected:** the build completes successfully and the test summary reports `ERROR=0` with 95 total checks. If it fails, fix P02 before wrapping it.

- Return to the P04 repo. Decide how the asset will invoke the command: a small `scripts/dbt_build.sh` wrapper is preferred, because it keeps the asset Python thin and the command reviewable.
- Do not edit P02 models, tests, profiles, or raw data.

### 🗂️ What to create

| Path | Purpose |
|---|---|
| `scripts/dbt_build.sh` | Owner-written wrapper: fail fast, run the P02 build, preserve the exit code |
| `orchestration/assets.py` | Replace the `dbt_build` skeleton with the real subprocess call |
| `orchestration/resources.py` | Add/confirm the P02 directory and dbt executable config |
| `data/runs/dbt_build/` | Generated per-run log directory (gitignored) |
| `docs/run-contract.md` | Only if the command boundary needs a correction; do not rewrite the contract silently |

### 📥 Input contract

| Input | Contract |
|---|---|
| P02 directory | `~/projects/beanstream-dbt` by default; configurable, never hardcoded in the asset |
| dbt executable | `~/projects/beanstream-dbt/.venv/bin/dbt` |
| Profiles | `--profiles-dir .` from the P02 directory |
| Database | PostgreSQL 16 container `beanstream-dbt-postgres-1`, `warehouse` |
| Expected result | Exit 0 and **95/95** checks, `ERROR=0` |
| Side effect | P02 rebuilds its own marts; P04 does not write them |

The asset must pass the P02 directory as the working directory. It must not copy P02 into this repo or modify its files.

### 📤 Output contract

- The asset exits 0 only when the dbt command exits 0.
- The full command output is logged and written to a per-run file under `data/runs/dbt_build/`.
- Materialization metadata includes `exit_code=0`, `checks_total=95`, `checks_passed=95`, `command`, and `duration_seconds`.
- The asset returns a small dictionary with the run ID, log path, and result.
- A non-zero exit raises an error with the command, exit code, and log path; Dagster marks the run failed.
- No export, BigQuery, or parity call is made.

### 🪜 Steps

1. Write `scripts/dbt_build.sh`. It must use `set -euo pipefail`, resolve the P02 directory from `P02_DIR` or the config, and run the P02 dbt executable with `--profiles-dir .`. It must not contain a project ID or a hardcoded home path.

   ```bash
   chmod +x scripts/dbt_build.sh
   P02_DIR="${P02_DIR:-$HOME/projects/beanstream-dbt}" bash scripts/dbt_build.sh
   ```

   **Expected:** the script exits 0 and prints the dbt build summary. If it fails, fix the wrapper before wiring the asset.

2. Replace the `dbt_build` skeleton in `orchestration/assets.py` with a `subprocess.run` call. Capture stdout/stderr, keep the exit code, write the log, and attach the metadata. The asset must treat a non-zero dbt exit as its own failure; swallowing the code would turn a red build into a green run and let the next station pack bad parts.

3. Run the asset through Dagster:

   ```bash
   .venv/bin/dagster asset materialize -m orchestration.definitions --select dbt_build
   ```

   **Expected:** a run starts, `dbt_build` materializes, and the run metadata records 95/95 with `ERROR=0`. If the CLI rejects a flag, trigger the asset from the UI and record the command you used.

4. Prove the failure path without breaking P02. Use an invalid P02 directory in a one-off environment variable:

   ```bash
   P02_DIR=/tmp/does-not-exist .venv/bin/dagster asset materialize -m orchestration.definitions --select dbt_build
   ```

   **Expected:** the asset fails with a clear "dbt directory not found" or "command failed" message; the run status is `FAILURE`; no downstream asset runs. Reset the variable for the next run.

5. Confirm the marts were rebuilt by P02, not by P04:

   ```bash
   make check
   ```

   **Expected:** the marts line is still `40/12/4/362/270 (688 total)`.

### 🏁 Definition of done

- [ ] `scripts/dbt_build.sh` exists, is executable, and has no hardcoded project ID or absolute home path.
- [ ] `dbt_build` calls P02 and records the command, exit code, duration, and log path.
- [ ] A successful run records **95/95** and `ERROR=0` in metadata.
- [ ] A broken P02 path fails the run with a readable error.
- [ ] No downstream asset runs after the failure.
- [ ] This gate added no export, BigQuery, or parity logic.
- [ ] `make check` still shows 688 rows.
- [ ] You can explain why P04 wraps the P02 build instead of copying its models.

### 🛑 Stop conditions

Stop if any of these is true:

- The P02 `dbt build` fails outside Dagster.
- The asset succeeds when dbt exits non-zero, or the exit code is swallowed.
- The asset writes into P02 or edits its files.
- The run metadata has no check count or no log path.
- You are about to implement the export, load, or parity asset. That is Task 4 or later.
- A project ID, credential, or absolute path appears in a committed file.

### 📬 Handoff

Post `scripts/dbt_build.sh`, the relevant `orchestration/assets.py` section, the successful run metadata (95/95, `ERROR=0`), the failed-run output, and the log path. State the command boundary and confirm P02 was only read/called, not edited.

**Next:** [Task 4](#task-4), locked until this gate passes.

---

<a id="task-4"></a>
## 🪜 Task 4 — Export marts asset

**Status:** completed 2026-12-11 (commit `c59bf4f`).

**Outcome:** The `export_marts` asset depends on `dbt_build`, exports the five marts to CSV plus a checksum manifest, validates the 688-row contract, and records rows, bytes, and checksums in metadata. No cloud load.
**Timebox:** 90–150 minutes.
**Prerequisite:** Task 3 is accepted: `dbt_build` materializes with 95/95 and the failure path works.
**Review gate:** The manifest validator prints `manifest OK: 5 tables, 688 rows`; the five CSVs have exact headers, PK order, ISO dates, lowercase booleans, and 2-decimal money; the asset metadata matches the manifest.

### 🧠 Why this gate exists

The cloud load is hard to debug and costly to repeat. If you ship raw Postgres output straight to BigQuery, small format problems — `t`/`f` booleans, three-decimal money, a missing header, the wrong row count — become load errors or silently wrong tables. This gate catches those locally, where the fix is a script change rather than a cloud cleanup.

### 🔗 Where it sits in the pipeline

`export_marts` sits directly after `dbt_build`. It reads the rebuilt marts through `scripts/p02_psql.sh` and produces five CSVs plus `manifest.json`, the checksummed contract that says exactly what will be loaded. `bq_load` depends on that manifest and those files; `parity_gate` later compares the cloud tables to the same 688-row baseline. If the export is wrong, `bq_load` ships bad parts and parity can only confirm the same mistake on both sides.

### 📈 What changes when it passes

You have five deterministic CSVs in `data/export/`, a manifest that matches their bytes and rows, and an asset metadata record for the 688-row total. The validator prints `manifest OK: 5 tables, 688 rows` without human eyeballing. `bq_load` inherits a file contract it can trust, and the portfolio story gains the "packed and checked before shipping" step.

### 📍 Where you are

**Completed (commit `c59bf4f`).** `dbt_build` already produced the tested P02 marts inside Dagster; when this gate opened there was no export script, CSV, manifest, or `export_marts` logic. This gate added the local export and its validation; it created no BigQuery dataset and ran no load.

### ✅ What must already exist

| Path / state | Must contain |
|---|---|
| `orchestration/assets.py` | A working `dbt_build` and an `export_marts` skeleton |
| P02 container | Five marts at 40 / 12 / 4 / 362 / 270 |
| `data/export/` | Writable, currently `.gitkeep` only |
| `docs/data-dictionary.md` | The five table contracts and column types |

Check them:

```bash
cd ~/projects/beanstream-orchestrated-elt
.venv/bin/dagster asset materialize -m orchestration.definitions --select dbt_build
make check
ls -A data/export
```

**Expected:** `dbt_build` materializes; the marts line is `40/12/4/362/270 (688 total)`; `data/export` contains only `.gitkeep`. If `dbt_build` fails, return to Task 3.

### 🚦 Before you start

- Read the export contract in `docs/data-dictionary.md` and the P02 table types.
- Confirm the container is reachable through `scripts/p02_psql.sh`.
- Decide the CSV formatting rules now: UTF-8, LF, no BOM, header row, PK order, ISO dates, lowercase `true`/`false`, two-decimal money.
- Do not pre-filter the fact table. All 270 lines, including cancellations, belong in the export.

### 🗂️ What to create

| Path | Purpose |
|---|---|
| `scripts/export_marts.sh` | Owner-written export of five CSVs plus `manifest.json` |
| `orchestration/assets.py` | Replace the `export_marts` skeleton with the real call |
| `data/export/*.csv` | Generated, gitignored |
| `data/export/manifest.json` | Generated, gitignored |
| `data/runs/export_marts/` | Generated per-run log directory (gitignored) |

### 📥 Input contract

| Table | Grain | Key | Rows | Columns |
|---|---|---|---:|---|
| `dim_customer` | one customer | `customer_id` | 40 | `customer_id`, `full_name`, `email`, `city`, `country`, `signup_date` |
| `dim_product` | one product | `product_id` | 12 | `product_id`, `product_name`, `category`, `unit_price` |
| `dim_channel` | one channel | `channel_id` | 4 | `channel_id`, `channel` |
| `dim_date` | one day | `date_id` | 362 | `date_id`, `full_date`, `year`, `quarter`, `month`, `month_name`, `day`, `day_of_week`, `day_name`, `is_weekend`, `month_start` |
| `fct_sales` | one order line | `order_item_id` | 270 | `order_item_id`, `order_id`, `date_id`, `customer_id`, `product_id`, `channel_id`, `order_status`, `quantity`, `unit_price`, `line_amount` |

Total: **688 rows**. `line_amount` is exported as stored, not recomputed or re-rounded.

### 📤 Output contract

- Five CSVs in `data/export/`, one header row each, rows ordered by the primary key.
- UTF-8, LF, no BOM; dates as `YYYY-MM-DD`; booleans as lowercase `true`/`false`; money with exactly two decimals.
- `manifest.json` has `source`, `exported_at_utc`, and exactly five table entries. Each entry has `file`, `rows`, `bytes`, `sha256`, and `columns`.
- Total data rows: **688**.
- The asset metadata records the export time, per-table rows, total bytes, and a manifest path.
- No project ID, token, or absolute path in a cell or manifest.

### 🪜 Steps

1. Write `scripts/export_marts.sh`. It must query the five marts through `scripts/p02_psql.sh`, write the five CSVs, and build the manifest with row counts, byte sizes, and SHA-256 checksums. The manifest is the handoff contract: `bq_load` and the parity baseline can trust rows, bytes, and hashes without re-reading Postgres.

   ```bash
   chmod +x scripts/export_marts.sh
   bash scripts/export_marts.sh
   ```

   **Expected:** `export OK: 5 tables, 688 rows`.

2. Validate the output with a real check, not by eye. This is the last cheap checkpoint before the cloud: a bad header, count, or checksum is a local script fix now and a cloud cleanup later.

   ```bash
   python3 - <<'PY'
   import csv
   import hashlib
   import json
   import re
   from pathlib import Path

   root = Path("data/export")
   expected = {
       "dim_customer": (40, ["customer_id", "full_name", "email", "city", "country", "signup_date"]),
       "dim_product": (12, ["product_id", "product_name", "category", "unit_price"]),
       "dim_channel": (4, ["channel_id", "channel"]),
       "dim_date": (362, ["date_id", "full_date", "year", "quarter", "month", "month_name",
                          "day", "day_of_week", "day_name", "is_weekend", "month_start"]),
       "fct_sales": (270, ["order_item_id", "order_id", "date_id", "customer_id", "product_id",
                           "channel_id", "order_status", "quantity", "unit_price", "line_amount"]),
   }
   manifest = json.loads((root / "manifest.json").read_text(encoding="utf-8"))
   assert set(manifest["tables"]) == set(expected)
   total = 0
   for name, (rows, columns) in expected.items():
       entry = manifest["tables"][name]
       payload = (root / entry["file"]).read_bytes()
       assert entry["rows"] == rows, f"{name}: rows"
       assert entry["bytes"] == len(payload), f"{name}: bytes"
       assert entry["sha256"] == hashlib.sha256(payload).hexdigest(), f"{name}: sha256"
       assert entry["columns"] == columns, f"{name}: columns"
       with (root / entry["file"]).open(newline="", encoding="utf-8") as handle:
           reader = csv.reader(handle)
           assert next(reader) == columns, f"{name}: header"
           assert sum(1 for _ in reader) == rows, f"{name}: csv rows"
       total += rows
   assert total == 688
   print("manifest OK: 5 tables, 688 rows")
   PY
   ```

   **Expected:** `manifest OK: 5 tables, 688 rows`. A hash, byte, header, row, boolean, or money failure means the export is not ready; fix it and rerun.

3. Replace the `export_marts` skeleton in `orchestration/assets.py` with the real call. Attach the manifest summary as metadata.

4. Run the two-asset chain. Selecting `dbt_build+` proves the dependency, not just the script: Dagster must materialize the producer before it runs the consumer.

   ```bash
   .venv/bin/dagster asset materialize -m orchestration.definitions --select "dbt_build+"
   ```

   **Expected:** both `dbt_build` and `export_marts` materialize; the export metadata shows 688 rows; the manifest validator still passes.

5. Prove a failure is caught: temporarily point the export at a missing table in a one-off environment variable if your script supports it, or rename a generated CSV and rerun the validator. Restore the file afterwards.

   **Expected:** the validator fails with a clear message; do not weaken the check to make it pass.

### 🏁 Definition of done

- [ ] `scripts/export_marts.sh` exists, is executable, and fails on error.
- [ ] Five CSVs plus `manifest.json` exist and are gitignored.
- [ ] The manifest validator prints `manifest OK: 5 tables, 688 rows`.
- [ ] Headers, PK order, ISO dates, lowercase booleans, and 2-decimal money are correct.
- [ ] `export_marts` depends on `dbt_build` and records rows, bytes, and checksums in metadata.
- [ ] A broken manifest fails the asset; the check is not weakened.
- [ ] This gate added no BigQuery dataset, load, or parity logic.
- [ ] You can explain why cancellations are exported but excluded from the revenue KPI.

### 🛑 Stop conditions

Stop if any of these is true:

- `dbt_build` is not green.
- Any count differs from 40 / 12 / 4 / 362 / 270, or the total is not 688.
- `is_weekend` is `t`/`f`, `True`/`False`, or mixed case.
- A money column has one decimal, three decimals, or a currency symbol.
- A manifest byte, hash, row count, or column list disagrees with the file.
- You are about to create the BigQuery dataset or a load script. That is Task 5.
- You are about to hand-edit a generated CSV instead of fixing the exporter.

### 📬 Handoff

Post `scripts/export_marts.sh`, the `export OK` line, the `manifest OK: 5 tables, 688 rows` output, the `export_marts` metadata, and the two-asset run status. State the formatting decisions and confirm no cloud call was made.

**Next:** [Task 5](#task-5), locked until this gate passes.

---

<a id="task-5"></a>
## 🪜 Task 5 — BigQuery load asset

**Status:** completed 2026-12-11 (commit `f84ed68`).

**Outcome:** The `bq_load` asset depends on `export_marts`, creates or reuses `beanstream_marts` in `US`, loads the five CSVs with explicit schemas and `--replace`, and records the five table counts. No parity check yet.
**Timebox:** 90–150 minutes.
**Prerequisite:** Task 4 is accepted: the manifest validates at 688 rows and the export asset is green.
**Review gate:** BigQuery has five typed tables at 40 / 12 / 4 / 362 / 270; money is `NUMERIC`; a second load leaves the counts unchanged; no project ID is committed.

### 🧠 Why this gate exists

A load can look successful and still be wrong: a CSV header consumed as data, a money column typed as `STRING`, a second run that appends duplicates. This gate removes that ambiguity by checking the actual cloud tables, their types, and their counts after the load. Without it, parity would be comparing against a warehouse you have not inspected.

### 🔗 Where it sits in the pipeline

`bq_load` reads the Task 4 manifest and CSVs and produces `beanstream_marts` in `US`: five typed tables at 40 / 12 / 4 / 362 / 270. `parity_gate` depends on those tables and treats them as the cloud side of the comparison. If a type is wrong or a row is dropped, parity fails for the wrong reason, or worse, passes against a mistyped column.

### 📈 What changes when it passes

BigQuery holds five tables with the expected names, column order, and types, and a second load leaves the counts unchanged. You can see the counts and schema directly, and `docs/load-log.md` records the evidence. `parity_gate` inherits a known, idempotent cloud state, and the portfolio story gains the "delivered to the cloud, twice, without drift" claim.

### 📍 Where you are

**Completed (commit `f84ed68`).** The local export was verified. BigQuery access was available; P03 had proved the cloud contract, but P04 had no dataset, schema, or load asset. This gate added the typed load; it added no KPI SQL, parity, benchmark, or notification.

### ✅ What must already exist

| Path / state | Must contain |
|---|---|
| `data/export/manifest.json` | Five tables, 688 rows, valid checksums |
| `data/export/*.csv` | Five validated CSVs |
| `orchestration/assets.py` | A working `export_marts` and a `bq_load` skeleton |
| `bq` CLI | Installed and authenticated for the target project |
| `BQ_PROJECT` | Set in the shell, never in a tracked file |
| BigQuery dataset | `beanstream_marts` may exist from P03; reuse it only if it is in `US` |

Check them:

```bash
cd ~/projects/beanstream-orchestrated-elt
python3 - <<'PY'
import json
from pathlib import Path
m = json.loads(Path("data/export/manifest.json").read_text())
assert set(m["tables"]) == {"dim_customer", "dim_product", "dim_channel", "dim_date", "fct_sales"}
assert sum(e["rows"] for e in m["tables"].values()) == 688
print("manifest: 5 tables, 688 rows")
PY
test -n "${BQ_PROJECT:-}" || export BQ_PROJECT="$(gcloud config get-value project 2>/dev/null)"
test -n "$BQ_PROJECT" && echo "BQ_PROJECT is set"
bq --project_id="$BQ_PROJECT" query --use_legacy_sql=false --format=csv "SELECT 1 AS ok"
```

**Expected:** `manifest: 5 tables, 688 rows`; `BQ_PROJECT is set`; the query returns `ok` / `1`. If the command is missing or unauthenticated, return to the P03 access guide or your own auth notes. Do not paste the project ID into a file.

### 🚦 Before you start

- Confirm the project has no billing account and uses BigQuery Sandbox. If billing is attached, stop; this project is Sandbox-only.
- Check whether `beanstream_marts` already exists and, if it does, that it is in `US`:
  ```bash
  bq --project_id="$BQ_PROJECT" show --dataset "$BQ_PROJECT:beanstream_marts" --format=prettyjson 2>/dev/null | grep -m1 '"location"' || echo "dataset absent"
  ```
  **Expected:** `"location": "US"` or `dataset absent`. If it exists elsewhere, stop.
- Reconfirm the export formatting rules. A load cannot repair a bad CSV.
- Do not add partitioning, clustering, labels, or a table-expiry override for the first load.

### 🗂️ What to create

| Path | Purpose |
|---|---|
| `bq/schemas/dim_customer.json` | Six-field schema |
| `bq/schemas/dim_product.json` | Four-field schema |
| `bq/schemas/dim_channel.json` | Two-field schema |
| `bq/schemas/dim_date.json` | Eleven-field schema |
| `bq/schemas/fct_sales.json` | Ten-field schema |
| `scripts/load_marts.sh` | Owner-written idempotent dataset create + five loads |
| `orchestration/assets.py` | Replace the `bq_load` skeleton with the real call |
| `data/runs/bq_load/` | Generated per-run log directory (gitignored) |
| `docs/load-log.md` | Owner-written run record: dataset, location, counts, schema, rerun proof |

### 📥 Input contract

| File | Expected rows |
|---|---:|
| `data/export/dim_customer.csv` | 40 |
| `data/export/dim_product.csv` | 12 |
| `data/export/dim_channel.csv` | 4 |
| `data/export/dim_date.csv` | 362 |
| `data/export/fct_sales.csv` | 270 |

Dataset: `beanstream_marts`, location `US`. Project from `BQ_PROJECT`; no project ID in a schema, script, log, or README. Every schema field is mode `NULLABLE`.

Types: `customer_id`, `product_id`, `channel_id`, `date_id`, `order_item_id`, `order_id`, `quantity` are `INT64`; names, email, city, country, category, status, channel are `STRING`; `unit_price`, `line_amount` are `NUMERIC`; `signup_date`, `full_date`, `month_start` are `DATE`; `is_weekend` is `BOOL`.

### 📤 Output contract

- `beanstream_marts` exists in `US`; five tables exist with the exact names and column order.
- Counts are 40 / 12 / 4 / 362 / 270, total 688.
- Money is `NUMERIC`; keys and quantities are `INT64`; dates are `DATE`; `is_weekend` is `BOOL`.
- The load is rerun-safe: an existing dataset in `US` is reused, and every table load uses `--replace`, `--source_format=CSV`, `--skip_leading_rows=1`, and an explicit schema.
- The script requires `BQ_PROJECT`, fails safely when it is unset, and contains no literal project ID.
- `docs/load-log.md` records the dataset/location, UTC time, `bq version`, commands, counts, schema check, and second-load proof.
- The asset metadata records the dataset, location, counts, and load log path.

### 🪜 Steps

1. Write the five schema JSON files. Validate them:

   ```bash
   for f in bq/schemas/*.json; do python3 -m json.tool "$f" >/dev/null || exit 1; done
   echo "schemas: valid JSON"
   ```

   **Expected:** `schemas: valid JSON`, five files, no project ID.

2. Write `scripts/load_marts.sh`. It must use `set -euo pipefail`, require `BQ_PROJECT`, create the dataset only if absent, fail if it exists in a non-`US` location, and load dimensions first and the fact last. `--replace` is what makes the load rerun-safe: without it a second run either appends or collides, and the counts stop meaning anything.

   ```bash
   chmod +x scripts/load_marts.sh
   bash scripts/load_marts.sh
   ```

   **Expected:** five successful load jobs, no schema error, no duplicate-table failure, and no billing-account error.

3. Verify the counts. Count the loaded tables, not the manifest, so a silently dropped or doubled row cannot hide behind a correct local file:

   ```bash
   bq --project_id="$BQ_PROJECT" query --use_legacy_sql=false --format=csv "
   SELECT 'dim_customer' AS table_name, COUNT(*) AS row_count FROM \`$BQ_PROJECT.beanstream_marts.dim_customer\`
   UNION ALL SELECT 'dim_product', COUNT(*) FROM \`$BQ_PROJECT.beanstream_marts.dim_product\`
   UNION ALL SELECT 'dim_channel', COUNT(*) FROM \`$BQ_PROJECT.beanstream_marts.dim_channel\`
   UNION ALL SELECT 'dim_date', COUNT(*) FROM \`$BQ_PROJECT.beanstream_marts.dim_date\`
   UNION ALL SELECT 'fct_sales', COUNT(*) FROM \`$BQ_PROJECT.beanstream_marts.fct_sales\`
   ORDER BY table_name"
   ```

   **Expected:** five rows with 40, 12, 4, 362, and 270. Check each name/value pair, not only the sequence.

4. Verify money and key types. Types are checked separately because a `STRING` money column can load without error and still break every KPI built on it.

   ```bash
   bq --project_id="$BQ_PROJECT" show --schema --format=prettyjson "$BQ_PROJECT:beanstream_marts.dim_product"
   bq --project_id="$BQ_PROJECT" show --schema --format=prettyjson "$BQ_PROJECT:beanstream_marts.fct_sales"
   ```

   **Expected:** `unit_price` and `line_amount` are `NUMERIC`; IDs and quantities are `INT64`; dates are `DATE`; `is_weekend` is `BOOL`/`BOOLEAN`.

5. Replace the `bq_load` skeleton in `orchestration/assets.py`. It must depend on `export_marts`, call the load script, and attach the counts and log path as metadata. It must fail if `BQ_PROJECT` is unset.

6. Run the three-asset chain:

   ```bash
   .venv/bin/dagster asset materialize -m orchestration.definitions --select "dbt_build++"
   ```

   **Expected:** `dbt_build`, `export_marts`, and `bq_load` materialize; the load metadata shows 688 rows.

7. Prove rerun safety: run the load asset again and repeat the count query.

   **Expected:** the second load succeeds and the counts are unchanged. If a count changes, fix the flags; do not append.

8. Write `docs/load-log.md` with the dataset/location, UTC time, `bq version`, commands, five results, counts, schema check, second-load proof, and the 60-day Sandbox expiry note. Redact the project ID from any pasted output.

### 🏁 Definition of done

- [ ] Five schema files are valid and match the exact field orders/types.
- [ ] `beanstream_marts` exists in `US`; five tables exist.
- [ ] Counts are 40 / 12 / 4 / 362 / 270; total 688.
- [ ] Money is `NUMERIC`; dates are `DATE`; `is_weekend` is `BOOL`; keys/quantities are `INT64`.
- [ ] A second load leaves the counts unchanged.
- [ ] `bq_load` depends on `export_marts` and records the dataset, location, counts, and log path.
- [ ] `docs/load-log.md` records the run and the Sandbox expiry note.
- [ ] No project ID appears in a schema, script, log, README, or screenshot.
- [ ] This gate added no KPI SQL, parity script, or notification work.

### 🛑 Stop conditions

Stop if any of these is true:

- `bq` is missing, unauthenticated, or `BQ_PROJECT` is empty.
- The project has a billing account attached.
- The dataset exists in a location other than `US`.
- Any table count differs from 40 / 12 / 4 / 362 / 270.
- A money column is `STRING` or `FLOAT`; a date is `STRING`; `is_weekend` is `STRING`.
- The second load changes a count or creates duplicates.
- A project ID, token, credential, or `.env` appears in a tracked file.
- You are about to write the KPI parity SQL or script. That is Task 6.

### 📬 Handoff

Post the five schema files, `scripts/load_marts.sh`, the counts table, the schema output for `dim_product` and `fct_sales`, the second-load proof, the `bq_load` metadata, and `docs/load-log.md`. Confirm the location and that no project ID is committed.

**Next:** [Task 6](#task-6), locked until this gate passes.

---

<a id="task-6"></a>
## 🪜 Task 6 — Parity gate asset

**Status:** completed 2026-12-11 (commit `e2c29e5`).

**Outcome:** The `parity_gate` asset depends on `bq_load`, runs six KPIs, five counts, four foreign-key orphan checks, and five duplicate-primary-key checks, writes a parity report, and fails the Dagster run on any mismatch. No notification yet.
**Timebox:** 90–150 minutes.
**Prerequisite:** Task 5 is accepted: five typed tables at 40 / 12 / 4 / 362 / 270 and money is `NUMERIC`.
**Review gate:** 6/6 KPIs PASS, 5/5 counts PASS, all four orphan checks are 0, all five duplicate-PK checks are 0, and the asset exits 0. The report records the actual values and the method.

### 🧠 Why this gate exists

This is where "it loaded" becomes "it is the same data." Without a hard gate, a missing row, a wrong cancellation denominator, or a double-counted order could reach the team inside a confident success message. The gate exists so a wrong number fails loudly before anyone is told the run is good.

### 🔗 Where it sits in the pipeline

`parity_gate` reads the Task 4 local baseline and the Task 5 cloud tables. It produces the six KPI values, five count checks, four orphan checks, five duplicate-key checks, and a written parity report. `notify` depends on this gate. If parity is wrong or allowed to warn and continue, the notifier announces a success that the evidence does not support.

### 📈 What changes when it passes

You can show 6/6 KPIs, 5/5 counts, zero orphans, and zero duplicate keys, with the actual values and method recorded in `docs/parity-report.md`. A deliberate mismatch makes the asset fail. `notify` inherits a trustworthy go/no-go signal, and the portfolio story gains its strongest claim: the cloud copy was proven equal to the tested local marts.

### 📍 Where you are

**Completed (commit `e2c29e5`).** BigQuery had the five tables and the local export was the source of truth; when this gate opened there was no KPI SQL, parity script, parity asset, or report. This gate built the hard stop in the chain; it added no schedule, notification, benchmark, or publication.

### ✅ What must already exist

| Path | Must contain |
|---|---|
| `data/export/manifest.json` | Valid 688-row manifest |
| `beanstream_marts` | Five tables with the correct counts |
| `orchestration/assets.py` | A working `bq_load` and a `parity_gate` skeleton |
| `data/parity/` | Writable, currently `.gitkeep` only |
| `sql/` | Writable, currently `.gitkeep` only |

Check them:

```bash
cd ~/projects/beanstream-orchestrated-elt
test -f data/export/manifest.json && echo "manifest: present"
export BQ_PROJECT="${BQ_PROJECT:-$(gcloud config get-value project 2>/dev/null)}"
bq --project_id="$BQ_PROJECT" query --use_legacy_sql=false --format=csv \
  "SELECT COUNT(*) AS fct_rows FROM \`$BQ_PROJECT.beanstream_marts.fct_sales\`"
test -d sql && echo "sql dir: present"
```

**Expected:** `manifest: present`; `fct_rows` is `270`; `sql dir: present`. If not, finish Task 5 first.

### 🚦 Before you start

- Write the KPI scope down before writing SQL: revenue, orders, units, AOV, and customers with orders use `order_status <> 'cancelled'`; cancellation rate uses all orders.
- Use BigQuery Standard SQL (`--use_legacy_sql=false`).
- Do not reference a project ID inside `sql/kpi_parity.sql`; the query runs with the default project.
- Decide now that a mismatch is debugged, not papered over. Never edit the baseline to match the cloud result.
- Reuse the P03 parity contract if helpful, but write the P04 script and keep it independent.

### 🗂️ What to create

| Path | Purpose |
|---|---|
| `sql/kpi_parity.sql` | BigQuery Standard SQL, one row with six KPI columns |
| `scripts/parity_gate.sh` | Runs the KPI query and all integrity checks, exits non-zero on failure |
| `data/parity/cloud_kpis.csv` | Generated cloud KPI row (gitignored) |
| `orchestration/assets.py` | Replace the `parity_gate` skeleton with the real call |
| `docs/parity-report.md` | Actual run record: values, method, result |
| `data/runs/parity_gate/` | Generated per-run log directory (gitignored) |

### 📥 Input contract

**Local target:** revenue 7261.50, orders 99, units 448, AOV 73.35, cancellation 0.1750, customers with orders 39; counts 40 / 12 / 4 / 362 / 270.

**Cloud tables:** `beanstream_marts` loaded from the same export. Cancelled lines stay in the fact; 21 cancelled orders and 40 cancelled lines.

| Metric | Definition | Scope | Target | Rounding |
|---|---|---|---:|---|
| `revenue` | `SUM(line_amount)` | non-cancelled | 7261.50 | 2 dp |
| `orders` | `COUNT(DISTINCT order_id)` | non-cancelled | 99 | integer |
| `units` | `SUM(quantity)` | non-cancelled | 448 | integer |
| `aov` | `SAFE_DIVIDE(SUM(line_amount), COUNT(DISTINCT order_id))` | non-cancelled | 73.35 | 2 dp |
| `cancellation_rate` | cancelled distinct orders ÷ all distinct orders | all rows | 0.1750 | 4 dp |
| `customers_with_orders` | `COUNT(DISTINCT customer_id)` | non-cancelled | 39 | integer |

### 📤 Output contract

- `sql/kpi_parity.sql` returns one row with the six columns in the exact order and uses `SAFE_DIVIDE` and `ROUND`.
- `data/parity/cloud_kpis.csv` has a header plus one row.
- `scripts/parity_gate.sh` compares the six KPIs, five counts, four FK orphan checks, and five duplicate-PK checks; it prints every result and exits 1 on any failure.
- The `parity_gate` asset fails the Dagster run on a non-zero script exit and records the KPI/count summary in metadata.
- `docs/parity-report.md` records the actual values, method, result, and any porting note.
- No project ID appears in the SQL, CSV, script, or report.

### 🪜 Steps

1. Write `sql/kpi_parity.sql` to the contract. Run it once manually:

   ```bash
   mkdir -p data/parity
   bq --project_id="$BQ_PROJECT" query --use_legacy_sql=false --format=csv "$(< sql/kpi_parity.sql)" > data/parity/cloud_kpis.csv
   sed -n '1,2p' data/parity/cloud_kpis.csv
   ```

   **Expected:** a header and one row with the six target values. If a value differs, inspect scope and rounding before writing the gate.

2. Write `scripts/parity_gate.sh`. It must run the KPI query, compare with the targets, run the five counts, the four orphan checks (`customer_id`, `product_id`, `channel_id`, `date_id`), and the five duplicate-PK checks (`dim_customer.customer_id`, `dim_product.product_id`, `dim_channel.channel_id`, `dim_date.date_id`, `fct_sales.order_item_id`). Do not test `order_id` uniqueness. The gate has no retry on purpose: a mismatch means the data or the logic is wrong, and retrying would only reproduce the same wrong number.

   ```bash
   chmod +x scripts/parity_gate.sh
   bash scripts/parity_gate.sh; echo "parity exit=$?"
   ```

   **Expected:** six per-metric `PASS` lines, `5/5` counts PASS, four orphan checks at 0, five duplicate-PK checks at 0, and `parity exit=0`.

3. If a KPI fails, debug in this order: cancellation as a fraction, cancelled filter on revenue/orders/units, distinct order count, customer filter, AOV from unrounded revenue, then CSV formatting. Never edit the target.

4. Replace the `parity_gate` skeleton in `orchestration/assets.py`. It must depend on `bq_load`, call the script, fail on non-zero exit, and attach the KPI/count summary to metadata.

5. Run the four-asset chain. The `notify` skeleton may also be selected, but it only logs; the parity result is what matters here.

   ```bash
   .venv/bin/dagster asset materialize -m orchestration.definitions --select "dbt_build+++"
   ```

   **Expected:** the four working assets materialize in order; the parity metadata shows 6/6 KPIs and 5/5 counts.

6. Prove the gate is real: use a one-off test that changes one target in a temporary copy, or run the script with a deliberately wrong expected value. The gate must exit 1. Restore the target afterwards. A gate that warns and continues is not a gate, so the deliberate mismatch proves the chain actually stops.

   **Expected:** the run or script fails with a clear mismatch; the gate does not warn and continue.

7. Write `docs/parity-report.md` with the actual baseline/cloud values, counts, integrity checks, commands, and method.

### 🏁 Definition of done

- [ ] `sql/kpi_parity.sql` returns one row with the six columns in order.
- [ ] All six KPIs match: 7261.50 / 99 / 448 / 73.35 / 0.1750 / 39.
- [ ] Five counts match: 40 / 12 / 4 / 362 / 270.
- [ ] Four FK orphan checks are 0.
- [ ] Five duplicate-PK checks are 0; `order_id` is not treated as unique.
- [ ] `parity_gate` depends on `bq_load` and fails the Dagster run on mismatch.
- [ ] `docs/parity-report.md` records the real run and method.
- [ ] No baseline file was edited to make a check pass.
- [ ] This gate added no notification, schedule, benchmark, or publication work.

### 🛑 Stop conditions

Stop if any of these is true:

- Any KPI or count fails after the debugging order.
- Cancellation is `17.50` or `0.175` instead of `0.1750`.
- An orphan or duplicate count is nonzero.
- The gate exits 0 because it skipped a check or compared zero rows.
- The SQL or report contains a project ID, token, or local path.
- You are about to add a retry to the parity gate. A data mismatch must fail.
- You are about to write the notifier or schedule. That is Task 8.

### 📬 Handoff

Post `sql/kpi_parity.sql`, `data/parity/cloud_kpis.csv`, the full parity script output, the parity asset metadata, and `docs/parity-report.md`. Include one sentence naming the porting or scope issue you hit and how you handled it.

**Next:** [Task 7](#task-7), locked until this gate passes.

---

<a id="task-7"></a>
## 🪜 Task 7 — Retries and deliberate failure injection

**Status:** completed 2026-12-11 (commit `35e619a`).

**Outcome:** A retry policy on the transient command assets, a documented failure-injection hook, and a real drill showing three attempts, a failed run, and a clean recovery. The parity gate stays non-retrying.
**Timebox:** 60–120 minutes.
**Prerequisite:** Task 6 is accepted: the parity gate is green and the four-asset chain materializes.
**Review gate:** The drill shows the intended attempt count, the final run status is `FAILURE`, the log names the injected failure, and a clean rerun succeeds. `docs/failure-drills.md` records the evidence.

### 🧠 Why this gate exists

Retries are easy to add and easy to abuse. Without a real drill you cannot tell whether a retry recovers a stuck command or hides a data defect, and you cannot show that a failed station really stops the line. This gate makes both behaviours visible once, on purpose, instead of discovering them during an incident.

### 🔗 Where it sits in the pipeline

The retry policy attaches to the transient command stations (`dbt_build`, `export_marts`, `bq_load`) after their logic is proven; `parity_gate` deliberately gets none. The `P04_FAIL_STAGE` hook injects a failure before the external call and produces a run with three attempts and a final `FAILURE`. The clean recovery run then feeds the Task 8 notifier. If retries are too broad, a data failure becomes a false success and everything downstream trusts it.

### 📈 What changes when it passes

Dagster's run history shows the intended attempt count, the final failed status, and the recovery run, and `docs/failure-drills.md` records the command, run ID, and lesson. You can explain why a stuck truck is retried but a wrong part is not. Task 8 inherits a proven failure path, and the portfolio story gains the operational maturity claim: the chain fails safely and recovers honestly.

### 📍 Where you are

**Completed (commit `35e619a`).** The chain ran and the parity gate was a hard stop, but there was no retry policy and no proof that a failure was visible. This gate added retries and a controlled failure drill; it added no schedule or notification — those were Task 8.

### ✅ What must already exist

| Path / state | Must contain |
|---|---|
| `orchestration/assets.py` | Four working assets and the `notify` skeleton |
| `orchestration/jobs.py` | The full asset job |
| `docs/run-contract.md` | The retry and failure semantics |
| A green four-asset run | 6/6 KPIs, 5/5 counts, 0 orphans, 0 duplicate keys |

Check them:

```bash
cd ~/projects/beanstream-orchestrated-elt
.venv/bin/dagster asset materialize -m orchestration.definitions --select "dbt_build+++"
grep -Fq "max 2 retries" docs/run-contract.md && echo "retry contract: present"
test -d data/runs && echo "run logs: present"
```

**Expected:** the four-asset chain is green; `retry contract: present`; `run logs: present`. If the chain is not green, return to Task 6.

### 🚦 Before you start

- Re-read the retry policy in the run contract. Retry only transient command failures, not data failures.
- Choose a failure hook that is explicit and safe: for example, an environment variable `P04_FAIL_STAGE` checked by the asset before the external call. Document it; do not hide it in a random code path.
- Inject before the external call so a failed drill cannot leave a partial table or a half-written manifest.
- Do not retry `parity_gate`. Do not retry a validation failure that indicates bad data.

### 🗂️ What to create

| Path | Purpose |
|---|---|
| `orchestration/assets.py` | Add `RetryPolicy` and the failure hook to the intended assets |
| `docs/failure-drills.md` | Owner-written drill record: command, attempts, run ID, final status, recovery |
| `data/runs/failure_drills/` | Generated drill logs (gitignored) |
| `docs/run-contract.md` | Only if the retry contract needs a correction; do not rewrite it silently |
| `docs/runbook.md` | Start it with the failure and recovery path; finish in Task 8 |

### 📥 Input contract

| Input | Contract |
|---|---|
| Retry scope | `dbt_build`, `export_marts`, `bq_load` |
| Retry limit | Max **2 retries** (3 total attempts), **30-second delay** |
| Non-retry scope | `parity_gate` and any data-validation failure |
| Notifier retry | Max **1 retry** for a local write failure |
| Failure hook | `P04_FAIL_STAGE` with values `dbt_build`, `export_marts`, `bq_load`, or `notify` |
| Injection point | Before the external command or write, so no partial side effect |
| Recovery | Unset the hook and rerun the asset or the job |

### 📤 Output contract

- The retry policy is visible on the three command assets and absent from `parity_gate`.
- The failure hook raises a clear error naming the stage and is documented in `docs/failure-drills.md`.
- The drill records three attempts for the injected stage, the final `FAILURE`, and no downstream materialization.
- A clean recovery run materializes all five assets and passes parity.
- `docs/failure-drills.md` has one real drill, the command, the run ID, the attempt count, the final status, and the recovery result.
- No real notification credential is used.

### 🪜 Steps

1. Add `RetryPolicy(max_retries=2, delay=30)` to `dbt_build`, `export_marts`, and `bq_load`. Do not add it to `parity_gate`. Two retries is a ceiling for a stuck command, not a loop until success; parity failures are not transient, so they get no retry at all.

2. Add the `P04_FAIL_STAGE` hook to each retried asset, before the external call. The error message must include the stage name and that the failure was injected. Injecting before the external call means a failed drill cannot leave a half-written manifest, a partially replaced table, or a stray notification behind.

3. Run the drill on the load stage:

   ```bash
   P04_FAIL_STAGE=bq_load .venv/bin/dagster asset materialize -m orchestration.definitions --select bq_load
   ```

   **Expected:** three attempts, a final `FAILURE`, and a log line naming the injected `bq_load` failure. No table is partially loaded.

4. Capture the run ID and attempt count from the terminal or UI. Record them in `docs/failure-drills.md`.

5. Run the clean recovery:

   ```bash
   unset P04_FAIL_STAGE
   .venv/bin/dagster asset materialize -m orchestration.definitions --select "dbt_build++++"
   ```

   **Expected:** all five assets materialize, the parity gate is green, and the notification asset records the success. If the notifier is still a skeleton, stop after the parity gate and note that Task 8 completes the chain.

6. Prove the parity gate does not retry. Inject a data mismatch in a temporary copy of the target or run the parity script with a wrong target; the gate must fail immediately, not retry.

   **Expected:** the parity failure has no retry attempts and a clear mismatch message. Restore the target afterwards.

7. Write `docs/failure-drills.md` with the real drill. Include the command, run ID, attempt count, final status, the recovery command, and the lesson.

### 🏁 Definition of done

- [ ] `dbt_build`, `export_marts`, and `bq_load` have the retry policy.
- [ ] `parity_gate` has no retry.
- [ ] `P04_FAIL_STAGE` is documented and raises before the external side effect.
- [ ] The drill shows three attempts and a final `FAILURE`.
- [ ] No downstream asset materializes after the injected failure.
- [ ] A clean rerun succeeds and the parity gate stays green.
- [ ] `docs/failure-drills.md` records the real evidence.
- [ ] No real notification credential is used.

### 🛑 Stop conditions

Stop if any of these is true:

- The retry policy is applied to `parity_gate`.
- A failure is swallowed and the run reports success.
- The injected failure writes a partial manifest, table, or notification.
- The drill cannot show the attempt count or the final status.
- You are adding the schedule or the notifier. That is Task 8.
- You are tempted to fake the drill output or reuse a different run's ID.

### 📬 Handoff

Post the retry policy, the failure hook, the drill command, the run ID, the three attempts, the final `FAILURE`, the recovery run, and `docs/failure-drills.md`. State which assets retry and why parity does not.

**Next:** [Task 8](#task-8), locked until this gate passes.

---

<a id="task-8"></a>
## 🪜 Task 8 — Schedule, local notification, and runbook

**Status:** completed 2026-12-11 (commit `d1a4c0f`).

**Outcome:** A local daily schedule, a local dry-run notifier that records the run outcome, and a runbook covering normal run, failure, retry, recovery, BigQuery expiry, and schedule pause/resume. No production deployment and no real credentials.
**Timebox:** 90–150 minutes.
**Prerequisite:** Task 7 is accepted: retries work, the drill is real, and the four-asset chain recovers to green.
**Review gate:** The schedule appears in the local UI with the intended cron and timezone, a manual run completes, the notifier writes a real record, and `docs/runbook.md` covers the required scenarios.

### 🧠 Why this gate exists

A pipeline that only runs by hand is a demo, not an operation. Without a schedule, a notification, and a runbook, nobody knows when the chain should run, what success looked like, or what to do when a station fails. This gate turns the proven chain into something a person can operate without reading the code.

### 🔗 Where it sits in the pipeline

This gate adds the final station, `notify`, after `parity_gate`, plus the schedule that triggers the full five-asset job. It reads the run context and parity metadata and writes a local record. The schedule stays stopped by default and writes only a local dry run. If `notify` ran before parity or after a failure, the team would receive a success message the run did not earn.

### 📈 What changes when it passes

The local UI lists a stopped daily schedule at 06:00 Asia/Karachi, a manual full run materializes all five assets, and `data/notifications/` holds a real record with the run ID, status, counts, KPI summary, and parity result. `docs/runbook.md` covers the normal and failure paths. Task 9 inherits an operable, observable pipeline, and the portfolio story gains the "someone else could run this" claim.

### 📍 Where you are

**Completed (commit `d1a4c0f`).** The asset chain and the retry drill were proven; when this gate opened there was no schedule, notifier, or runbook. This gate made the pipeline operable and observable; it deployed no production scheduler and sent no real alert.

### ✅ What must already exist

| Path / state | Contained when this gate opened |
|---|---|
| `orchestration/schedules.py` | Placeholder only |
| `orchestration/resources.py` | P02, BigQuery, and notifier config; the notifier asset was still a skeleton |
| `orchestration/assets.py` | A `notify` skeleton |
| `docs/failure-drills.md` | A real retry drill |
| A green full-chain run | Four assets; the fifth was still a skeleton |

Check them:

```bash
cd ~/projects/beanstream-orchestrated-elt
test -f docs/failure-drills.md && echo "failure drill: present"
dagster definitions validate -w workspace.yaml
test -d data/notifications && echo "notification dir: present"
```

**Expected:** `failure drill: present`; the code location validates; `notification dir: present`. If the drill is missing, return to Task 7.

### 🚦 Before you start

- Confirm the schedule timezone and cron with the run contract. Use `Asia/Karachi` and `06:00` unless the contract says otherwise.
- Decide that the schedule is **stopped by default** in local development. A public repo must not imply production uptime.
- Confirm there are no real notification credentials. The notifier writes a local record only.
- Draft the runbook scenarios before writing code, so the notifier records the fields the runbook needs.

### 🗂️ What to create

| Path | Purpose |
|---|---|
| `orchestration/schedules.py` | Owner-written `ScheduleDefinition` with cron, timezone, and job |
| `orchestration/resources.py` | Confirm or extend the notifier resource/config (`local` mode, output dir) |
| `orchestration/assets.py` | Replace the `notify` skeleton with the real local write |
| `orchestration/definitions.py` | Register the schedule and the notifier resource |
| `docs/runbook.md` | Operator runbook: normal run, failure, retry, recovery, expiry, pause/resume |
| `data/notifications/` | Generated local records (gitignored) |
| `docs/run-contract.md` | Only if the schedule/notification contract needs a correction |

### 📥 Input contract

| Input | Contract |
|---|---|
| Schedule | Daily at `06:00`, timezone `Asia/Karachi`, local only, stopped by default |
| Job | The full five-asset job |
| Notification mode | `local` dry run; no email, Slack, or webhook |
| Notification fields | Run ID, asset keys, start/end time, overall status, five counts, six KPI summary, parity result |
| Output path | `data/notifications/` |
| Failure behavior | A write failure fails `notify`; it does not change the parity result |

### 📤 Output contract

- The schedule is visible in the local UI with the intended cron and timezone, and it is stopped.
- A manual run of the full job completes and materializes all five assets.
- `notify` writes one local record with the run ID, status, counts, KPI summary, and parity result.
- The record says `dry-run` and contains no credential or project ID.
- `docs/runbook.md` covers normal run, failure, retry, recovery, BigQuery expiry, schedule pause/resume, and handover.
- No production deployment or real alert is claimed.

### 🪜 Steps

1. Write the notifier resource and the `notify` asset. It must read the run context and the parity metadata, write a local record, and fail with a clear message if the write fails. The notifier reads the parity result rather than recomputing it, so the chain has exactly one go/no-go decision.

2. Write the schedule in `orchestration/schedules.py` and register it in `orchestration/definitions.py`. Keep it stopped by default: a local repository must never imply production uptime, so you start it deliberately for a demo. Validate the code location:

   ```bash
   dagster definitions validate -w workspace.yaml
   ```

   **Expected:** the code location loads and the schedule is registered.

3. Open the UI and confirm the schedule:

   ```bash
   dagster dev -w workspace.yaml
   ```

   **Expected:** the schedule is listed with the intended cron and timezone and is stopped. Do not start it for a production claim.

4. Run the full job manually:

   ```bash
   .venv/bin/dagster asset materialize -m orchestration.definitions --select "dbt_build++++"
   ```

   **Expected:** all five assets materialize; `notify` writes one record; the UI shows the run as successful.

5. Inspect the notification record. Reading the file is the proof: a dry run that writes nothing is not a notification.

   ```bash
   ls -1 data/notifications | tail -n 3
   grep -RIn "dry-run" data/notifications | tail -n 3
   ```

   **Expected:** a real record exists and contains `dry-run`, the run ID, the status, the counts, and the parity result. If it contains a project ID or credential, stop and redact.

6. Write `docs/runbook.md` with these sections: normal run, failure, retry, recovery, BigQuery expiry, schedule pause/resume, evidence locations, escalation roles, and handover. Use roles, not personal contact details.

7. Re-run the failure drill from Task 7 and confirm the notifier does not run after a parity failure.

   **Expected:** the failed run stops at the injected or parity failure; no success notification is written.

### 🏁 Definition of done

- [ ] The schedule is defined with `06:00`, `Asia/Karachi`, and the full job.
- [ ] The schedule is stopped by default and is visible in the local UI.
- [ ] The notifier writes a local dry-run record with the required fields.
- [ ] A manual full run materializes all five assets.
- [ ] A parity failure does not produce a success notification.
- [ ] `docs/runbook.md` covers normal run, failure, retry, recovery, expiry, pause/resume, and handover.
- [ ] No real email, Slack, webhook, token, or project ID is used.
- [ ] No production deployment or SLA is claimed.

### 🛑 Stop conditions

Stop if any of these is true:

- The notifier needs a real credential to pass.
- The schedule runs before the parity gate or sends a success notification after a failure.
- The runbook describes a production deployment or an on-call rotation that does not exist.
- The notification record contains a project ID, token, or personal contact.
- You are about to publish or capture screenshots. That is Task 9.

### 📬 Handoff

Post the schedule definition, the notifier resource and asset, the manual run metadata, the notification record, and `docs/runbook.md`. State the cron, timezone, dry-run behavior, and how the runbook handles a parity failure and a BigQuery expiry.

**Next:** [Task 9](#task-9), locked until this gate passes.

---

<a id="task-9"></a>
## 🪜 Task 9 — Docs, screenshots, case study, and publication

**Status:** completed 2026-12-11 (commit `fc21eed`; case study and screenshots in `5b6e1ff`).

**Outcome:** Publish a verified, reproducible public project: real results in README and STATUS, a case study, five real screenshots with provenance, passing docs/diagram/secret checks.
**Timebox:** 2–4 hours.
**Prerequisite:** Tasks 2–8 are accepted: the full chain is green, the retry drill is real, the schedule is defined, the local notifier works, and the runbook exists.
**Review gate:** the documentation and diagram checks pass (Mermaid renders, links resolve, secret scan clean); the public repo is public; the five screenshots are real.

### 🧠 Why this gate exists

The build can be green and the story can still be false. If you publish before the evidence is frozen, you risk quoting a target as a result, shipping a screenshot from an old run, or claiming a public URL that does not resolve. This gate makes the repository match what actually happened, with links a stranger can check.

### 🔗 Where it sits in the pipeline

This is the publication gate. It reads the finished chain, the parity report, the load log, the failure drill, the runbook, and the five real captures, and produces the public repo and the case study. Nothing downstream depends on it in code, but every portfolio claim depends on it being honest. If the story is wrong here, the earlier engineering is still real, but the evidence is not defensible.

### 📈 What changes when it passes

A public URL resolves, the Mermaid diagrams render, the secret and redaction scans are clean, and five real screenshots show lineage, a successful run, the parity gate, and the retry failure. This is where the pipeline becomes a portfolio artifact you can defend line by line.

### 📍 Where you are

**Completed (commit `fc21eed`; case study and screenshots in `5b6e1ff`).** All build gates were green locally. When this gate opened the documentation was still an unpublished scaffold: the README said "scaffolded", and there was no case study, no screenshots, and no public URL. This gate published the verified work and added the case study and screenshots. It did not rebuild models, relax parity, rerun the failure drill for a nicer result, or invent a story.

### ✅ What must already exist

| Path | Must contain |
|---|---|
| `README.md`, `STATUS.md` | Current scaffold truth |
| `docs/run-contract.md` | The agreed contract |
| `docs/failure-drills.md` | The real retry drill |
| `docs/runbook.md` | The real operator runbook |
| `docs/parity-report.md` | The real parity result |
| `docs/load-log.md` | The real load record |
| `orchestration/` | Five working assets, job, schedule, resources, definitions |
| A green full run | Five materializations and a local notification |
| `screenshots/README.md` | The capture plan |

Check the evidence before writing the story:

```bash
cd ~/projects/beanstream-orchestrated-elt
dagster definitions validate -w workspace.yaml
test -f docs/failure-drills.md && echo "drill: present"
test -f docs/runbook.md && echo "runbook: present"
test -f docs/parity-report.md && echo "parity: present"
test -f docs/load-log.md && echo "load log: present"
```

**Expected:** the code location validates; all four evidence files are present. If any is missing, return to the matching gate. Do not write a result section around missing evidence.

### 🚦 Before you start

- Freeze the numbers. Copy them from the parity report, the load log, and the run metadata. Do not round up or quote a target as a measured P04 result.
- Read every file that will be public. You are responsible for the repository and the screenshots.
- Confirm the P02 and P03 predecessor URLs are reachable.
- Confirm the publication tools work:

  ```bash
  git --version
  gh auth status
  mermaid-lint --version
  ```

  **Expected:** `git` and `mermaid-lint` print versions; `gh` reports a logged-in account. If `gh` is unavailable, create the public repo in the GitHub web UI and add the remote; do not skip the commit or push.

- Confirm `.gitignore` excludes `.venv`, credentials, generated exports, parity CSVs, run logs, and notification records.
- Replace any absolute home path in the docs with `~/projects/...` before the redaction scan. The only accepted path form in committed docs is `~/projects/...`.
- Confirm all data emails are synthetic `@beanstream.example` addresses.
- Record the UTC publication time and the environment used for the screenshots.

### 🗂️ What to create

| Path | Purpose |
|---|---|
| `README.md` | Updated result, validation, findings, status, links, and diagrams |
| `STATUS.md` | Current state, implemented, pending, evidence, next action |
| `CASE-STUDY.md` | Manual chain → orchestration → failure drill → parity gate → runbook → next |
| `screenshots/01-dagster-lineage.png` | Real five-asset lineage graph |
| `screenshots/02-successful-run.png` | Real successful run with five materializations |
| `screenshots/03-parity-gate.png` | Real parity output |
| `screenshots/04-retry-failure.png` | Real injected failure, retries, and recovery |
| `screenshots/README.md` | Provenance, capture method, redactions |
| `docs/README.md`, `docs/guide.md` | Links to the case study and current commands |
| `data/README.md`, `docs/data-dictionary.md` | Replace target-only wording with verified evidence links |
| Public repo | `beanstream-orchestrated-elt`, independent and public |

### 📥 Input contract

The only acceptable inputs are the verified evidence:

- The full run metadata and logs for the five assets.
- `docs/parity-report.md` and `data/parity/cloud_kpis.csv` for parity.
- `docs/load-log.md` for the cloud load.
- `docs/failure-drills.md` for the retry drill.
- `docs/runbook.md` for operation and recovery.
- The real screenshots captured in this card.

P02/P03 facts for the story: tested PostgreSQL 16 marts; 40 / 12 / 4 / 362 / 270 rows; 270 order lines, 120 orders; 21 cancelled orders; one customer with no orders; BigQuery Sandbox dataset `beanstream_marts` in `US`. Do not invent an outage, billing event, CI run, or failure that did not happen. If the only failure was the deliberately injected one, say that.

### 📤 Output contract

**`README.md`**

- One-sentence project summary at the top, then the promise, badges, and provenance.
- Architecture and ERD with captions and a cardinality legend.
- Quickstart with the health check and the real run command.
- Result/contract table with measured values only where the evidence supports them.
- Validation: five materializations, 6/6 KPIs, 5/5 counts, 0 orphans, 0 duplicate keys, the retry drill, and the local notification.
- Key findings: what the orchestration proved, what the retry drill showed, what the parity gate protects, and what remains unproven at scale.
- H2 sections for status, data, what is inside, decisions, limits, what I would do next, pending evidence, documentation map, and licence. Link `STATUS.md`.
- Links to `CASE-STUDY.md`, `docs/`, and `screenshots/README.md`.
- No project ID, credential, personal email, absolute local path, or fake screenshot.

**`CASE-STUDY.md`**

Follow the arc: **manual chain → operational pain → asset contract → schedule → injected failure → retry and stop/go → parity gate → notified → next.** Use the emoji-H2 style, caption every visual, and do not use ASCII-art diagrams. Include the real failure drill and the real runbook lesson.

**Screenshots**

Exactly five real PNGs — four contract shots plus the supplementary retry-detail shot:

| File | Must show | Must not show |
|---|---|---|
| `01-dagster-lineage.png` | Five assets in dependency order | Project ID, token, personal email, `/home/...` path |
| `02-successful-run.png` | A successful run with five materializations | Credentials, account details, project ID |
| `03-parity-gate.png` | 6/6 KPIs, 5/5 counts, 0 orphans, 0 duplicate keys | Edited baseline, invented values |
| `04-retry-failure.png` | The injected failure, retries, final `FAILURE`, and the clean recovery | Faked retries, fabricated logs |
| `04b-retry-failure-detail.png` | RUN B's attempt detail: attempts #2–#3, `Exceeded max_retries of 2`, `RUN_FAILURE` | Faked retries, fabricated timestamps, unredacted paths |

Use the real UI/terminal; do not draw a mockup. Crop and redact before saving. If a screenshot cannot be captured, leave the slot pending and stop; do not publish a fake or placeholder.

**`STATUS.md`**

- H2 sections: at a glance, implemented, pending, blockers, next action, evidence, status log.
- Owner: Muhammad Awais Rasheed.
- Implemented vs pending must be honest; do not claim CI that does not exist.
- Evidence links: lineage, run, parity, retry drill, runbook, public URL.
- Status log entry for publication.

**Public repo**

- Public repo `beanstream-orchestrated-elt`, independent, MIT 2026, no secrets, no `.env`, no build caches, no duplicate P02/P03 copy.
- P02 and P03 links from the README and/or case study.

### 🪜 Steps

1. Freeze the evidence and read the actual values. Freezing first prevents the classic drift: a README that quotes yesterday's run while the evidence file says something else.

   ```bash
   cd ~/projects/beanstream-orchestrated-elt
   sed -n '1,120p' docs/parity-report.md
   sed -n '1,120p' docs/failure-drills.md
   sed -n '1,120p' docs/runbook.md
   ```

   **Expected:** the parity values, the drill attempt count, and the runbook scenarios are the values you will quote. If a file changed since Task 8, stop and reconcile.

2. Update `README.md`, `STATUS.md`, `docs/README.md`, `docs/guide.md`, `data/README.md`, and `docs/data-dictionary.md` to the current truth. Replace scaffold/pending wording only where the evidence exists.

   **Expected:** a reader with no context can say what the project is, run it, spot a bad result, and find the next document. No section claims a screenshot or URL that does not exist.

3. Write `CASE-STUDY.md` with the required arc and real details. Use the actual failure drill; do not invent an outage.

4. Capture the five screenshots with the real UI/terminal. Crop and redact project IDs, tokens, emails, and local paths. Write `screenshots/README.md` with provenance and redactions. A screenshot is evidence, not decoration: if it is not from a real run, the claim it supports is not real either.

   **Expected:** five readable PNGs, each backed by a real run, with no leaked project ID or contact. If any capture is missing, stop and leave it pending.

5. Run the documentation and diagram gates:

   ```bash
   mermaid-lint README.md --render
   mermaid-lint docs/guide.md --render
   mermaid-lint docs/data-dictionary.md --render
   ```

   **Expected:** every Mermaid diagram renders with no parse or render error, and every internal link and anchor resolves. Fix every error; do not waive a missing section, broken link, missing caption, or fake screenshot warning.

6. Stage the repo, then run the secret and redaction checks before committing. The scans run before the commit because a secret pushed once is already public; redacting after publication is too late.

   ```bash
   git status --short
   git ls-files -z -- '*.md' '*.py' '*.sh' '*.json' '*.yml' '*.yaml' \
     | xargs -0 nbtool secret-scan
   ```

   **Expected:** the staged list is the project you intend to publish; `nbtool secret-scan` reports clean. If a hit appears, investigate it. Synthetic `@beanstream.example` data is not a credential.

   Check for project IDs, personal paths, and credential-like files:

   ```bash
   BQ_PROJECT="$(gcloud config get-value project 2>/dev/null)"
   if [ -n "$BQ_PROJECT" ] && git grep -n -F "$BQ_PROJECT" -- . ':!*.png'; then
     echo "STOP: project ID is in a tracked file"; exit 1
   else
     echo "project id: 0 matches"
   fi
   if git grep -n -o -E "/home/${USER}/|/mnt/[a-z]/|\+[0-9]{10,}|[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}" -- . ':!*.png' \
     | grep -v '@beanstream\.example'; then
     echo "STOP: personal path, phone, or email is in a tracked file"; exit 1
   else
     echo "personal paths/contact: 0 matches"
   fi
   if git ls-files | grep -E '(^|/)\.env$|credential|\.pem$|\.key$|service-account'; then
     echo "STOP: credential-like file is tracked"; exit 1
   else
     echo "credentials: none tracked"
   fi
   ```

   **Expected:** `project id: 0 matches`, `personal paths/contact: 0 matches`, `credentials: none tracked`. If any check finds a match, stop, remove or redact it, and rerun. Open each PNG and confirm the redactions by eye.

7. Commit and publish to the independent public repo:

   ```bash
   git add .
   git commit -m "Publish BeanStream Orchestrated ELT"
   gh repo create malikb0/beanstream-orchestrated-elt --public --source=. --remote=origin --push
   gh repo view malikb0/beanstream-orchestrated-elt --json url,visibility
   ```

   **Expected:** the commit succeeds; `gh repo view` returns `"visibility":"PUBLIC"` and the URL `https://github.com/malikb0/beanstream-orchestrated-elt`. If the repo already exists, add the remote and push instead of creating a duplicate. Do not force-push. Open the public URL in a private window and check that the README, images, and predecessor links render.

### 🏁 Definition of done

- [ ] README, STATUS, guide, data README, and data dictionary match the real assets and results.
- [ ] The result table uses measured values only where the evidence exists.
- [ ] The parity report, runbook, failure drill, and load log are linked.
- [ ] `CASE-STUDY.md` exists with the real arc.
- [ ] Five real screenshots exist with provenance and redactions.
- [ ] All Mermaid diagrams render and every internal link resolves.
- [ ] The secret scan and redaction checks are clean.
- [ ] The public repo is `PUBLIC` and the URL resolves.
- [ ] P02 and P03 are linked; no predecessor repo was edited.
- [ ] No production deployment, real alert, or CI run is claimed without evidence.

### 🛑 Stop conditions

Stop if any of these is true:

- The full chain is not green before publication.
- The parity report, runbook, failure drill, or load log is missing.
- A screenshot is a mockup, stale, or contains a secret/project ID/personal path.
- The docs gate fails after two fixes.
- A public URL cannot be verified.
- You are about to claim CI, a production schedule, or real alerting that does not exist.
- You are about to rewrite a predecessor repository instead of linking it.

### 📬 Handoff

Post the public URL, the docs gate output, the Mermaid results, the secret-scan output, the four screenshot files with captions, and the case study link. State exactly which claims are supported by which evidence.

**Next:** no later card.
