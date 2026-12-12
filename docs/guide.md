# BeanStream Orchestrated ELT — Operator Guide

BeanStream Orchestrated ELT (P04) is a learning project that schedules and observes the tested BeanStream chain `dbt build → export marts → BigQuery load → parity gate → notify` in a local Dagster instance.

> **Status:** build complete and published (Tasks 1–9). All five stations are wired and the full chain is verified end-to-end with parity PASS (6/6 KPIs, 5/5 counts, 0 orphans, 0 duplicate PKs), and the public repo is live at [github.com/malikb0/beanstream-orchestrated-elt](https://github.com/malikb0/beanstream-orchestrated-elt). Counts and KPIs on this page are inherited P02/P03 facts that P04 reproduced through its own gate — see the [parity report](parity-report.md). The completed build record is in [TASKS](../TASKS.md).

Jump to: [A day in the life](#day-in-the-life) · [First run](#first-run) · [Why each stage exists](#why-each-stage) · [How to tell it is working](#how-to-tell) · [Everyday commands](#everyday-commands) · [Reset and rebuild](#reset-and-rebuild) · [Change recipes](#change-recipes) · [Troubleshooting](#troubleshooting) · [FAQ](#faq) · [Handover](#handover)

<a id="day-in-the-life"></a>
## 🎬 A day in the life of a run

Think of the three projects as one coffee operation. **P02 is the kitchen**: it turns raw orders into five tested marts and refuses to serve anything that fails one of its 95 checks. **P03 is the delivery route**: it proves the same numbers can be copied to BigQuery and still match. **P04 is the operations layer**: it puts the kitchen and the delivery route on a schedule, watches every station, and writes down what happened. The pipeline is built and verified; this is the shift you can reproduce with the commands below.

Dagster is the control room and the flight recorder. It holds the asset graph, starts the run, retries only what is safe to retry, stops the line at the first failed station, and keeps the logs, metadata, and run history.

One run is one shift. It can start from the 06:00 Asia/Karachi schedule (local, stopped by default) or from a manual trigger; both use the same five-station job:

1. **06:00 — the line starts.** The schedule, or you, asks Dagster to run the full job. The run appears in the UI and moves from queued to started. The operator's first question is not "did it finish?" but "which station is it on?"

2. **Station 1 — `dbt_build` (kitchen check).** Dagster calls the P02 dbt executable as a subprocess inside the P02 checkout. The live log streams the dbt output. On success the materialization metadata records `exit_code=0`, **95/95 checks**, and `ERROR=0`. This proves the source warehouse is healthy; it does not move ownership of the marts. **Decision point:** a non-zero exit caused by a cold container or a missing network is transient and may retry (max 2, 30 seconds). A broken model, test, or profile is a real defect: stop and fix P02, because a retry would only dress the failure up as success.

3. **Station 2 — `export_marts` (packing).** Dagster exports the five marts to CSV plus `manifest.json`. The operator sees `export OK: 5 tables, 688 rows`, and the metadata records per-table rows, bytes, and SHA-256 checksums. This proves the handoff is complete and reproducible byte for byte. **Decision point:** a transient read error may retry; a wrong count, header, checksum, or format is a data defect and stops the line.

4. **Station 3 — `bq_load` (delivery).** Dagster creates or reuses `beanstream_marts` in `US` and loads the five CSVs with explicit schemas and `--replace`. The operator sees five load jobs and the counts **40 / 12 / 4 / 362 / 270**. This proves the cloud copy exists and is typed correctly. **Decision point:** auth, quota, or network trouble may retry; a dataset in the wrong location or a schema/type error is a contract defect and stops the line.

5. **Station 4 — `parity_gate` (quality gate).** Dagster runs the six KPIs, five counts, four orphan checks, and five duplicate-key checks against the cloud tables. The operator sees 6/6 KPIs, 5/5 counts, 0 orphans, and 0 duplicate keys, and the asset exits 0. This proves the delivery did not change the story. **Decision point:** there is no retry here. A mismatch is a data or logic defect; retrying it would hide the bug rather than fix it. The run fails and the notifier never runs.

6. **Station 5 — `notify` (logbook).** Dagster writes one local dry-run record with the run ID, status, counts, KPI summary, and parity result. The operator sees a file in `data/notifications/` and a green run in the UI. This proves the run left evidence. It is a local write, so it gets at most one retry; there is no email, Slack, or webhook.

**What healthy looks like:** five green materializations in order, a run marked `SUCCESS`, metadata carrying 95/95, 688 rows, and the five counts, a parity report with 6/6 and 5/5, and one dry-run notification that matches the run ID.

**What failure looks like:** the failing station turns red, the run is marked `FAILURE`, the stations after it do not run, and the log names the asset, the command, the exit code, and the next safe action. A success notification is never written after a failed parity gate. Read the failed station first, not the last line of the log.

<a id="first-run"></a>
## 🚀 First run

Open the local working copy. P02 is the tested predecessor warehouse at `~/projects/beanstream-dbt`; it supplies the five marts this project orchestrates. P04 is published at [github.com/malikb0/beanstream-orchestrated-elt](https://github.com/malikb0/beanstream-orchestrated-elt); the local working copy is still the place to run it.

### Install dependencies (one time)

Create the local virtual environment and install the pinned requirements:

```bash
cd ~/projects/beanstream-orchestrated-elt
make setup
```

`make setup` creates `.venv/` (git-ignored), upgrades pip, and installs `requirements.txt`. It is safe to re-run. Manual equivalent: `python3 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt`.

### Check the environment

```bash
make check
```

`make check` runs `scripts/check_env.sh`, prints eight checks, and exits `1` if any check is `FAIL`. A `WARN` means a tool is needed later, not that Task 1 is blocked.

Expected output after `make setup`, when P02 is running and `bq` is not installed yet:

```text
[1/8] repo root                 PASS
[2/8] python3                   PASS
[3/8] Dagster                   PASS  project .venv
[4/8] dbt (P02 venv)            PASS  P02 venv
[5/8] docker CLI                PASS  on PATH
[6/8] P02 Postgres              PASS  beanstream-dbt-postgres-1 running
[7/8] marts row counts          PASS  40/12/4/362/270 (688 total)
[8/8] BigQuery CLI (bq)         WARN  install before Task 5
RESULT: READY FOR TASK 1 — write the run contract
```

After `make setup`, step 3 is `PASS` from the project `.venv`. If you skip `make setup`, step 3 is `WARN` and Task 2 cannot start. If P02's dbt venv is missing, step 4 is `WARN`. `bq` stays `WARN` until Task 5. The health check never prints an absolute home path. The final `RESULT` line tells you what remains.

```mermaid
flowchart TD
    START["make check"] --> ROOT{"repo root PASS?"}
    ROOT -->|"no"| FIXROOT["cd ~/projects/beanstream-orchestrated-elt"]
    ROOT -->|"yes"| P02{"P02 container running?"}
    P02 -->|"no"| START2["cd ~/projects/beanstream-dbt && make up"]
    P02 -->|"yes"| COUNTS{"marts 40/12/4/362/270?"}
    COUNTS -->|"no"| REBUILD["cd ~/projects/beanstream-dbt && make raw && make build"]
    COUNTS -->|"yes"| TASK1["Open START-HERE.md — verify the published build"]
```

*Caption: the health check is the first recovery router. Fix the source before writing orchestration code; a broken P02 makes every later asset fail for the wrong reason.*

New to a term? See the [glossary](glossary.md).

<a id="why-each-stage"></a>
## 🧠 Why each stage exists

The chain is linear on purpose. Each station owns one question, and a later station is allowed to assume the earlier answer is true. That is why a failed station stops the line instead of passing a half-true result forward.

| Stage | Plain-language job | What it proves | What breaks downstream if it is skipped or wrong |
|---|---|---|---|
| `dbt_build` | Runs P02's tested dbt build. | The source warehouse is healthy and all 95 checks pass. | Every later number sits on stale or untested marts; the export and load copy a lie. |
| `export_marts` | Copies the five marts to CSV and writes a checksum manifest. | The handoff is complete at 688 rows and reproducible byte for byte. | The load gets missing, truncated, or malformed files, and parity fails for the wrong reason. |
| `bq_load` | Creates the dataset and loads five typed tables with replace semantics. | The cloud copy exists, has the right types, and is rerun-safe. | Parity compares against an empty, duplicated, or wrongly typed copy and cannot mean anything. |
| `parity_gate` | Compares the cloud copy to the known local targets. | The delivery preserved every KPI, row count, key, and relationship. | A broken copy would be announced as success, and the notification would be confidently wrong. |
| `notify` | Writes one local dry-run record of the run. | The run left durable evidence with its ID, status, and parity result. | The run may pass, but nobody can prove when or whether it passed. |
| Schedule | Triggers the same job daily at 06:00 Asia/Karachi. | The chain can run without a person remembering to start it. | Runs stay manual and easy to skip, so there is no regular cadence to observe. |
| Notifier resource | The local, credential-free channel the `notify` asset writes through. | Success and failure are reported through the same honest local record. | A bad path can silently drop the record, leaving the run with no logbook. |

The schedule and the notifier are not extra data stations; they are the clock and the logbook around the same five stations.

<a id="how-to-tell"></a>
## 📈 How to tell it is working

You do not need to trust the UI colour alone. Read the evidence each station leaves. Every signal below exists for the recorded run; use the same checklist on any future run.

| Signal | Where to look | What it means | What it does not prove |
|---|---|---|---|
| Run success | The Dagster run page | All five materializations completed and none failed. | That the numbers are right; only the parity gate does that. |
| Materialization metadata | Each asset's materialization in the run | The run ID, timestamps, command, exit code, and station-specific counts were recorded. | That the run was scheduled or unique to this data; check the run ID. |
| Manifest counts | `data/export/manifest.json` | Five entries, 688 rows total, and checksums that match the CSVs. | That BigQuery received the files; that is `bq_load`. |
| Parity report | `docs/parity-report.md` and `data/parity/` | 6/6 KPIs, 5/5 counts, 0 orphans, and 0 duplicate keys against the cloud copy. | That the targets are independently correct; they are inherited from P02/P03. |
| Notification record | `data/notifications/` | A dry-run record whose run ID, status, and parity result match the run. | That a real person or channel was alerted; it is a local file. |

A healthy day leaves a matching chain: one run ID, five materializations, one manifest, one parity report, one notification. If any of those disagree, the run is not healthy even when the UI is green.

<a id="everyday-commands"></a>
## 🧰 Everyday commands

Run these from the repository root unless a command says otherwise. All commands below are implemented and exercised by the published build.

| Command | What it does | Why it matters |
|---|---|---|
| `make help` | List the Makefile targets. | Discover the supported commands without guessing. |
| `make setup` | Create `.venv/` and install `requirements.txt`; safe to re-run. | Prepares the Dagster environment before Task 2 without polluting the system Python. |
| `make check` | Run the eight-step environment check; exits `1` on `FAIL`. | Fails fast on a broken source before a pipeline run wastes time on the wrong cause. |
| `make tree` | Show the project tree to depth 2. | Confirms the scaffold layout before you edit a path. |
| `./scripts/p02_psql.sh -f - < sql/<file>.sql` | Run a SQL file inside the running P02 container. | Reads the source exactly as the assets will, with no P04 copy. |
| `dagster dev -w workspace.yaml` | Start the local Dagster UI after Task 2 wires the code location. | The control room and flight recorder for every run. |
| `dagster definitions validate -w workspace.yaml` | Validate that the code location loads. | Catches a broken graph before a real run touches cloud data. |
| `dbt --version` | Check the P02 dbt environment from `~/projects/beanstream-dbt`. | Confirms the P02 venv, not a global dbt with the wrong profiles. |
| `bq version` | Check the BigQuery CLI before Task 5. | Confirms the cloud client before the load station depends on it. |

Prove the local source without starting an interactive session:

```bash
./scripts/p02_psql.sh -c "select count(*) as fct_rows from marts.fct_sales;"
```

Expected: `fct_rows` is `270`.

Why this matters: that 270 is the fact grain the whole chain will reconcile against; if it is wrong here, every later station is wrong for the same reason.

Start the local Dagster UI after Task 2:

```bash
dagster dev -w workspace.yaml
```

Expected: the terminal prints a local URL such as `http://127.0.0.1:3000`, and the UI shows the five assets in dependency order. An empty UI means the code location is not wired; diagnose that before you debug P02.

Why this matters: an empty UI means the graph is not wired, not that the data is broken. Diagnose the code location before you debug P02.

Trigger one asset by name after Task 3:

```bash
.venv/bin/dagster asset materialize -m orchestration.definitions --select dbt_build
```

Expected: a run starts, the asset materializes, and the run metadata records the P02 build result. The exact command flags can change between Dagster versions; use the UI if the CLI rejects a flag.

Why run one asset first: it isolates a station, so a red result names the station before the full line is trusted.

<a id="reset-and-rebuild"></a>
## ♻️ Reset and rebuild

Nothing below runs automatically. Read the warning and the rebuild-cost table before deleting anything.

> **Warning:** dropping the BigQuery dataset deletes every cloud table. It is safe only because the marts are reproducible from P02. Never delete `~/projects/beanstream-dbt`; it is the source of truth for the rebuild.

Why reset only generated artifacts: the CSVs, parity files, run logs, and notification records are reproducible from P02 and the local code; the marts and the Dagster definitions are not. Deleting the wrong side of that line turns a reset into a rebuild.

### Reset the local generated artifacts

1. Confirm P02 is healthy: run `make check` and require the P02 container and marts checks to `PASS`.
2. Remove only generated P04 evidence:
   ```bash
   rm -rf data/export data/parity data/runs data/notifications
   mkdir -p data/export data/parity data/runs data/notifications
   touch data/export/.gitkeep data/parity/.gitkeep data/runs/.gitkeep data/notifications/.gitkeep
   ```
3. Re-run the export asset, then the load and parity assets in task order.
4. **Checkpoint:** the export manifest again validates at 688 rows, the BigQuery counts are 40 / 12 / 4 / 362 / 270, and the parity gate exits 0.

### Reset the local Dagster instance

Stop `dagster dev`, then remove the local instance directory you configured. If you use the default `DAGSTER_HOME` outside the repo, remove only that directory; do not delete the repository or the P02 checkout. Why this reset is separate: it clears run history and logs, not the code or the data, so use it only when the history itself is the problem.

```bash
# Example only: confirm DAGSTER_HOME before deleting anything.
echo "${DAGSTER_HOME:-<unset>}"
```

**Checkpoint:** a fresh `dagster dev -w workspace.yaml` starts with an empty run history, and the assets still load.

### Drop and recreate the cloud dataset

```bash
bq rm -r -f -d "$BQ_PROJECT:beanstream_marts"
```

Then re-run the load asset. **Checkpoint:** five tables, 688 rows, `NUMERIC` money columns, and a passing parity gate.

Why this is safe here: the cloud copy is downstream of P02, so it can always be rebuilt. That is also why P02 must never be deleted.

| What you delete or reset | What is lost | Rebuild with | What it costs to rebuild |
|---|---|---|---|
| `data/export/`, `data/parity/`, `data/runs/`, `data/notifications/` | Generated local evidence | Export, load, and parity assets | Local run only; cloud queries count toward the free tier |
| Local Dagster instance | Run history and logs | A fresh run | No cloud charge |
| `beanstream_marts` dataset | All five cloud tables | Load asset | Storage is free within the 10 GiB allowance; queries count toward the 1 TiB/month allowance |
| `~/projects/beanstream-dbt` (P02) | The only reproducible source of the marts | Restore or clone P02, then `make raw && make build` | Do not delete; this is the source, not a rebuildable cloud copy |

<a id="change-recipes"></a>
## 🔧 Change recipes

These recipes assume P02 is running and the matching assets exist. Stop when a recipe calls an asset that has not been built; finish the prerequisite task first. Every recipe ends at a checkpoint, not at "it looked fine."

### (a) Add a new asset to the graph

1. Add the asset in `orchestration/assets.py` with an explicit key, group, dependencies, and metadata.
2. Add it to the job selection in `orchestration/jobs.py`.
3. Run:
   ```bash
   dagster definitions validate -w workspace.yaml
   ```
4. **Checkpoint:** the code location loads, the new asset appears in the UI, and the upstream/downstream arrows are correct.
5. Update the asset table in `README.md`, the run contract, and the [data dictionary](data-dictionary.md) if the asset changes a data contract.

Why validate first: a broken graph should fail in seconds, before a real run spends time on a cloud load.

### (b) Change a retry policy

1. Decide whether the failure is transient, such as a missing network or a container start, or a data failure. Data failures do not get retries.
2. Update the `RetryPolicy` on the matching asset only.
3. Run a failure drill (Task 7) and record the attempt count and final status in `docs/failure-drills.md`.
4. **Checkpoint:** the run shows the intended number of attempts, and the parity gate still has no retry.

Why the distinction matters: a retry on a parity mismatch can turn a real data defect into a false green, which is worse than a red run.

### (c) Change the schedule

1. Edit the `ScheduleDefinition` in `orchestration/schedules.py`. Keep the timezone explicit.
2. Validate the code location:
   ```bash
   dagster definitions validate -w workspace.yaml
   ```
3. **Checkpoint:** the schedule appears in the UI with the intended cron and timezone, and it is stopped in local development.
4. Update `docs/runbook.md` and the README status. Do not claim production scheduling.

Why the schedule stays stopped: a public repo must not imply production uptime, and an unattended local schedule can fire while you are editing.

### (d) Change the BigQuery dataset or location

1. Update the resource/config value, not a hardcoded string in an asset.
2. Confirm the dataset and location in the task card's contract; do not silently reuse a dataset in another location.
3. Re-run the load and parity assets.
4. **Checkpoint:** five tables, correct location, 688 rows, and 6/6 KPIs.

Why update config, not a literal: a hardcoded dataset is how a run silently lands in the wrong location and makes parity meaningless.

### (e) Add a real notification channel

1. Finish the local dry-run notifier first (Task 8).
2. Add the credential through a secret store or environment variable; never commit it.
3. Keep the dry-run mode as the default for public reproduction.
4. **Checkpoint:** the notifier writes the same run ID and status to the local log and the real channel, and no credential appears in the repo.

Why the dry run stays the default: no real credential belongs in a public repository, and the local record is the honest evidence a reader can reproduce.

<a id="troubleshooting"></a>
## 🧯 Troubleshooting

| Symptom | Likely cause | Fix | Why it matters |
|---|---|---|---|
| `[6/8] P02 Postgres FAIL` | Container not running | `cd ~/projects/beanstream-dbt && make up`, then `make check` | Every later station has no source, so the run would fail for the wrong reason. |
| `[7/8] marts row counts FAIL` | Marts missing or stale | `cd ~/projects/beanstream-dbt && make raw && make build` | The export would copy stale or missing marts, and parity would be meaningless. |
| `[3/8] Dagster WARN` | Project venv missing or Dagster not installed | Run `make setup` from the project root before Task 2 | No asset can load until the package is installed, so Task 2 cannot start. |
| `[4/8] dbt WARN` | P02 venv missing | `cd ~/projects/beanstream-dbt && make setup` | The build station cannot run; install in P02, not in P04. |
| `[8/8] bq WARN` | BigQuery CLI missing | Install the Google Cloud CLI before Task 5 | The load and parity stations cannot run, so fix it before Task 5. |
| `dagster definitions validate` fails | Import error or empty `workspace.yaml` | Check the module path and the code location; the scaffold intentionally has `load_from: []` | An unwired or broken code location makes every run untrustworthy. |
| `dagster dev` opens with no assets | Code location not wired yet | That is the scaffold state; wire it in Task 2 | The graph, not the data, is missing; do not debug P02. |
| `dbt build` not found | Wrong venv or wrong directory | Run it through the P02 venv from `~/projects/beanstream-dbt` | A global dbt may use the wrong profiles and write to the wrong place. |
| `bq: command not found` | CLI not installed | Repeat the install from the P03 access guide, then open a new shell | Without it there is no cloud copy, so there is no parity to trust. |
| `AccessDenied` or project error | Wrong project or missing API | `gcloud config get-value project`, enable BigQuery, and re-check | Retrying auth does not fix a project or API mismatch. |
| Parity mismatch | Load, scope, or rounding error | Debug the asset; never edit the baseline to match the cloud result | It is a data defect; editing the baseline hides the bug and fakes a pass. |
| Retry loop never stops | Retry policy too broad | Retry only transient command failures; add a max attempt count | An unbounded retry can mask an outage and never give a verdict. |
| Notification has no value | `BQ_PROJECT` missing | The load asset should fail before the notifier; fix auth, do not fake a run | A fake run hides the real failure; fix auth and let the gate stop. |

<a id="faq"></a>
## ❓ FAQ

**Is this project a production orchestrator?**
No. It is a local Dagster instance that proves the asset graph, retry policy, schedule, and runbook. It has no production deployment, high availability, or SLA.

**Why Dagster?**
It is Python-native, models the pipeline as assets with lineage, and gives a local UI for run history and materializations. This project does not compare orchestrators.

**Why not rewrite the dbt models or the loader?**
P02 and P03 already own the tested contracts. P04 owns orchestration, failure handling, and observability. Rewriting the transforms would add scope without adding the new capability.

**What is the difference between a retry and a parity failure?**
A retry handles a transient command failure, such as a container not ready. A parity failure is a data or logic problem; it must fail the run and never be retried into a false success.

**Does the schedule run automatically?**
Only in a local Dagster instance. Leave it stopped by default and trigger a manual run for evidence. The runbook explains how to start and stop it.

**Why is the notification a dry run?**
No real email, Slack, or webhook credentials belong in a public portfolio repo. The notifier writes a local record with the run ID, status, and parity summary; a real channel is a future extension.

**Can I use my own BigQuery project?**
Yes, through `BQ_PROJECT`. Never commit the project ID. The dataset must match the card's location, `US`.

**What does success look like?**
`make check` shows the P02 marts at 688 rows; the five-asset chain runs and the parity gate passes (see [STATUS](../STATUS.md)).

<a id="handover"></a>
## 📬 Handover

A new operator should be able to:

1. Read [STATUS](../STATUS.md) to find the active gate.
2. Run `make check` and see whether P02 is healthy.
3. Open [START-HERE](../START-HERE.md) for the active task, or [TASKS](../TASKS.md) for a later gate.
4. Use this guide to run, reset, change, and recover the project.
5. Find the authoritative data contract in the [data dictionary](data-dictionary.md).
6. Read the [case study](../CASE-STUDY.md) for the full story — why each station exists, what the failure drills proved, and what comes next.

Handover is not complete until the docs gate passes, the runbook exists, the screenshots are real, and the public URL resolves. See Task 9.
