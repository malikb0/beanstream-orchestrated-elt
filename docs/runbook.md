# Runbook — BeanStream Orchestrated ELT

> **Status: completed in Task 8.** This runbook covers the normal run,
> failure, retry, recovery, the daily schedule (stopped by default),
> BigQuery sandbox expiry, evidence locations, escalation roles, and
> handover. Everything here is local development only: there is no
> production deployment, no real notification channel, and no SLA.

## 📋 Prerequisites

- P02 container `beanstream-dbt-postgres-1` running (start it from the P02
  checkout); `make check` must pass (marts 40/12/4/362/270 = 688 rows).
- BigQuery sandbox reachable. Export the project at runtime — it is never
  stored in a tracked file:

  ```bash
  export BQ_PROJECT="$(gcloud config get-value project)"
  ```

- Run commands use the repo venv and the module form
  (`.venv/bin/dagster ... -m orchestration.definitions`).

## ▶️ Normal run

```bash
export BQ_PROJECT="$(gcloud config get-value project)"
.venv/bin/dagster asset materialize -m orchestration.definitions \
  --select "dbt_build++++"
```

Expected: all five assets materialize in order
(`dbt_build` → `export_marts` → `bq_load` → `parity_gate` → `notify`);
the parity gate is green (6/6 KPIs, 5/5 counts, 0 orphans, 0 duplicate
PKs); the run ends `RUN_SUCCESS`; and `notify` writes ONE local
dry-run record to `data/notifications/run_<run_id>.json` (see
[Notification behaviour](#notification-behaviour)).

`dbt_build++++` selects the full five-asset chain (each `+` adds one
downstream level). If you select fewer levels, `notify` is not reached
and no record is written — that is correct behaviour, not a bug.

## 🗓️ Schedule (daily 06:00 Asia/Karachi, stopped by default)

The schedule `beanstream_daily` runs the full five-asset job
(`beanstream_elt_job`) every day at 06:00 `Asia/Karachi`, per
`docs/run-contract.md` (Schedule Intent). It is **local development
only and stopped by default**: the code declares
`default_status=DefaultScheduleStatus.STOPPED`, and nothing starts it
automatically. A stopped schedule never ticks; a public repository must
never imply production uptime.

Check the schedule (local deployment must be running):

```bash
DAGSTER_HOME=dagster_home .venv/bin/dagster dev -w workspace.yaml   # terminal 1
.venv/bin/dagster schedule list                                      # terminal 2
```

Expected: `beanstream_daily` listed as stopped, cron `0 6 * * *`,
timezone `Asia/Karachi`, targeting `beanstream_elt_job`. The same
information appears in the UI on the Schedules page.

### Schedule pause/resume

- **Pause (stop):** Schedules page in the UI → toggle the schedule off.
  With the local deployment running: `.venv/bin/dagster schedule stop
  beanstream_daily`.
- **Resume (start):** only deliberately, and only for a demo or a
  deliberate local run — Schedules page → toggle on, or
  `.venv/bin/dagster schedule start beanstream_daily`. Starting it is an
  operator action; it is never part of a deploy script, and it is never
  claimed as production scheduling.
- After resuming for a demo, stop it again when done. The default state
  you should always leave the repository in is **stopped**.

## 🛑 Failure drill (deliberate failure injection)

Purpose: prove the retry policy and the failure path once, on purpose,
instead of discovering them during an incident. The `P04_FAIL_STAGE` hook
raises BEFORE any external command or write, so a drill can never leave a
partial table, half-written manifest, or stray notification behind.

```bash
P04_FAIL_STAGE=bq_load .venv/bin/dagster asset materialize \
  -m orchestration.definitions --select "dbt_build++++"
```

`P04_FAIL_STAGE` accepts `dbt_build`, `export_marts`, `bq_load`, or
`notify`. When the selected chain includes the failing stage, every
attempt raises before the external call:

- `dbt_build`, `export_marts`, `bq_load`: up to 2 retries (3 attempts)
  with a 30-second delay, then `RUN_FAILURE`. Downstream assets —
  including `parity_gate` and `notify` — never run, so **no
  notification record is written for the failed run**.
- `notify`: at most 1 retry (the run contract's rule for local
  filesystem write failures), then `RUN_FAILURE`. Because the injection
  raises before the write, no stray record exists either.
- `parity_gate` has no injection value and no retry policy: a mismatch
  is deterministic.

What each outcome means:

| Outcome | Meaning |
|---|---|
| `STEP_UP_FOR_RETRY ... requested a retry in 30 seconds` | the injected error hit the retry policy; the step re-executes after the delay |
| `STEP_RESTARTED (attempt # N)` | attempt N of at most 3 (2 retries maximum) |
| `RUN_FAILURE` + CLI exit code 1 | retries exhausted; the chain stopped at the injected stage — no downstream asset ran and no side effect was written |
| Row counts unchanged after the drill | confirms the injection happened before the external call |
| No new file in `data/notifications/` | confirms a failed run produces no notification |

Recorded evidence for the 2026-12-11 drills (run IDs, attempt counts,
timestamps, recovery, parity-no-retry proof): `docs/failure-drills.md`.

## ♻️ Recovery

```bash
unset P04_FAIL_STAGE
.venv/bin/dagster asset materialize -m orchestration.definitions \
  --select "dbt_build++++"
```

The load is idempotent (`bq load --replace`), so a recovery run safely
rebuilds everything. Expected: `RUN_SUCCESS` with the parity gate green
and one new dry-run record in `data/notifications/`. If a real (not
injected) failure persists after retries, the asset's error names the
stage, the command, and the exit code — fix the cause, then rerun; never
"fix" it by loosening the parity targets.

## 🚨 When parity fails

`parity_gate` has NO retry: a mismatch is deterministic — retrying would only
reproduce the wrong number. Investigate the named metric (cloud vs target)
before rerunning, and rerun only after the underlying data, export, or load
defect is fixed. **No notification is written for a parity failure**:
`notify` is downstream of the gate and never runs, so the team cannot
receive a success message the run did not earn. See `docs/run-contract.md`
(Failure Semantics) and `docs/failure-drills.md`.

<a id="notification-behaviour"></a>
## 📣 Notification behaviour

`notify` is a **local dry-run** — it is the last station of the chain and
runs only after `parity_gate` succeeds. It:

- reads the parity gate's recorded outcome (`data/parity/<run_id>.json`)
  and the run context — it never recomputes KPIs; the parity gate is the
  single go/no-go decision for the whole chain;
- writes ONE record to `data/notifications/run_<run_id>.json` (gitignored)
  with: mode `dry-run`, run ID, job name, overall status, the five asset
  keys with per-asset attempt counts and status, start/end times, the
  five counts (40/12/4/362/270), the six-KPI summary (target vs actual),
  and the parity result;
- requires **no credential**: no email, Slack, webhook, token, or project
  ID is read, stored, or sent anywhere.

A write failure fails `notify` (one retry) and does not change the parity
result — the gate's verdict stands; only the record is missing. The record
is the proof the notification contract works: read it after every run
(`ls -1 data/notifications | tail`).

## ⏳ BigQuery sandbox expiry

The BigQuery project used here is a **sandbox** (free tier, no billing —
verified by the project owner). Sandboxes expire (60 days); when the
sandbox expires or is deleted:

- `bq_load` or `parity_gate` fails with a dataset-not-found, project
  not found, or permission error (never a KPI mismatch).
- Recovery: provision a new sandbox, `export BQ_PROJECT` to the new
  project, then rerun the full chain. `scripts/load_marts.sh` recreates
  dataset `beanstream_marts` (US) if absent and reloads with `--replace`,
  so no manual cleanup is needed.
- Never point `BQ_PROJECT` at a billing-enabled project to "fix" an
  expired sandbox; that would change the cost contract of this portfolio
  project. Escalate to the cloud owner role instead.

## 📂 Evidence locations

| Evidence | Location | Tracked? |
|---|---|---|
| Per-asset command logs | `data/runs/<asset>/<run_id>.log` | no (gitignored) |
| Exported marts + manifest | `data/export/*.csv`, `data/export/manifest.json` | no (gitignored) |
| Parity KPI snapshot + per-run result | `data/parity/cloud_kpis.csv`, `data/parity/<run_id>.json` | no (gitignored) |
| Dry-run notification records | `data/notifications/run_<run_id>.json` | no (gitignored) |
| Parity report (human-readable) | `docs/parity-report.md` | yes |
| Failure drill record | `docs/failure-drills.md` | yes |
| Run contract | `docs/run-contract.md` | yes |
| Dagster run history / schedule state | `dagster_home/` (when using a persistent instance) | no (gitignored) |

## 📞 Escalation roles

Roles, not personal contacts — no individual is named or contactable
through this repository.

| Role | Owns | Escalate to them when |
|---|---|---|
| P04 pipeline owner | Orchestration, parity gate, this repository | Any stage failure, schedule question, missing record |
| P02 dbt owner | Mart definitions, dbt tests (95/95) | `dbt_build` fails on tests or model logic, not plumbing |
| P03/cloud owner | BigQuery sandbox, dataset, quotas | Load/parity fails on cloud access, expiry, or quota |
| Data steward | Approves parity investigations | A KPI mismatch is "resolved" without a root cause |

If a failure cannot be resolved with this runbook, stop and escalate to
the project maintainer through the repository's issue tracker. Do not
work around a parity failure, and do not enable the schedule as a
"quick fix" for a missed run — run the chain manually instead.

## 🤝 Handover

What a new operator needs to run this pipeline:

1. This repository and `make setup` (repo venv + requirements).
2. The P02 checkout with the `beanstream-dbt-postgres-1` container
   running, and `make check` green (688 rows).
3. A BigQuery sandbox project exported as `BQ_PROJECT` at runtime (never
   committed; see sandbox expiry above).
4. This runbook, plus `docs/failure-drills.md` (what a real drill looks
   like), `docs/parity-report.md` (what green parity looks like), and one
   dry-run record in `data/notifications/` (what a notification looks
   like).

Scope boundaries to carry over: local development only; the schedule is
stopped by default and is never production scheduling; notifications are
local dry-run records with no credentials; the parity gate is the single
go/no-go decision and is never retried or loosened.