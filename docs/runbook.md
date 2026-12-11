# Runbook — BeanStream Orchestrated ELT

> **Status: started in Task 7 — failure and recovery path only.** The
> schedule, notification, and remaining operational sections are to be
> finished in Task 8 and are deliberately absent here.

## Prerequisites

- P02 container `beanstream-dbt-postgres-1` running (start it from the P02
  checkout); `make check` must pass (marts 40/12/4/362/270 = 688 rows).
- BigQuery sandbox reachable. Export the project at runtime — it is never
  stored in a tracked file:

  ```bash
  export BQ_PROJECT="$(gcloud config get-value project)"
  ```

- Run commands use the repo venv and the module form
  (`.venv/bin/dagster ... -m orchestration.definitions`).

## Normal run

```bash
.venv/bin/dagster asset materialize -m orchestration.definitions \
  --select "dbt_build+++"
```

Expected: `dbt_build`, `export_marts`, `bq_load`, `parity_gate` materialize;
the parity gate is green (6/6 KPIs, 5/5 counts, 0 orphans, 0 duplicate PKs);
the run ends `RUN_SUCCESS`. Selecting `dbt_build++++` also runs the `notify`
skeleton, which only logs "not implemented" until Task 8.

## Failure drill (deliberate failure injection)

Purpose: prove the retry policy and the failure path once, on purpose,
instead of discovering them during an incident. The `P04_FAIL_STAGE` hook
raises BEFORE any external command or write, so a drill can never leave a
partial table, half-written manifest, or stray notification behind.

```bash
P04_FAIL_STAGE=bq_load .venv/bin/dagster asset materialize \
  -m orchestration.definitions --select bq_load
```

`P04_FAIL_STAGE` accepts `dbt_build`, `export_marts`, `bq_load`, or `notify`
(`notify` is reserved — the asset is still a skeleton; Task 8).

What each outcome means:

| Outcome | Meaning |
|---|---|
| `STEP_UP_FOR_RETRY ... requested a retry in 30 seconds` | the injected error hit the retry policy; the step re-executes after the 30-second delay |
| `STEP_RESTARTED (attempt # N)` | attempt N of at most 3 (2 retries maximum) |
| `RUN_FAILURE` + CLI exit code 1 | retries exhausted; the chain stopped at the injected stage — no downstream asset ran and no side effect was written |
| Row counts unchanged after the drill | confirms the injection happened before the external call |

Recorded evidence for the 2026-12-11 drill (run ID, attempt count,
timestamps, recovery, parity-no-retry proof): `docs/failure-drills.md`.

## Recovery

```bash
unset P04_FAIL_STAGE
.venv/bin/dagster asset materialize -m orchestration.definitions \
  --select "dbt_build+++"
```

The load is idempotent (`bq load --replace`), so a recovery run safely
rebuilds everything. Expected: `RUN_SUCCESS` with the parity gate green. If
a real (not injected) failure persists after 3 attempts, the asset's error
names the stage, the command, and the exit code — fix the cause, then rerun;
never "fix" it by loosening the parity targets.

## When parity fails

`parity_gate` has NO retry: a mismatch is deterministic — retrying would only
reproduce the wrong number. Investigate the named metric (cloud vs target)
before rerunning, and rerun only after the underlying data, export, or load
defect is fixed. See `docs/run-contract.md` (Failure Semantics) and
`docs/failure-drills.md`.

## To be finished in Task 8

- The daily schedule (06:00 Asia/Karachi); schedules are stopped by default
  and started manually.
- Notification asset behaviour (local dry-run record) and its one-retry rule.