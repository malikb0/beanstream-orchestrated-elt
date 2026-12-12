# Failure Drills — BeanStream Orchestrated ELT

> Task 7 record: one real failure drill, run on purpose, with the evidence
> captured from the terminal and the run history. The BigQuery project id is
> injected at runtime via `BQ_PROJECT` and is redacted everywhere in this
> document. Raw terminal captures live under `data/runs/failure_drills/`
> (gitignored).

## 🪝 The failure-injection hook

| Item | Contract |
|---|---|
| Env var | `P04_FAIL_STAGE` |
| Allowed values | `dbt_build`, `export_marts`, `bq_load`, `notify` |
| Injection point | the very top of the asset body, BEFORE any external command or write |
| Behavior | the asset logs an `INJECTED failure` error line, then raises `RuntimeError: Injected failure for stage '<stage>' (P04_FAIL_STAGE) - aborting before external call` |
| Side effects | none possible: no subprocess, table write, manifest, or notification can follow the raise |
| Recovery | unset `P04_FAIL_STAGE` and rerun the asset or the job |

At Task 7, `notify` was a valid future value, but the notify asset was still a
skeleton and wired no hook yet (Task 8 added it).

> **Correction (2026-12-11, post-Task 8):** the hook is now wired — the `notify`
> asset calls the same injection check before it writes, so
> `P04_FAIL_STAGE=notify` is a valid drill target. The sentence above is kept
> as the Task 7 record; `docs/runbook.md` carries the current contract.

Retry scope: `dbt_build`, `export_marts`, and `bq_load` carry
`RetryPolicy(max_retries=2, delay=30)` — 3 total attempts, 30-second delay,
per the run contract. `parity_gate` has no retry policy: a mismatch is
deterministic, so retrying would only reproduce the wrong number.

## 🛑 Drill 2026-12-11 — injected failure on `bq_load`

Command (`BQ_PROJECT` exported in the shell beforehand; value redacted):

```bash
P04_FAIL_STAGE=bq_load .venv/bin/dagster asset materialize \
  -m orchestration.definitions --select bq_load
```

| Evidence | Value |
|---|---|
| Run ID | `ca44ef62-57dc-4fb3-9eab-e6f11aea492e` |
| Attempts observed | **3** (1 initial + 2 retries) — the intended attempt count, observed in the run log |
| Attempt timestamps (local, +0500) | 09:55:52 start, 09:56:24 attempt #2, 09:56:57 attempt #3 — the 30-second delay was honored between attempts |
| Per-attempt log line | `bq_load: INJECTED failure requested via P04_FAIL_STAGE=bq_load - aborting before the external command; no partial side effect is possible` |
| Error raised | `RuntimeError: Injected failure for stage 'bq_load' (P04_FAIL_STAGE) - aborting before external call` |
| Dagster events | `STEP_UP_FOR_RETRY` ("failed and has requested a retry in 30 seconds") after attempts 1 and 2, `STEP_RESTARTED (attempt # 2)` and `(attempt # 3)`, final `STEP_FAILURE` |
| Final run status | `RUN_FAILURE` — "Steps failed: ['bq_load']"; CLI exit code 1 |
| Downstream | nothing materialized: the run stopped at `bq_load`; `parity_gate` and `notify` never ran |
| Cloud side effects | none: `fct_sales` row count still 270 after the drill, and no per-run log file exists for this run ID under `data/runs/bq_load/`, because the raise precedes log creation |

The CLI visibly retried: `dagster asset materialize` applies the asset's
`retry_policy` within the run (the executor re-executes the step after the
delay), so the attempt count and the final status are observable in the
terminal output without a UI or a daemon.

Raw capture: `data/runs/failure_drills/drill-bq_load-ca44ef62.log`.

## ♻️ Recovery run (same day)

```bash
unset P04_FAIL_STAGE
.venv/bin/dagster asset materialize -m orchestration.definitions \
  --select "dbt_build++++"
```

| Evidence | Value |
|---|---|
| Run ID | `b95063d4-a999-4413-b91a-42175a2e9dcc` |
| Final status | `RUN_SUCCESS` (CLI exit code 0) |
| Assets materialized | all five: `dbt_build`, `export_marts`, `bq_load`, `parity_gate`, `notify` |
| bq_load | re-ran the already-proven idempotent `--replace` load: 688 rows (40/12/4/362/270) |
| parity_gate | green: 6/6 KPIs, 5/5 counts, 0 orphans, 0 duplicate PKs |
| notify | skeleton at drill time — Task 8 added the real notifier, and the full-chain run `07968490` records the dry-run notification |

Raw capture: `data/runs/failure_drills/recovery-b95063d4.log`.

## 🚫 The parity gate does NOT retry (proof)

Two independent proofs:

1. **Definition level:** `parity_gate` (and `notify`) have
   `retry_policy=None`; only `dbt_build`, `export_marts`, and `bq_load`
   carry `RetryPolicy(max_retries=2, delay=30)`. Verified by inspecting the
   loaded definitions (`asset.node_def.retry_policy`).
2. **Behavior level:** `scripts/parity_gate.sh` was copied to
   `/tmp/parity-drill/scripts/` with one wrong expected value (`fct_sales`
   270 changed to 269) and run against the real, unchanged cloud data. It
   executed exactly once and failed immediately:

   ```text
   COUNT fct_sales: cloud=270 target=269 FAIL
   parity FAILED: 1 check(s) failed:
     - COUNT fct_sales: cloud=270 != target=269
   ```

   Exit code 1 on the first failure; no retry, re-run, or attempt appears
   anywhere in the output. The real script and its targets were left
   untouched (the tampered copy resolved its repo root to `/tmp/parity-drill`
   and wrote only there; the real script is byte-identical to the committed
   version), and the real `scripts/parity_gate.sh` still exits 0 with
   `parity OK: 6/6 KPIs, 5/5 counts, 0 orphans, 0 duplicate PKs`.
   Captures: `data/runs/failure_drills/parity-no-retry-drill.log` and
   `parity-real-rerun.log`.

## 💡 Lesson

A stuck command is worth retrying because transient conditions (a network
blip, a busy filesystem) may resolve on the next attempt, but a wrong part —
a data mismatch — is deterministic: retrying it only reproduces the same
wrong number and hides the defect, so the parity gate fails once,
immediately, and never retries.