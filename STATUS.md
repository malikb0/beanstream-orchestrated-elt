# BeanStream Orchestrated ELT — Status

> **Authoritative project status.** The README summarises it; this file carries the detailed truth.

**Last updated:** 2026-12-12
**Owner:** Muhammad Awais Rasheed

## 🚦 At a glance

| Field | Value |
|---|---|
| Project | BeanStream Orchestrated ELT (P04) |
| Status | ✅ **Published — build complete. Tasks 1–9 done; full five-asset chain verified end-to-end; parity PASS; public repo live.** |
| Stage | Complete — published 2026-12-11; docs refactored for clarity on 2026-12-12 |
| Build | Full chain `dbt_build → export_marts → bq_load → parity_gate → notify` materialized in Dagster: all five assets succeeded on first attempt (run `07968490`); BigQuery `beanstream_marts` loaded with typed schemas |
| Tests | Parity gate PASS: 6/6 KPIs, 5/5 counts, 0 orphans (4 checks), 0 duplicate PKs (5 checks); hard stop proven (deliberate mismatch → exit 1); dbt checks 95/95; `make check` marts at 688 rows |
| CI | No workflow; no green run |
| Screenshots | Five real captures (4 contract + 1 supplementary); provenance and redaction recorded in `screenshots/README.md` |
| Publication | **Published** — [github.com/malikb0/beanstream-orchestrated-elt](https://github.com/malikb0/beanstream-orchestrated-elt) (2026-12-11); HEAD `b4e600d` |
| Next action | No build action remains. Pick the next project from the catalog. |

## ✅ Implemented

Every gate closed on measured output, not a plan. The full ladder is complete and published.

| Item | Status | Owner | Trigger | Destination |
|---|---|---|---|---|
| Run contract | `done` (Task 1, 2026-12-11) | You | Task 1 accepted | `docs/run-contract.md` |
| Dagster asset skeleton | `done` (Task 2, commit `4b61685`) | You | Task 2 accepted | `orchestration/` + README |
| dbt build asset | `done` (Task 3, commit `c79131b`; 95/95 verified) | You | Task 3 accepted | `orchestration/assets.py` + run metadata |
| Export asset | `done` (Task 4, commit `c59bf4f`; 688 rows verified) | You | Task 4 accepted | `scripts/export_marts.sh` + `data/export/` |
| BigQuery load asset | `done` (Task 5, commit `f84ed68`; typed schemas, `beanstream_marts` loaded) | You | Task 5 accepted | `scripts/load_marts.sh` + `bq/schemas/` + dataset |
| Parity gate | `done` (Task 6, commit `e2c29e5`; PASS 6/6 KPIs, 5/5 counts, hard stop proven) | You | Task 6 accepted | `sql/`, `scripts/parity_gate.sh`, `docs/parity-report.md` |
| Retries and failure drill | `done` (Task 7, commit `35e619a`; four drills recorded) | You | Task 7 accepted | `docs/failure-drills.md` |
| Schedule and notification | `done` (Task 8, commit `d1a4c0f`; stopped-by-default schedule + dry-run notifier) | You | Task 8 accepted | `orchestration/schedules.py`, `docs/runbook.md` |
| Verified build | `done` (2026-12-11; full chain passed end-to-end, run `07968490`) | You | End-to-end run passes | This file + README |
| Screenshots | `done` (2026-12-11; five real captures, provenance recorded) | You | Build verified | `screenshots/` + README |
| Case study | `done` (written 2026-12-11; screenshot embeds in place) | You | Build + screenshots | `CASE-STUDY.md` |
| Public repo URL | `done` — [github.com/malikb0/beanstream-orchestrated-elt](https://github.com/malikb0/beanstream-orchestrated-elt) (2026-12-11, HEAD `b4e600d`) | You | Task 9 accepted | README + this file |
| Social preview image | `done` (file ready: [`assets/og-orchestrated-elt.png`](assets/og-orchestrated-elt.png), 1200×630) | You | Uploaded in GitHub repo settings | GitHub repo settings |

Carry-forward notes (both addressed):

- `dim_date.month_start` is `timestamptz` in P02 (the data dictionary says DATE); the export writes it losslessly as ISO dates. **Addressed in Task 5:** `bq/schemas/dim_date.json` types it `DATE` in BigQuery.
- `fct_sales.line_amount` is currently 2 decimals for all 270 rows but unconstrained in P02. **Addressed in Tasks 5–6:** loaded as `NUMERIC`; the parity gate compares money at contract scale and would catch any future drift.

## ⏳ Pending

<a id="pending"></a>

No build task is pending. The only open item is optional, and it is claimed only once it is real.

| Item | Status | Owner | Trigger | Destination |
|---|---|---|---|---|
| CI workflow | `pending` | You | A workflow actually passes | README badge + this file |

## 🚧 Blockers

- No build blocker. The chain is verified end-to-end and the project is published.
- **BigQuery Sandbox expiry:** tables expire after 60 days; the re-load path is documented in `docs/runbook.md`.
- **No real alerting:** by design, the notifier is a local dry run; no credentials exist.
- **No CI:** no workflow is configured yet.

## 🔜 Next action

The public repo is live at [github.com/malikb0/beanstream-orchestrated-elt](https://github.com/malikb0/beanstream-orchestrated-elt) (verified HTTP 200, 2026-12-11, HEAD `b4e600d`); `main` is pushed and tracks `origin`. The build ladder is complete — do not add new stations. A sanity run, if ever needed, from the project root:

```bash
cd ~/projects/beanstream-orchestrated-elt
make check
```

Expected: `40/12/4/362/270 (688 total)`.

## 📊 Evidence

| Evidence | Where |
|---|---|
| Source health check | [`scripts/check_env.sh`](scripts/check_env.sh) |
| Source data and provenance | [`data/README.md`](data/README.md) |
| Data contract | [`docs/data-dictionary.md`](docs/data-dictionary.md) |
| Operator guide and recovery | [`docs/guide.md`](docs/guide.md) |
| Run contract | [`docs/run-contract.md`](docs/run-contract.md) |
| dbt_build wrapper script | [`scripts/dbt_build.sh`](scripts/dbt_build.sh) |
| export_marts wrapper script | [`scripts/export_marts.sh`](scripts/export_marts.sh) |
| BigQuery load script + schemas | [`scripts/load_marts.sh`](scripts/load_marts.sh) · [`bq/schemas/`](bq/schemas/) |
| Load log | [`docs/load-log.md`](docs/load-log.md) |
| Parity SQL + gate script | [`sql/kpi_parity.sql`](sql/kpi_parity.sql) · [`scripts/parity_gate.sh`](scripts/parity_gate.sh) |
| Parity report | [`docs/parity-report.md`](docs/parity-report.md) |
| Failure drills | [`docs/failure-drills.md`](docs/failure-drills.md) |
| Schedules | [`orchestration/schedules.py`](orchestration/schedules.py) |
| Runbook | [`docs/runbook.md`](docs/runbook.md) |
| Case study | [`CASE-STUDY.md`](CASE-STUDY.md) |
| Screenshot captures + provenance | [`screenshots/README.md`](screenshots/README.md) |
| Build contract | [`README.md`](README.md) |

## 🕓 Status log

| Date | Change |
|---|---|
| 2026-11-04 | Scaffolded the P04 repo and documentation. Documentation gate passed. Build not run; no pipeline code implemented. |
| 2026-12-11 | Tasks 1–3 complete. Run contract written (Task 1). Five-asset Dagster skeleton committed `4b61685` (Task 2): definitions, job, resources, workspace wiring; reviewed and approved. `dbt_build` wired to P02's real `dbt build` via `scripts/dbt_build.sh` (Task 3, commit `c79131b`): a Dagster materialization records 95/95 checks, ERROR=0, exit_code=0; a deliberate failure produces a readable RUN_FAILURE; `make check` still shows 688 rows. Stations 2–5 (`export_marts`, `bq_load`, `parity_gate`, `notify`) remain skeletons. No schedule, notifier, BigQuery load, parity run, screenshots, or publication. |
| 2026-12-11 | Task 4 complete: `export_marts` wired via `scripts/export_marts.sh` (commit `c59bf4f`). Measured: `export OK: 5 tables, 688 rows`; the task card's unmodified validator prints `manifest OK: 5 tables, 688 rows`; five CSVs at 40/12/4/362/270 with exact headers and PK order; `is_weekend` exclusively lowercase true/false; every money value exactly 2 decimals as stored; a two-asset Dagster chain materializes `dbt_build` (95/95, ERROR=0) then `export_marts` (rows_total=688, bytes_total=39838); a renamed CSV made the validator fail correctly, so the check was not weakened; `make check` still 688 rows; `definitions validate` exit 0. Generated CSVs and `manifest.json` are gitignored and not committed. Stations 3–5 (`bq_load`, `parity_gate`, `notify`) remain skeletons. No schedule, notifier, BigQuery load, parity run, screenshots, or publication. |
| 2026-12-11 | Tasks 5–8 complete; **build complete**. `bq_load` wired with five typed schemas (commit `f84ed68`): `dim_date.month_start` typed `DATE`, money `NUMERIC`, dataset `beanstream_marts`, `docs/load-log.md` recorded. `parity_gate` wired (commit `e2c29e5`): **PASS 6/6 KPIs, 5/5 counts, 0 orphans (4 checks), 0 duplicate PKs (5 checks)**; a deliberate mismatch made it exit 1, so the hard stop is proven; `docs/parity-report.md` recorded. Retries + failure drill (commit `35e619a`): `RetryPolicy(max_retries=2, delay=30)` on the first three stations, none on the gate; `P04_FAIL_STAGE` injection; four drills recorded in `docs/failure-drills.md` and `data/runs/failure_drills/`. Schedule + notifier + runbook (commit `d1a4c0f`): `beanstream_daily` 06:00 Asia/Karachi stopped by default; local dry-run notifier; `docs/runbook.md` covers normal/failure/retry/recovery/expiry/pause-resume. A full five-asset chain run materialized all assets succeeded on first attempt with `parity_result: passed`. Remaining: Task 9 — screenshots, `CASE-STUDY.md`, public repo. |
| 2026-12-11 | Task 9 in progress: `CASE-STUDY.md` written (full arc: manual chain → orchestration → failure drill → parity gate → runbook → next; Mermaid lint verified; screenshots referenced as planned captures only). Linked from the docs hub, guide, data docs, README, and this file. Fixed stale scaffold-era wording in `docs/README.md` and `docs/guide.md`; added a post-Task-8 correction note to `docs/failure-drills.md` (the `notify` failure hook is wired; the original Task 7 sentence is kept as the historical record). Screenshots are being captured against a fresh persisted-history chain run. |
| 2026-12-11 | Task 9 evidence captured and integrated: three persisted Dagster runs — RUN A `07968490` (full chain SUCCESS, parity PASS, 688 rows), RUN B `340349f8` (injected `bq_load` failure, 3 attempts, RUN_FAILURE, no downstream), RUN C `ea88666e` (recovery SUCCESS). Five real screenshots committed with provenance and redaction notes (`screenshots/README.md`); embeds and run-id citations added to `CASE-STUDY.md` and README. Remaining Task 9 step: public repo + push + URL verification. |
| 2026-12-11 | **Published.** Public repo created and pushed: [github.com/malikb0/beanstream-orchestrated-elt](https://github.com/malikb0/beanstream-orchestrated-elt) — HTTP 200 verified, description and topics set, `main` tracks `origin`. Task 9 complete: case study, five verified screenshots, and the full evidence chain are public. |
| 2026-12-12 | Docs refactored for clarity (deduplicated ledgers, added context and Dagster primer). |
