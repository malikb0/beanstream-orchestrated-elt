# BeanStream Orchestrated ELT — Status

> **Authoritative project status.** The README summarises it; this file carries the detailed truth.

**Last updated:** 2026-12-11
**Owner:** Muhammad Awais Rasheed

## 🚦 At a glance

| Field | Value |
|---|---|
| Project | BeanStream Orchestrated ELT (P04) |
| Status | ✅ **Build complete — Tasks 1–8 done; full five-asset chain verified end-to-end; parity PASS; publication (Task 9) pending** |
| Stage | Build complete — Task 9 (docs, screenshots, case study, publication) is the active gate |
| Build | Full chain `dbt_build → export_marts → bq_load → parity_gate → notify` materialized in Dagster: all five assets succeeded on first attempt (run `bc12645c`); BigQuery `beanstream_marts` loaded with typed schemas |
| Tests | Parity gate PASS: 6/6 KPIs, 5/5 counts, 0 orphans (4 checks), 0 duplicate PKs (5 checks); hard stop proven (deliberate mismatch → exit 1); dbt checks 95/95; `make check` marts at 688 rows |
| CI | No workflow; no green run |
| Screenshots | Five real captures (4 contract + 1 supplementary); provenance and redaction recorded in `screenshots/README.md` |
| Publication | **Published** — [github.com/malikb0/beanstream-orchestrated-elt](https://github.com/malikb0/beanstream-orchestrated-elt) (2026-12-11) |
| Next action | Close the CV sync (evidence-ledger promotion, tracker, catalog, log iteration 3); then pick the next project from the catalog |

## ✅ Implemented

Implemented by the agent at scaffold time:

- The project repo at `~/projects/beanstream-orchestrated-elt`, initialised on branch `main`.
- The README, documentation hub, operator guide, data dictionary, glossary, data README, screenshot plan, licence, and notice.
- The `Makefile` with `setup`, `check`, `tree`, and `docs-check` targets, plus `requirements.txt`, `dagster.yaml`, and `workspace.yaml` scaffold config.
- `scripts/check_env.sh` (eight-step health check) and `scripts/p02_psql.sh` (P02 `docker exec` helper).
- Empty `data/export/`, `data/parity/`, `data/runs/`, `data/notifications/`, `sql/`, and `bq/schemas/` placeholders.
- The project brief in the CV repo at `plan/p04-orchestrated-elt-plan.md`.

Added in Tasks 1–4:

- **Task 1 — run contract:** `docs/run-contract.md` fixes the five-station order, retry and failure semantics, and the parity rules.
- **Task 2 — five-asset Dagster skeleton** (commit `4b61685`): `orchestration/assets.py`, `jobs.py`, `resources.py`, and `definitions.py` define `dbt_build → export_marts → bq_load → parity_gate → notify` with typed resources, one asset job, and `workspace.yaml` wiring. The four non-`dbt_build` assets are non-executing skeletons. Reviewed and approved; three minor cosmetic notes deferred.
- **Task 3 — wired `dbt_build`** (commit `c79131b`): the asset runs P02's real `dbt build` via the new `scripts/dbt_build.sh`, records run metadata, and fails the run on a non-zero dbt exit. Verified: a real Dagster materialization records checks **95/95, ERROR=0, exit_code=0**; a deliberate failure (invalid P02 dir) produces a readable RUN_FAILURE; `make check` still shows 688 rows.
- **Task 4 — wired `export_marts`** (commit `c59bf4f`): the asset runs P02's tested export via the new `scripts/export_marts.sh` and writes five CSVs plus `manifest.json`. Verified: `export OK: 5 tables, 688 rows`; the task card's unmodified validator prints `manifest OK: 5 tables, 688 rows`; five CSVs at 40/12/4/362/270 with exact headers and PK order; `is_weekend` exclusively lowercase true/false; every money value exactly 2 decimals as stored; a two-asset Dagster chain materializes `dbt_build` (95/95, ERROR=0) then `export_marts` (rows_total=688, bytes_total=39838); a renamed CSV made the validator fail correctly, so the check was not weakened; `make check` still shows 688 rows; `definitions validate` exits 0. The generated CSVs and `manifest.json` are gitignored and not committed — the commit contains only `scripts/export_marts.sh` and `orchestration/assets.py`.

Added in Tasks 5–8:

- **Task 5 — wired `bq_load`** (commit `f84ed68`): five typed BigQuery schemas in `bq/schemas/` (`dim_date.month_start` typed `DATE` per the carry-forward note; money columns `NUMERIC`), `scripts/load_marts.sh`, and the `bq_load` asset load the five marts into dataset `beanstream_marts`. `docs/load-log.md` records the loads.
- **Task 6 — wired `parity_gate`** (commit `e2c29e5`): `sql/kpi_parity.sql` + `scripts/parity_gate.sh` + the `parity_gate` asset compare the BigQuery copy against the tested local marts. Verified: **PASS — 6/6 KPIs, 5/5 counts, 0 orphans (4 checks), 0 duplicate PKs (5 checks)**; a deliberate mismatch made the gate exit 1, so it is a hard stop, not a warning. `docs/parity-report.md` records the run.
- **Task 7 — retries and failure drill** (commit `35e619a`): `RetryPolicy(max_retries=2, delay=30)` on `dbt_build`, `export_marts`, and `bq_load`; no retry on `parity_gate` (a wrong number is deterministic, not flaky). `P04_FAIL_STAGE` injects a failure before any external call. Drills run and recorded in `docs/failure-drills.md` with raw logs under `data/runs/failure_drills/`: injected `bq_load` failure, parity no-retry drill, parity real rerun, and a clean recovery run.
- **Task 8 — schedule, notifier, and runbook** (commit `d1a4c0f`): `orchestration/schedules.py` defines `beanstream_daily` (cron `0 6 * * *`, `Asia/Karachi`, **stopped by default** — starting it is a deliberate operator action); the `notify` asset writes a local dry-run record to `data/notifications/`; `docs/runbook.md` covers normal, failure, retry, recovery, BigQuery-expiry, and pause/resume paths. A full five-asset chain run materialized all five assets succeeded on first attempt with `parity_result: passed`.

All five stations are wired and verified end-to-end, and the case study is written ([CASE-STUDY.md](CASE-STUDY.md)). The remaining work is Task 9: screenshots and publication. No public URL exists yet.

## ⏳ Pending

<a id="pending"></a>

Tasks 1–8 are done and verified. The rest is Task 9. Each item has a trigger and a destination.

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
| Verified build | `done` (2026-12-11; full chain passed end-to-end, run `bc12645c`) | You | End-to-end run passes | This file + README |
| Screenshots | `done` (2026-12-11; five real captures, provenance recorded) | You | Build verified | `screenshots/` + README |
| Case study | `done` (written 2026-12-11; screenshot embeds arrive with the captures) | You | Build + screenshots | `CASE-STUDY.md` |
| Public repo URL | `pending` | You | Task 9 accepted | README + this file + evidence ledger |

Carry-forward notes (both addressed):

- `dim_date.month_start` is `timestamptz` in P02 (the data dictionary says DATE); the export writes it losslessly as ISO dates. **Addressed in Task 5:** `bq/schemas/dim_date.json` types it `DATE` in BigQuery.
- `fct_sales.line_amount` is currently 2 decimals for all 270 rows but unconstrained in P02. **Addressed in Tasks 5–6:** loaded as `NUMERIC`; the parity gate compares money at contract scale and would catch any future drift.

<a id="where-going"></a>
## 🧭 Where this is going

The pending table is the project's future tense. Tasks 1–8 have turned the design into a working, observable chain; only Task 9 remains:

- **Tasks 1–2** made the design real: the run contract fixes the five-station order and the failure rules, and Dagster loads a five-asset graph. **Done.**
- **Task 3** connected the first working part: `dbt_build` wraps P02's tested build and materializes 95/95 inside Dagster. **Done.**
- **Task 4** connected the export: `export_marts` writes the 688-row CSVs and manifest contract inside Dagster, and the unmodified validator confirms them. **Done.**
- **Task 5** put the marts in the cloud: `bq_load` loads five typed tables into `beanstream_marts`. **Done.**
- **Task 6** made the hard stop real: six KPIs, five counts, four orphan checks, and five duplicate-key checks all agree — **6/6, 5/5, 0, 0** — and a deliberate mismatch still fails the gate. **Done.**
- **Tasks 7–8** made it operable: retries with a recorded failure drill prove a failed station stops the line, and a timezoned schedule (stopped by default) plus a local dry-run notifier complete the runbook story. **Done.**
- **Task 9** makes it public: **done — published 2026-12-11** at [github.com/malikb0/beanstream-orchestrated-elt](https://github.com/malikb0/beanstream-orchestrated-elt).

The honest label is **build complete — publication pending**. Every station is real and measured, but no screenshot, case study, or public URL exists yet. A gate closes only when a command output — not a plan — proves it.

## 🚧 Blockers

- No build blocker. The chain is verified end-to-end; screenshots need the Dagster UI and a real run.
- **Before publication:** no public remote exists yet. Create the repo, push `main`, and verify the URL resolves before recording it as evidence (the P03 pattern).
- **BigQuery Sandbox expiry:** tables expire after 60 days; the re-load path is documented in `docs/runbook.md`.
- **Before Task 8 (done):** no real notification credentials exist, by design. The notifier is a local dry run.

## 🔜 Next action

**P04 is published.** The public repo is live at [github.com/malikb0/beanstream-orchestrated-elt](https://github.com/malikb0/beanstream-orchestrated-elt) (verified HTTP 200, 2026-12-11); `main` is pushed and tracks `origin`. The build ladder is complete — do not add new stations. Remaining housekeeping is on the CV side: promote the evidence-ledger row, mark the tracker and catalog Published, and append orchestration-log iteration 3. A sanity run, if ever needed, from the project root:

```bash
cd ~/projects/beanstream-orchestrated-elt
make check
```

Expected: the P02 container and marts checks `PASS`, and the marts line reads `40/12/4/362/270 (688 total)`. Do not add new stations; the build ladder is complete.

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
| Project brief | `plan/p04-orchestrated-elt-plan.md` in the CV workspace |

## 🕓 Status log

| Date | Change |
|---|---|
| 2026-11-04 | Scaffolded the P04 repo and documentation. Documentation gate passed. Build not run; no pipeline code implemented. |
| 2026-12-11 | Tasks 1–3 complete. Run contract written (Task 1). Five-asset Dagster skeleton committed `4b61685` (Task 2): definitions, job, resources, workspace wiring; reviewed and approved. `dbt_build` wired to P02's real `dbt build` via `scripts/dbt_build.sh` (Task 3, commit `c79131b`): a Dagster materialization records 95/95 checks, ERROR=0, exit_code=0; a deliberate failure produces a readable RUN_FAILURE; `make check` still shows 688 rows. Stations 2–5 (`export_marts`, `bq_load`, `parity_gate`, `notify`) remain skeletons. No schedule, notifier, BigQuery load, parity run, screenshots, or publication. |
| 2026-12-11 | Task 4 complete: `export_marts` wired via `scripts/export_marts.sh` (commit `c59bf4f`). Measured: `export OK: 5 tables, 688 rows`; the task card's unmodified validator prints `manifest OK: 5 tables, 688 rows`; five CSVs at 40/12/4/362/270 with exact headers and PK order; `is_weekend` exclusively lowercase true/false; every money value exactly 2 decimals as stored; a two-asset Dagster chain materializes `dbt_build` (95/95, ERROR=0) then `export_marts` (rows_total=688, bytes_total=39838); a renamed CSV made the validator fail correctly, so the check was not weakened; `make check` still 688 rows; `definitions validate` exit 0. Generated CSVs and `manifest.json` are gitignored and not committed. Stations 3–5 (`bq_load`, `parity_gate`, `notify`) remain skeletons. No schedule, notifier, BigQuery load, parity run, screenshots, or publication. |
| 2026-12-11 | Tasks 5–8 complete; **build complete**. `bq_load` wired with five typed schemas (commit `f84ed68`): `dim_date.month_start` typed `DATE`, money `NUMERIC`, dataset `beanstream_marts`, `docs/load-log.md` recorded. `parity_gate` wired (commit `e2c29e5`): **PASS 6/6 KPIs, 5/5 counts, 0 orphans (4 checks), 0 duplicate PKs (5 checks)**; a deliberate mismatch made it exit 1, so the hard stop is proven; `docs/parity-report.md` recorded. Retries + failure drill (commit `35e619a`): `RetryPolicy(max_retries=2, delay=30)` on the first three stations, none on the gate; `P04_FAIL_STAGE` injection; four drills recorded in `docs/failure-drills.md` and `data/runs/failure_drills/`. Schedule + notifier + runbook (commit `d1a4c0f`): `beanstream_daily` 06:00 Asia/Karachi stopped by default; local dry-run notifier; `docs/runbook.md` covers normal/failure/retry/recovery/expiry/pause-resume. A full five-asset chain run materialized all assets succeeded on first attempt with `parity_result: passed`. Remaining: Task 9 — screenshots, `CASE-STUDY.md`, public repo. |
| 2026-12-11 | Task 9 in progress: `CASE-STUDY.md` written (full arc: manual chain → orchestration → failure drill → parity gate → runbook → next; Mermaid lint verified; screenshots referenced as planned captures only). Linked from the docs hub, guide, data docs, README, and this file. Fixed stale scaffold-era wording in `docs/README.md` and `docs/guide.md`; added a post-Task-8 correction note to `docs/failure-drills.md` (the `notify` failure hook is wired; the original Task 7 sentence is kept as the historical record). Screenshots are being captured against a fresh persisted-history chain run. |
| 2026-12-11 | Task 9 evidence captured and integrated: three persisted Dagster runs — RUN A `07968490` (full chain SUCCESS, parity PASS, 688 rows), RUN B `340349f8` (injected `bq_load` failure, 3 attempts, RUN_FAILURE, no downstream), RUN C `ea88666e` (recovery SUCCESS). Five real screenshots committed with provenance and redaction notes (`screenshots/README.md`); embeds and run-id citations added to `CASE-STUDY.md` and README. Remaining Task 9 step: public repo + push + URL verification. |
| 2026-12-11 | **Published.** Public repo created and pushed: [github.com/malikb0/beanstream-orchestrated-elt](https://github.com/malikb0/beanstream-orchestrated-elt) — HTTP 200 verified, description and topics set, `main` tracks `origin`. Task 9 complete: case study, five verified screenshots, and the full evidence chain are public. Remaining: CV-side sync (evidence-ledger promotion, tracker, catalog, orchestration-log iteration 3). |
