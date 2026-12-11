# BeanStream Orchestrated ELT — Status

> **Authoritative project status.** The README summarises it; this file carries the detailed truth.

**Last updated:** 2026-12-11
**Owner:** Muhammad Awais Rasheed

## 🚦 At a glance

| Field | Value |
|---|---|
| Project | BeanStream Orchestrated ELT (P04) |
| Status | 🚧 **In build — Tasks 1–4 complete; `dbt_build` and `export_marts` verified; stations 3–5 pending** |
| Stage | Build — Task 5 (BigQuery load asset) is the active gate |
| Build | `dbt_build` materialized in Dagster: 95/95 checks, ERROR=0, exit 0; `export_marts` materialized: 5 CSVs + manifest, 688 rows |
| Tests | dbt checks 95/95 (inherited P02 facts, reproduced in Dagster); `make check` marts at 688 rows; export validator prints `manifest OK: 5 tables, 688 rows` |
| CI | No workflow; no green run |
| Screenshots | None; capture plan only |
| Publication | Not published |
| Next action | `make check`, then implement the Task 5 `bq_load` asset |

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

The repo is no longer pure scaffold, and `dbt_build` and `export_marts` now have real behavior. The `bq_load`, `parity_gate`, and `notify` assets are still Task 2 skeletons. No schedule, notifier, BigQuery load, parity result, screenshot, or publication exists.

## ⏳ Pending

<a id="pending"></a>

The first four items are done (Tasks 1–4). The rest are not implemented yet. Each has a trigger and a destination.

| Item | Status | Owner | Trigger | Destination |
|---|---|---|---|---|
| Run contract | `done` (Task 1, 2026-12-11) | You | Task 1 accepted | `docs/run-contract.md` |
| Dagster asset skeleton | `done` (Task 2, commit `4b61685`) | You | Task 2 accepted | `orchestration/` + README |
| dbt build asset | `done` (Task 3, commit `c79131b`; 95/95 verified) | You | Task 3 accepted | `orchestration/assets.py` + run metadata |
| Export asset | `done` (Task 4, commit `c59bf4f`; 688 rows verified) | You | Task 4 accepted | `scripts/export_marts.sh` + `data/export/` |
| BigQuery load asset | `pending` | You | Task 5 accepted | `scripts/load_marts.sh` + dataset |
| Parity gate | `pending` | You | Task 6 accepted | `sql/`, `scripts/parity_gate.sh`, `docs/parity-report.md` |
| Retries and failure drill | `pending` | You | Task 7 accepted | `docs/failure-drills.md` |
| Schedule and notification | `pending` | You | Task 8 accepted | `orchestration/schedules.py`, `docs/runbook.md` |
| Verified build | `pending` | You | End-to-end run passes | This file + README |
| Screenshots | `pending` | You | Build verified | `screenshots/` + README |
| Case study | `pending` | You | Build + screenshots | `CASE-STUDY.md` |
| Public repo URL | `pending` | You | Task 9 accepted | README + this file + evidence ledger |

Carry-forward notes:

- `dim_date.month_start` is `timestamptz` in P02 (the data dictionary says DATE); the export writes it losslessly as ISO dates, but Task 5 must type it `DATE` in the BigQuery schema.
- `fct_sales.line_amount` is currently 2 decimals for all 270 rows but unconstrained in P02; Task 5's typed load and the parity gate must catch any future drift.

<a id="where-going"></a>
## 🧭 Where this is going

The pending table is the project's future tense. Tasks 1–4 have turned the design into two working stations; the next few gates turn the remaining placeholders into a chain that actually runs:

- **Tasks 1–2** made the design real: the run contract fixes the five-station order and the failure rules, and Dagster loads a five-asset graph with no commands attached yet. **Done.**
- **Task 3** connected the first working part: `dbt_build` wraps P02's tested build and materializes 95/95 inside Dagster. **Done.**
- **Task 4** connected the export: `export_marts` writes the 688-row CSVs and manifest contract inside Dagster, and the unmodified validator confirms them. **Done.** **Task 5** still connects the next working part: `bq_load` must put five typed tables into `beanstream_marts`.
- **Task 6** makes the hard stop real: six KPIs, five counts, four orphan checks, and five duplicate-key checks must agree before anything is announced.
- **Tasks 7–8** make it operable: a real retry and failure drill proves a failed station stops the line, then a timezoned schedule and a local dry-run notifier complete the runbook story.
- **Task 9** makes it public: verified screenshots, a case study, and a repository URL that resolves.

Until those gates pass, the honest label is **in build — two stations verified**. The run contract, the task ladder, the `dbt_build` materialization, and the `export_marts` export are real and measured, but no load, parity result, or screenshot exists. A gate closes only when a command output — not a plan — proves it.

## 🚧 Blockers

- No Task 5 blocker. The scaffold health check only needs the P02 container and marts; Dagster, P02 dbt, and `bq` are `WARN` until the task that needs them.
- **Before Task 5:** a BigQuery Sandbox project and a working `bq` auth path. Keep the project ID in `BQ_PROJECT`; never commit it.
- **Before Task 8:** no real notification credentials exist, by design. The notifier is a local dry run.

## 🔜 Next action

**Owner: you.** From the project root:

```bash
cd ~/projects/beanstream-orchestrated-elt
make check
```

Expected: the P02 container and marts checks `PASS`, and the marts line reads `40/12/4/362/270 (688 total)`. Then open [TASKS.md](TASKS.md) and implement the Task 5 card: the `bq_load` asset. Do not implement Tasks 6–8 yet.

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
| Runbook | `docs/runbook.md` — pending, Task 8 |
| Screenshot plan | [`screenshots/README.md`](screenshots/README.md) |
| Build contract | [`README.md`](README.md) |
| Project brief | `plan/p04-orchestrated-elt-plan.md` in the CV workspace |

## 🕓 Status log

| Date | Change |
|---|---|
| 2026-11-04 | Scaffolded the P04 repo and documentation. Documentation gate passed. Build not run; no pipeline code implemented. |
| 2026-12-11 | Tasks 1–3 complete. Run contract written (Task 1). Five-asset Dagster skeleton committed `4b61685` (Task 2): definitions, job, resources, workspace wiring; reviewed and approved. `dbt_build` wired to P02's real `dbt build` via `scripts/dbt_build.sh` (Task 3, commit `c79131b`): a Dagster materialization records 95/95 checks, ERROR=0, exit_code=0; a deliberate failure produces a readable RUN_FAILURE; `make check` still shows 688 rows. Stations 2–5 (`export_marts`, `bq_load`, `parity_gate`, `notify`) remain skeletons. No schedule, notifier, BigQuery load, parity run, screenshots, or publication. |
| 2026-12-11 | Task 4 complete: `export_marts` wired via `scripts/export_marts.sh` (commit `c59bf4f`). Measured: `export OK: 5 tables, 688 rows`; the task card's unmodified validator prints `manifest OK: 5 tables, 688 rows`; five CSVs at 40/12/4/362/270 with exact headers and PK order; `is_weekend` exclusively lowercase true/false; every money value exactly 2 decimals as stored; a two-asset Dagster chain materializes `dbt_build` (95/95, ERROR=0) then `export_marts` (rows_total=688, bytes_total=39838); a renamed CSV made the validator fail correctly, so the check was not weakened; `make check` still 688 rows; `definitions validate` exit 0. Generated CSVs and `manifest.json` are gitignored and not committed. Stations 3–5 (`bq_load`, `parity_gate`, `notify`) remain skeletons. No schedule, notifier, BigQuery load, parity run, screenshots, or publication. |
