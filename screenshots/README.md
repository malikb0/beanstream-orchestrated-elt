# Screenshots — BeanStream Orchestrated ELT

This is the capture plan and capture record for P04. The images below were captured on 2026-12-11 from real Dagster runs (see [Provenance](#provenance)); none existed before the Task 9 gate runs.

## 🎬 What story each shot should tell

Every image is an argument, not decoration. Before capturing, write down the one claim the shot must support and why a reviewer should trust it.

| Planned file | The one claim it must prove | Why a reviewer should trust it |
|---|---|---|
| `01-dagster-lineage.png` | The graph shows `dbt_build → export_marts → bq_load → parity_gate → notify`, with the notifier behind the gate. | It is a live Dagster graph, so the arrows are the real dependency definitions, not a drawing; the gate's position shows a failed parity cannot reach `notify`. |
| `02-successful-run.png` | The UI shows one end-to-end run with all five assets materialised and a readable run ID. | It shows the run state the orchestrator recorded, so the run ID can be matched to the logs and the notification record. |
| `03-parity-gate.png` | The gate output shows 6/6 KPIs, 5/5 counts, four orphan checks at 0, and five duplicate-PK checks at 0. | It is the real gate output, so the numbers can be checked against the parity file and the inherited targets instead of taken on faith. |
| `04-retry-failure.png` | The run shows the injected failure retrying as configured, ending in `FAILURE`, followed by a clean recovery run. | It shows the attempt count and final status the orchestrator produced, which is the honest proof that retries and hard data failures behave differently. |

No shot is captured before the matching task gate passes and the build is verified. A staged, mocked, or edited result is not evidence; capture the real screen or skip the image.

## 🖼️ Planned images

| File | Must show | Must not show | Capture after |
|---|---|---|---|
| `01-dagster-lineage.png` | The five-asset graph in dependency order: `dbt_build → export_marts → bq_load → parity_gate → notify` | Project ID, tokens, personal email, local path | Task 8 complete, Task 9 review |
| `02-successful-run.png` | A successful run with five materializations and a readable run ID | Credentials, project ID, account details | A verified end-to-end run |
| `03-parity-gate.png` | The parity output: 6/6 KPIs, 5/5 counts, four orphan checks at 0, five duplicate-PK checks at 0 | Baseline file edits, invented values, project ID | Task 6 accepted |
| `04-retry-failure.png` | The injected failure, retries, final `FAILURE`, and the following clean run | Faked retries, fabricated timestamps, secrets | Task 7 accepted |
| `04b-retry-failure-detail.png` | RUN B's attempt detail: retries #2–#3, `Exceeded max_retries of 2`, `RUN_FAILURE` | Faked retries, fabricated timestamps, secrets, unredacted paths | Task 7 accepted |

## 📋 Capture contract

- Use the real Dagster UI or real terminal output. Do not draw a mockup.
- Crop to the relevant panel; remove bookmarks, browser tabs, desktop clutter, and notifications.
- Redact the cloud project ID, account email, tokens, job IDs that expose a project, and local absolute paths.
- Put terminal evidence in a fenced code block in the README or case study; a screenshot is for the UI and run state.
- Record the date, command or page, what is shown, and the caption in this file after capture.
- Re-capture when the asset graph, schedule, or parity result changes.
- Never commit a placeholder, a stale image, or an image edited to add a result that was not on screen.

## ✅ Current status

| Item | Status |
|---|---|
| Images captured | `01-dagster-lineage.png`, `02-successful-run.png`, `03-parity-gate.png`, `04-retry-failure.png` (supplementary: `04b-retry-failure-detail.png`) |
| Commit state | committed with the Task 9 evidence commit (2026-12-11) |
| Capture plan | This file |
| Allowed to capture | Only after the matching task gate passes and the build is verified |
| Provenance record | See the Provenance section below |

<a id="provenance"></a>
## 🧾 Provenance

All captures: 2026-12-11, against a local Dagster dev server started from the
repo root with `DAGSTER_HOME=dagster_home` and
`.venv/bin/dagster dev -w workspace.yaml` (UI on localhost; no cloud console,
no external shares). Runs were produced from the repo CLI; run ids below are
the real persisted ids. Black bars in images are redactions of local
absolute paths; no result content was added, removed, or altered anywhere.

| File | Date | Command or UI page | What it shows | Caption |
|---|---|---|---|---|
| `01-dagster-lineage.png` | 2026-12-11 | Dagster UI: Catalog → asset `parity_gate` → **Lineage** tab, graph depth set to all levels (live `dagster dev` server) | The five-asset lineage graph in dependency order: `dbt_build` → `export_marts` → `bq_load` → `parity_gate` → `notify`, each card showing its real materialization time; the lineage edge into `notify` runs out of `parity_gate`, i.e. the notifier sits behind the gate. No project id, token, email, or local path on screen. | Live Dagster lineage: the notifier is downstream of the parity gate, so a failed gate cannot reach `notify`. |
| `02-successful-run.png` | 2026-12-11 | Run detail page `/runs/07968490-9058-4613-b369-463d97b40ed5` (RUN A). Run created by `.venv/bin/dagster job execute -m orchestration.definitions -a defs -j beanstream_elt_job` | Header: run id `07968490` (full id `07968490-9058-4613-b369-463d97b40ed5` visible in the log metadata), status Success, job `beanstream_elt_job`, "5 assets", start time and duration; step timeline with the materialized bars; right panel "Succeeded (5)"; the `notify` asset-materialization event carrying the full run id and the run's `RUN_SUCCESS` line. Two `path` metadata values (local absolute paths) redacted with black bars. | RUN A: one end-to-end run, all five assets materialized, green parity, notification record written. |
| `03-parity-gate.png` | 2026-12-11 | Same run page, `parity_gate` step selected, Events log (RUN A) | The real gate output: six `KPI … PASS` rows (revenue 7261.50, orders 99, units 448, AOV 73.35, cancellation 0.1750, customers 39), five `COUNT … PASS` rows (40/12/4/362/270), four `ORPHAN …: cloud=0 target=0 PASS` rows, five `DUPPK …: cloud=0 target=0 PASS` rows, then `parity OK: 6/6 KPIs, 5/5 counts, 0 orphans, 0 duplicate PKs` and `parity_gate: exit_code=0 kpi_passed=6/6 counts_passed=5/5 orphans=4 duplicate_pks=5`. One `path` metadata value redacted. | RUN A's parity gate: 6/6 KPIs, 5/5 counts, four orphan checks at 0, five duplicate-PK checks at 0. |
| `04-retry-failure.png` | 2026-12-11 | Dagster UI: **Runs** history page (`/runs`) | The persisted run history in one screen: `340349f8` = RUN B, target `bq_load`, status **Failure** (11:47 AM, 0:01:06); `ea88666e` = RUN C, target `beanstream_elt_job`, status **Success** (11:48 AM, 0:01:46); plus RUN A `07968490` Success and the earlier 08:33 two-asset run. Limitation: the history list shows statuses, not per-attempt detail — the retry/attempt evidence for RUN B is in `04b-retry-failure-detail.png`; no single screen shows both the attempt log and the following recovery run. | RUN B (injected failure) ends in FAILURE and the next run, RUN C, succeeds: failure then clean recovery in the real history. |
| `04b-retry-failure-detail.png` | 2026-12-11 | Run detail page `/runs/340349f8-b17b-48b6-b9d8-649126fcea8a` (RUN B). Run created by the drill in `docs/failure-drills.md`: `P04_FAIL_STAGE=bq_load .venv/bin/dagster asset materialize -m orchestration.definitions --select bq_load` | RUN B's header shows status **Failure**; the log shows `STEP_RESTARTED (attempt # 2)` and `(attempt # 3)`, the per-attempt `INJECTED failure requested via P04_FAIL_STAGE=bq_load` error, `STEP_UP_FOR_RETRY … retry in 30 seconds`, and `STEP_FAILURE — Exceeded max_retries of 2` with the injected `RuntimeError`, ending in `RUN_FAILURE`. Stack-trace lines containing local absolute paths redacted with black bars. | RUN B: the injected failure retried twice (3 attempts, 30 s apart) and exhausted the retry policy — a hard, honest failure with no downstream materialization. |

## 🔗 Related

- [README](../README.md) — the evidence map and project story.
- [STATUS](../STATUS.md) — the authoritative project state.
- [Operator guide](../docs/guide.md) — the run commands that produce the evidence.
