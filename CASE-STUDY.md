# BeanStream Orchestrated ELT — Case Study

**P04 runs the tested BeanStream chain — `dbt build → export marts → BigQuery load → parity gate → notify` — as one local Dagster job with retries, run history, a hard parity gate, and a runbook.** It orchestrates two published predecessors, [P02 — BeanStream dbt](https://github.com/malikb0/beanstream-dbt) (the tested PostgreSQL 16 warehouse) and [P03 — BeanStream Cloud Warehouse](https://github.com/malikb0/beanstream-cloud-warehouse) (the BigQuery copy and its parity design), without rewriting either one's transforms or cloud contract.

A pipeline that only exists when someone watches it is not a pipeline. It is a habit.

Jump to: [The arc](#arc) · [The problem](#problem) · [Five stations](#stations) · [Verified](#verified) · [Hard stop](#hard-stop) · [Failure drills](#drills) · [Operability](#operability) · [Results](#results) · [Limits](#limits) · [Next](#next)

<a id="arc"></a>
## 🧭 The arc

The story moves in six deliberate steps: start from a manual chain, hand it to an orchestrator, break it on purpose, prove the hard stop, write the runbook, and only then decide what comes next.

```mermaid
flowchart LR
    A["Manual chain<br/>the analyst is the scheduler"] --> B["Orchestration<br/>one Dagster job · five assets"]
    B --> C["Failure drill<br/>injected failure · retries · hard stop"]
    C --> D["Parity gate<br/>6/6 KPIs · 5/5 counts · 0 orphans · 0 duplicate keys"]
    D --> E["Runbook<br/>normal · failure · recovery · expiry"]
    E --> F["Next<br/>sensors · partitioning · real alerting"]
```

*Caption: the sequence is intentional. Orchestration is only trustworthy after a failure has been injected on purpose; the parity gate is the single go/no-go decision; the runbook is what makes the whole chain operable by someone other than its author.*

<a id="problem"></a>
## 🧯 The problem: the analyst was the scheduler

P02 and P03 already worked. The warehouse was tested — 95/95 checks — the cloud copy was loaded, and parity was proven once. But the chain only moved when a human remembered to move it: run the dbt build, export the marts, load BigQuery, run the parity check, message the team. Five manual steps, and no single place to see whether today's marts and cloud copy were current.

The failure mode that motivates this project is quiet: when a step breaks, the business usually notices before the analyst does. A half-finished day can be mistaken for a delivered one, and a wrong number delivered on time is worse than a late number.

P04's answer is an operations layer around the same chain: when it runs, in what order, what happens on failure, and how the operator proves it. "Orchestrated" here does not mean new transforms or a new warehouse. It means one trigger, a visible dependency graph, a flight recorder of every run, retries only for transient command failures, and a hard parity gate that refuses to ship a wrong number just because it arrived on time.

<a id="stations"></a>
## 🏗️ Five stations, one job

The chain is one Dagster asset job, `beanstream_elt_job`, with five assets in strict order. Each station owns one question, and later stations are allowed to assume the earlier answer is true — which is why a failed station stops the line instead of passing a half-true result forward.

| Station | What it owns | Why it exists |
|---|---|---|
| `dbt_build` | Invokes P02's real `dbt build` and records the result | The chain never starts from an untested warehouse: it starts from a source that passed 95/95 checks |
| `export_marts` | Five CSVs plus a checksum manifest | A fixed, inspectable handoff between the local warehouse and the cloud load: the load reads exactly the files the export validated |
| `bq_load` | Five typed tables into `beanstream_marts` (US), loaded with `--replace` | The cloud copy exists with the right types — money `NUMERIC`, `dim_date.month_start` `DATE` — and the load is rerun-safe |
| `parity_gate` | Six KPIs, five row counts, four orphan checks, five duplicate-PK checks | The hard stop: a wrong number never ships, and the notifier never announces a run that did not earn it |
| `notify` | One local dry-run record | The run leaves evidence — run ID, per-asset status, counts, KPI summary, parity result — without a single credential |

The notifier sits behind the gate. A parity failure means `notify` never runs, so a success message the run did not earn can never reach anyone.

![Live Dagster lineage: the five-asset graph in dependency order, with the notifier downstream of the parity gate](screenshots/01-dagster-lineage.png)

*Caption: the live lineage view — `dbt_build → export_marts → bq_load → parity_gate → notify`; the edge into `notify` runs out of the gate, so a failed parity cannot reach it.*

<a id="verified"></a>
## ✅ What "verified" means here

Every gate in this project closed on command output, not plans. The build ladder, in order:

| Task | Commit | What it added |
|---|---|---|
| 1 | — | The run contract: five-station order, retry and failure semantics, parity rules ([docs/run-contract.md](docs/run-contract.md)) |
| 2 | `4b61685` | Five-asset Dagster skeleton: assets, one job, resources, workspace wiring |
| 3 | `c79131b` | `dbt_build` wired to P02's real build — 95/95 checks inside Dagster |
| 4 | `c59bf4f` | `export_marts` wired — five CSVs plus manifest at 688 rows |
| 5 | `f84ed68` | `bq_load` wired with five typed BigQuery schemas |
| 6 | `e2c29e5` | `parity_gate` wired — the hard stop, proven with a deliberate mismatch |
| 7 | `35e619a` | Retries, failure injection, and four recorded drills |
| 8 | `d1a4c0f` | Schedule, dry-run notifier, and runbook |

The full-chain run materialized all five assets green on the first attempt, the parity gate returned PASS, and the notifier wrote its dry-run record. What this project does not claim: no CI, no production deployment, no real alerting.

<a id="hard-stop"></a>
## 🛑 The hard stop: the parity gate

The parity gate recomputes six KPIs from the BigQuery copy and compares them with the inherited targets, plus five row counts, four FK orphan checks, and five duplicate-PK checks — 20 checks in total. The result on 2026-12-11: **PASS — 6/6 KPIs, 5/5 counts, 0 orphans, 0 duplicate PKs.**

A gate that has never failed is a gate nobody trusts. So the hard stop was proven, not assumed: a temporary copy of the gate script with one target changed (revenue `7261.50` → `7261.51`) was run against the same cloud data, and it failed loudly:

```text
KPI revenue: cloud=7261.5 target=7261.51 FAIL
...
parity FAILED: 1 check(s) failed:
  - KPI revenue: cloud=7261.5 != target=7261.51
mismatch-proof exit=1
```

The real script — targets untouched — still exited 0. The tampered copy was deleted, and no baseline file was ever edited to make a run pass.

Two details worth keeping:

- **Targets are inherited; results are measured.** The six KPI numbers were verified in P02/P03. P04 reproduced them through its own gate — they are not "P04 results" until the gate measures them, and now the gate has measured them.
- **Formatting is not equality.** BigQuery's CSV drops trailing zeros (`7261.50` prints as `7261.5`, `0.1750` as `0.175`), so the gate compares numerically at the contract scale: `0.175` passes, a percentage-scale `17.50` fails.

Evidence: [docs/parity-report.md](docs/parity-report.md).

<a id="drills"></a>
## 🔁 Failure drills: retry the transient, never the wrong number

The retry policy splits the chain in two. `dbt_build`, `export_marts`, and `bq_load` carry `RetryPolicy(max_retries=2, delay=30)` — three attempts in total — because their failures can be transient: a network blip, a busy filesystem. `parity_gate` gets no retry: a mismatch is deterministic, and retrying it would only reproduce the wrong number and dress a data defect up as noise.

To prove the failure path on purpose instead of discovering it during an incident, the repo carries a failure-injection hook: the `P04_FAIL_STAGE` environment variable makes an asset raise **before any external command or write**, so a drill can never leave a partial table, half-written manifest, or stray notification behind.

Four drills ran and were recorded on 2026-12-11 ([docs/failure-drills.md](docs/failure-drills.md)):

1. **Injected `bq_load` failure.** Three attempts observed — 09:55:52, 09:56:24, 09:56:57 local time — with the 30-second delay honored between them; the run ended `RUN_FAILURE` with exit code 1. Downstream never ran: no parity, no notification. Cloud side effects: none — `fct_sales` still held 270 rows afterwards.
2. **Parity no-retry drill.** A tampered copy of the gate (one wrong expected count, 270 → 269) ran against the real, unchanged cloud data and failed exactly once, exit 1, with no retry or re-run anywhere in the output.
3. **Parity real rerun.** The untouched real script still exited 0 with the full PASS set.
4. **Clean recovery run.** Injection unset, full chain rerun: `RUN_SUCCESS`, all five assets materialized, parity gate green.

![Run history: the injected-failure run ends in FAILURE and the next run succeeds](screenshots/04-retry-failure.png)

*Caption: the real persisted history — RUN B (`340349f8`, target `bq_load`, Failure) followed by RUN C (`ea88666e`, Success); RUN A (`07968490`) and the earlier two-asset run sit below.*

![RUN B detail: attempts #2 and #3, the injected failure, and Exceeded max_retries of 2](screenshots/04b-retry-failure-detail.png)

*Caption: the attempt-level proof — two retries 30 s apart, then `STEP_FAILURE — Exceeded max_retries of 2` and `RUN_FAILURE`, with no downstream materialization. Local paths in stack traces are redacted.*

The lesson the drills encode: a stuck command is worth retrying because transient conditions may resolve on the next attempt; a wrong part is not, because the mismatch is deterministic and the only thing a retry adds is delay.

<a id="operability"></a>
## 📋 Operability: schedule, notifier, runbook

A pipeline is only operable when someone other than its author can run it. Three pieces make that claim honest:

- **The schedule is stopped by default.** `beanstream_daily` runs the full job daily at 06:00 `Asia/Karachi` (cron `0 6 * * *`), but declares `DefaultScheduleStatus.STOPPED`: nothing starts it automatically, and starting it is a deliberate operator action. A public repository must never imply production uptime.
- **The notifier is a dry run, by design.** `notify` writes one record under `data/notifications/` with the run ID, per-asset attempt counts and status, the five counts, the six-KPI summary, and the parity result. No email, Slack, webhook, token, or project ID is read, stored, or sent anywhere — no real notification credentials exist, by design. The local record is the proof the notification contract works.
- **The runbook covers the paths that actually happen.** [docs/runbook.md](docs/runbook.md) covers the normal run, the failure drill, recovery, parity-failure investigation, BigQuery Sandbox expiry (60-day table expiry, with the re-load path), schedule pause/resume, evidence locations, escalation roles, and handover.

One more honesty note: the BigQuery project id is supplied only at runtime through the `BQ_PROJECT` environment variable and is redacted as `$BQ_PROJECT` in every committed document. The project is a Sandbox — no billing account, tables expire after 60 days — and the re-load path is documented, not improvised.

<a id="results"></a>
## 📊 Results

Everything below is measured, from the verified runs of 2026-12-11. The targets are inherited from P02/P03; P04 measured them through its own gate.

| What was measured | Result | Evidence |
|---|---|---|
| Parity gate | **PASS — 6/6 KPIs, 5/5 counts, 0 orphans (4 checks), 0 duplicate PKs (5 checks)** | [docs/parity-report.md](docs/parity-report.md) |
| Hard stop | Deliberate mismatch (one target changed in a temporary copy) → gate exits 1; the real script still exits 0 | [docs/parity-report.md](docs/parity-report.md) |
| Cloud row counts | 40 / 12 / 4 / 362 / 270 — 688 total; a second `--replace` load left them unchanged | [docs/load-log.md](docs/load-log.md) |
| KPIs reproduced through P04's gate | revenue **7261.50** · orders **99** · units **448** · AOV **73.35** · cancellation rate **0.1750** · customers with orders **39** | [docs/parity-report.md](docs/parity-report.md) |
| `dbt_build` inside Dagster | P02's real build: **95/95** checks, `ERROR=0`, exit 0 | [docs/parity-report.md](docs/parity-report.md) |
| Full-chain run | All five assets succeeded on first attempt (run `07968490`); the dry-run notifier wrote a record with run ID, per-asset status, counts, KPI summary, and parity result | [docs/parity-report.md](docs/parity-report.md) · `screenshots/02-successful-run.png` |
| Failure drill | Three attempts on an injected failure with 30-second delay (RUN B `340349f8`), final `RUN_FAILURE`, no downstream, no side effects; parity fails once and never retries; clean recovery green (RUN C `ea88666e`) | [docs/failure-drills.md](docs/failure-drills.md) · `screenshots/04-retry-failure.png` |

The cancellation rate is an order-grain fraction — 21 cancelled orders ÷ 120 orders — not a line share, and it is the one KPI that deliberately reads all rows. BigQuery's CSV prints `7261.5` and `0.175` (trailing zeros dropped); the gate compares numerically at the contract scale, so these are the same values the targets state.

Five real UI captures are committed under `screenshots/` — four contract shots plus one supplementary retry-detail shot — with date, command, and redaction notes in [screenshots/README.md](screenshots/README.md). Every claim above is backed by the tracked evidence documents; the images show the same runs the documents describe.

![RUN A: one end-to-end run, all five assets materialized, green parity, notification record written](screenshots/02-successful-run.png)

*Caption: RUN A (`07968490-9058-4613-b369-463d97b40ed5`) — Success, "5 assets", and the `notify` materialization event carrying the full run id. Local paths are redacted.*

![RUN A's parity gate output: 6/6 KPIs, 5/5 counts, 0 orphans, 0 duplicate PKs](screenshots/03-parity-gate.png)

*Caption: the real gate log — six KPI PASS rows, five COUNT PASS rows, four orphan and five duplicate-PK checks at 0, then `parity OK: 6/6 KPIs, 5/5 counts, 0 orphans, 0 duplicate PKs`.*

<a id="limits"></a>
## ⚠️ Limits, stated honestly

- **Local Dagster only.** No production deployment, high availability, distributed execution, on-call rotation, or SLA.
- **688 rows is not a scale test.** It proves orchestration and contracts, not throughput, concurrency, or latency.
- **No CI yet.** There is no green CI badge until a workflow actually runs.
- **The notifier is a dry run.** No real alerting channel exists, by design; a real channel is a future extension with secret-backed credentials.
- **The schedule is a local demonstration, not production uptime.** It is stopped by default, and starting it is a deliberate operator action.
- **Sandbox constraints apply.** BigQuery Sandbox has no billing and a 60-day table expiry; the re-load path is in the runbook.
- **Synthetic data only.** Seed 42, 2024 only, no real people.

<a id="next"></a>
## 🔜 What I would do next

1. **Add a sensor for upstream readiness.** Trigger the chain when the P02 build artifact or raw load changes, instead of only on a clock.
2. **Partition the fact asset by date.** Re-run only the affected dates once the dataset is large enough to justify it.
3. **Send a real notification through a secret-backed channel.** Keep the dry-run mode as the public default.
4. **Add asset checks and freshness policies.** Make the parity gate one of several data-quality signals, not the only one.
5. **Add CI with a pinned Postgres service and a mocked BigQuery boundary.** Keep the cloud credentials out of CI.
6. **Record a short demo.** A 60-second lineage-to-run-to-failure walkthrough is stronger than a static screenshot alone.

Links: [P02 — BeanStream dbt](https://github.com/malikb0/beanstream-dbt) · [P03 — BeanStream Cloud Warehouse](https://github.com/malikb0/beanstream-cloud-warehouse) · [README](README.md) · [STATUS](STATUS.md) · [docs/](docs/README.md)