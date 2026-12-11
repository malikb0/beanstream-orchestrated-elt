# BeanStream Orchestrated ELT — Documentation

The operator hub for P04: a Dagster-orchestrated chain that runs `dbt build → export marts → BigQuery load → parity gate → notify` over the tested BeanStream marts.

Build complete (Tasks 1–8): the five-station chain is wired and verified end-to-end with parity PASS (6/6 KPIs, 5/5 counts). The only open gate is Task 9 — screenshots, case study, and publication.

> **Dependency:** every local command assumes the P02 container `beanstream-dbt-postgres-1` is already running. Start it from `~/projects/beanstream-dbt` with `make up`; P04 reaches it with `docker exec` and does not need a host `psql`.

<a id="reading-order"></a>
## 🚀 Reading order

You do not need to read every document. Pick the door that matches why you are here:

- **If you are new, read [STATUS](../STATUS.md) first**, because it states what exists, what is pending, and which gate is active without making you infer it from the repo. Then read [README](../README.md) for the promise, architecture, and limits. If the goal is clear but the build still feels abstract, follow with the [build walkthrough](build-walkthrough.md), which connects the concept to the Task 2–9 steps.
- **If you are on a gate, read that gate's card.** [START-HERE](../START-HERE.md) holds Task 1; [TASKS](../TASKS.md) holds the standalone cards for Tasks 2–9. The gate named in STATUS is the only one open.
- **If a number looks wrong, read the [data dictionary](data-dictionary.md)** for grain, keys, and KPI formulas, then the [operator guide](guide.md) troubleshooting table before changing anything.

The full path, in order, when you want the whole story:

1. [STATUS](../STATUS.md) — what is done, what is pending, what is blocked, and the next action.
2. [START-HERE](../START-HERE.md) — Task 1, the run contract, if that is the active gate.
3. [TASKS](../TASKS.md) — the standalone card for every later gate, from the asset skeleton to publication.
4. [README](../README.md) — the project promise, architecture, contract, limits, and evidence map.
5. [Build walkthrough](build-walkthrough.md) — the conceptual picture plus the Task 2–9 build path.
6. [Operator guide](guide.md) — first run, everyday commands, reset, recovery, and troubleshooting.
7. [Data dictionary](data-dictionary.md) — grain, keys, columns, relationships, rules, and KPI formulas.
8. [Glossary](glossary.md) — plain-English Dagster, dbt, cloud, and observability terms.
9. [Screenshot plan](../screenshots/README.md) — the capture contract; images arrive in Task 9.
10. [Data folder](../data/README.md) — the generated artifact layout and provenance.
11. [Case study](../CASE-STUDY.md) — the full story: manual chain → orchestration → failure drill → parity gate → runbook → next.

<a id="how-docs-fit"></a>
## 🧠 How the docs fit together

Think of the documentation as three layers. The **state layer** — [STATUS](../STATUS.md) and the [README](../README.md) — says where the project is and what it promises. The **build layer** — [START-HERE](../START-HERE.md) and [TASKS](../TASKS.md) — turns that promise into one gate at a time, and `docs/run-contract.md` becomes the agreed design once Task 1 is accepted. The **reference layer** — the [operator guide](guide.md), [data dictionary](data-dictionary.md), [glossary](glossary.md), [data folder](../data/README.md), and [screenshot plan](../screenshots/README.md) — is what you pull in while running or debugging.

When the layers disagree, STATUS wins for project state and the data dictionary wins for data facts. Fix the other document rather than guessing: a stale promise is how a scaffold starts to sound like a finished pipeline.

<a id="document-map"></a>
## 🗂️ Document map

| Document | Use it when |
|---|---|
| [STATUS](../STATUS.md) | You need the authoritative project state and the active gate |
| [START-HERE](../START-HERE.md) | Task 1 is the active task and you need its exact commands |
| [TASKS](../TASKS.md) | You are on a later gate and need a standalone card |
| [Build walkthrough](build-walkthrough.md) | You understand the goal but need the end-to-end build picture and task path |
| [README](../README.md) | You need the contract, decisions, limits, or the pending-evidence table |
| [Operator guide](guide.md) | You need to run, reset, change, or troubleshoot the project |
| [Data dictionary](data-dictionary.md) | You need the table grain, keys, columns, or KPI formula before writing SQL |
| [Glossary](glossary.md) | A term in a card, asset, or query is unfamiliar |
| [Data folder](../data/README.md) | You need the generated artifact layout and provenance |
| [Screenshot plan](../screenshots/README.md) | You need the capture rules and provenance record |
| [Case study](../CASE-STUDY.md) | You want the full story: why the chain is orchestrated, what the drills proved, and what comes next |
| [Run contract](run-contract.md) | The agreed run design: station order, retry and failure semantics, and parity rules (Task 1) |

<a id="task-split"></a>
## 🪜 Task split and status labels

**Task 1** is the only card in [START-HERE](../START-HERE.md); it covers the run contract and stops before any asset code. **Tasks 2 through 9** are in [TASKS](../TASKS.md), one cold-startable card per gate.

Status vocabulary:

| State | Meaning |
|---|---|
| `scaffolded` | The repo, docs, config, health check, and empty package placeholders exist |
| `pending` | An asset, script, schedule, screenshot, or result the owner has not built yet |
| `verified` | Only after a real command output or run proves it |
| `published` | Only after the public URL resolves |

Do not describe a pending item as done. The [STATUS](../STATUS.md) file is the authoritative answer.
