# BeanStream Orchestrated ELT — Documentation

The operator hub for P04: a Dagster-orchestrated chain that runs `dbt build → export marts → BigQuery load → parity gate → notify` over the tested BeanStream marts.

Built and published: Tasks 1–9 are complete at HEAD `b4e600d` (2026-12-11), the five-asset chain is verified end-to-end with parity PASS (6/6 KPIs, 5/5 counts), and the repo is public at [github.com/malikb0/beanstream-orchestrated-elt](https://github.com/malikb0/beanstream-orchestrated-elt). [STATUS](../STATUS.md) owns the live state.

> **Dependency:** every local command assumes the P02 container `beanstream-dbt-postgres-1` is already running. Start it from `~/projects/beanstream-dbt` with `make up`; P04 reaches it with `docker exec` and does not need a host `psql`.

<a id="reading-order"></a>
## 🚀 Reading order

You do not need to read every document. Pick the door that matches why you are here:

- **If you are new, read [STATUS](../STATUS.md) first**, then [README](../README.md) for the promise, architecture, and limits. If the build still feels abstract, read [docs/context.md](context.md) for what P04 inherited from P02/P03, then the [build walkthrough](build-walkthrough.md).
- **If you are verifying the published build, read [START-HERE](../START-HERE.md)** — it holds the active verification card, a runnable PASS/FAIL check of every headline claim.
- **If a number looks wrong, read the [data dictionary](data-dictionary.md)** for grain, keys, and KPI formulas, then the [operator guide](guide.md) troubleshooting table before changing anything.

The full path, in order, when you want the whole story:

1. [Context](context.md) — where this project came from, what P02/P03 handed over, and the source of every inherited number.
2. [STATUS](../STATUS.md) — what is done, what is pending, what is blocked, and the next action.
3. [START-HERE](../START-HERE.md) — the active card: verify the published build holds.
4. [TASKS](../TASKS.md) — the completed build record, one card per gate from the asset skeleton to publication.
5. [README](../README.md) — the project promise, architecture, contract, limits, and evidence map.
6. [Dagster primer](tech-dagster.md) — the minimum viable mental model, five commands, and four traps for the new tool this project adds.
7. [Operator guide](guide.md) — first run, everyday commands, reset, recovery, and troubleshooting.
8. [Data dictionary](data-dictionary.md) — grain, keys, columns, relationships, rules, and KPI formulas.
9. [Glossary](glossary.md) — plain-English Dagster, dbt, cloud, and observability terms.
10. [Screenshot plan](../screenshots/README.md) — the capture contract and provenance for the evidence images.
11. [Data folder](../data/README.md) — the generated artifact layout and provenance.
12. [Case study](../CASE-STUDY.md) — the full story: manual chain → orchestration → failure drill → parity gate → runbook → next.

<a id="how-docs-fit"></a>
## 🧠 How the docs fit together

Each doc answers one question and links to the others instead of repeating facts: context and lineage in `context.md`, live state in `STATUS.md`, tasks in `START-HERE.md`/`TASKS.md`, the data contract in `data-dictionary.md`, and the tool primer in `tech-dagster.md`.
When two docs disagree, STATUS wins for project state and the data dictionary wins for data facts — fix the reader, never the owner.

<a id="document-map"></a>
## 🗂️ Document map

| Document | Answers | Owns |
|---|---|---|
| [STATUS](../STATUS.md) | What is true right now: implemented, pending, blockers, next action | Live project state and the status log |
| [README](../README.md) | Why the project exists, the architecture, the contract summary, the limits | The front door and the one-line status badge |
| [START-HERE](../START-HERE.md) | What do I do next, exactly? The active verification card | The active task and its runnable checks |
| [TASKS](../TASKS.md) | What did each completed gate require and prove? | The completed build cards and their status markers |
| [Context](context.md) | Where did this come from and what did I inherit? | Lineage and the source of every inherited number |
| [Tech primer](tech-dagster.md) | How does Dagster work, minimum viable? | The seven-section primer for the new tool |
| [Operator guide](guide.md) | How do I run, reset, change, and troubleshoot it? | Commands, recipes, and recovery |
| [Data dictionary](data-dictionary.md) | What is the grain, key, column, rule, or KPI formula? | All data facts: counts, keys, columns, KPI values, verification results |
| [Glossary](glossary.md) | What does this term mean? | Vocabulary, one line per term |
| [Build walkthrough](build-walkthrough.md) | How was the chain built, conceptually? | The narrative build path (historical) |
| [Run contract](run-contract.md) | What was agreed before the build: order, retries, failure semantics | The design contract |
| [Failure drills](failure-drills.md) | How do retries and failures actually behave? | The drill record |
| [Runbook](runbook.md) | What does an operator do when a run fails or the schedule must pause? | Operational procedures |
| [Load log](load-log.md) | What did each BigQuery load do? | The load record |
| [Parity report](parity-report.md) | Did the cloud copy match the local marts? | The parity result and method |
| [Screenshot plan](../screenshots/README.md) | Which images exist and how were they captured? | The evidence capture contract and provenance |
| [Data folder](../data/README.md) | What artifacts does a run leave behind? | Provenance and what is not committed |
| [Case study](../CASE-STUDY.md) | What is the full story and what does it prove? | The evidence narrative |

<a id="task-split"></a>
## 🏷️ Task split and status labels

The build ladder is complete. [START-HERE](../START-HERE.md) holds the active **verification** card; [TASKS](../TASKS.md) holds the completed cards for Tasks 2–9, each marked `completed` with the commit that landed it. Task 1's run contract is recorded in [run-contract.md](run-contract.md).

| State | Meaning |
|---|---|
| `scaffolded` | The repo, docs, config, health check, and package placeholders exist |
| `pending` | A task, asset, screenshot, or result that no one has completed yet |
| `verified` | Only after a real command output or run proves it |
| `published` | Only after the public URL resolves |
| `completed` | A build card closed after its review gate and handoff were accepted |

Do not describe a pending item as done. [STATUS](../STATUS.md) is the authoritative answer for live state, and [data-dictionary.md](data-dictionary.md) is the authoritative source for every number.
