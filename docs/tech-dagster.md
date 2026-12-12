# Dagster in 10 minutes

A primer for P04's orchestrator.

## ⚡ 30-second version

Dagster is a Python-native orchestrator that models a pipeline as named data objects — **assets**. You declare what data should exist and the code that produces it; Dagster resolves the graph, runs it, records each **materialization**, and shows lineage. Use it for batch pipelines that need order, retries, run history, and provenance. Not for real-time streaming or one-off scripts. P04 runs five assets: `dbt_build → export_marts → bq_load → parity_gate → notify`.

## 🧠 Mental model

A menu, not a recipe. A task runner reads steps aloud ("chop, then sauté"); Dagster names the dish and works backwards. The name is both catalog entry and recipe, so "what data exists?" and "how is it made?" have one answer.

```mermaid
flowchart LR
  D["You declare assets"] --> C["Catalog: what exists"]
  C --> E["Engine: run what is needed"]
  E --> M["Materializations: what happened"]
  M --> C
```

*Caption: declare → run → record → repeat; the catalog and the engine are one object.*

## 🔑 The five commands

| Command | One line of output |
|---|---|
| `dagster dev -w workspace.yaml` | Local UI at `http://127.0.0.1:3000`, five assets in order |
| `dagster definitions validate -w workspace.yaml` | Code location loads, exit 0 |
| `.venv/bin/dagster asset materialize -m orchestration.definitions --select dbt_build` | One run; `dbt_build` materialized |
| `.venv/bin/dagster asset materialize -m orchestration.definitions --select "dbt_build+++"` | Four assets materialized in order |
| `.venv/bin/dagster job execute -m orchestration.definitions -a defs -j beanstream_elt_job` | Five assets, `RUN_SUCCESS` |

## 🛠️ One worked example, from this repo

```bash
.venv/bin/dagster asset materialize -m orchestration.definitions --select "dbt_build+++"
```

`-m` selects the module; `--select` names the asset and its downstream. In Dagster 1.13.28 each `+` is one downstream level, so `dbt_build+++` resolves `dbt_build → export_marts → bq_load → parity_gate`. The run printed dbt `PASS=95 … TOTAL=95`, `export OK: 5 tables, 688 rows`, `load OK: 5 tables loaded` at 40/12/4/362/270, and `parity OK: 6/6 KPIs, 5/5 counts`.

## ⚠️ Four traps

| Trap | Symptom | Fix |
|---|---|---|
| **The Monolith Asset** | One asset does everything; lineage and partial reruns are lost | Split by stage; one human-sized job per asset |
| **The SQL Salad** | Dozens of tiny assets for three steps turn the UI into noise | Group related work; name assets after things people ask for |
| **The Log Avalanche** | Logging every value buries the real failure | Log decisions, boundaries, and errors |
| **The Schedule Impostor** | A sensor that checks `if True` each minute is just a timer | Use a schedule; reserve sensors for real conditions |

## 📖 Vocabulary

| Term | Meaning |
|---|---|
| **Asset** | A named piece of data the system produces or operates |
| **Asset key** | The stable name Dagster uses to identify an asset |
| **Materialization** | One recorded execution of an asset, with time, run ID, and metadata |
| **Dependency** | An asset waits for the asset before it to succeed |
| **Resource** | An injected external dependency: database, CLI, or output path |
| **Run** | One execution of a job or selected asset chain |
| **Retry policy** | A bounded rerun for transient failures, never data defects |
| **Lineage** | The upstream/downstream graph of assets |

## ➡️ Where to go deeper

- [Build walkthrough](build-walkthrough.md) — the full P04 chain, task by task.
- [Operator guide](guide.md) — how to run, reset, and recover the pipeline.
- [Dagster docs: software-defined assets](https://docs.dagster.io/concepts/assets/software-defined-assets) — the official concepts.
