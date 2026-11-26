# Dagster, Explained Like You Have a Pipeline to Ship

A conceptual field guide for people who have felt the pain of a cron job nobody trusts.

> **The one-liner:** Dagster doesn't ask what you're doing; it asks what you're making.

## The 30-second version

Most orchestration tools ask you to describe chores: run this, then that, then hope. Dagster asks a better question: **what data should exist, and how is it made?**

You declare named data objects called **assets**. You declare how they depend on each other. Dagster builds the graph, runs the code, records what happened, and shows you the lineage. The catalog and the execution engine are the same thing.

That sounds simple. It changes almost everything about how you debug, backfill, and explain a pipeline.

## The problem: the pipeline is a haunted house

You have probably built the morning sales pipeline before. Pull the logs, clean them, summarize revenue, break it down by product. Maybe it is a shell script. Maybe it is Airflow. Maybe it is a cron job held together by hope and a `.env` file.

Then someone asks a reasonable question, and the lights go out.

| The 2 a.m. question | The usual answer |
|---|---|
| Where does this data come from? | Open `step_3`, read 200 lines, and hope. |
| Why is this number wrong? | Re-run everything and stare at logs. |
| Can I get last Tuesday's data? | Edit dates in three scripts and pray. |
| Who owns this thing? | Nobody remembers what `transform_v2_final.py` does. |

These are not really scheduling problems. They are **visibility problems**. The pipeline knows how to run, but it cannot explain itself.

## The flip: describe dishes, not chopping

A task-oriented tool is a manager reading a recipe out loud:

> "First chop the onions. Then sauté them. Then plate the soup."

If you ask "what is on the plate?", you have to read the whole recipe. If the soup is wrong, you have to inspect every step.

An asset-oriented tool is a menu:

> "The dish is French onion soup."

The kitchen still knows the ingredients and the steps, but the dish is the thing you can name, order, inspect, and trace. You can ask where the onions came from without reading the entire recipe.

In Dagster, you define the soup. The framework figures out the chopping.

## What is an asset?

An **asset** is a named piece of data your system produces or consumes. It could be:

- A table in PostgreSQL
- A Parquet file on S3
- A trained ML model
- A JSON report emailed to stakeholders
- A database view

The key property is not the file format. It is the name. **An asset represents something meaningful to a human.**

When you define an asset, you make a promise:

> "If someone asks for `daily_revenue_report`, I can produce it. Here is the code that does so."

That promise is why Dagster can answer questions that task-based systems struggle with.

```mermaid
flowchart LR
  A["raw_transactions"] --> B["clean_transactions"]
  B --> C["daily_revenue"]
  C --> D["executive_report"]
```

Each box is a named thing someone can ask for. Each arrow is a dependency someone can trace.

### The test for a good asset

Would a human ask for this by name?

"Daily revenue report" passes. "Execute SELECT statement #7" does not. "Cleaned transactions" passes. "Step 3b" does not.

| Question | Task-based system | Asset-based system |
|---|---|---|
| What data do I have? | Scroll through DAGs | See a list of named assets |
| How is `revenue_report` made? | Read code in three tasks | Click the asset and inspect its lineage |
| Is my data fresh? | Check task timestamps | Check asset freshness and materialization history |
| What breaks if I change this? | Grep through configs | Follow the dependency graph |

## The mental model: a data catalog that can execute itself

Here is the shift that makes Dagster click.

You are building two things at once:

1. **A data catalog** — a living map of what data exists and how it relates.
2. **An execution engine** — the machinery that actually produces that data.

Most systems keep those ideas separate. Dagster unifies them. When you define an asset, you register it in the catalog and provide the recipe to build it. The UI shows the catalog. The run engine executes the recipe.

```mermaid
flowchart LR
  U["You declare assets"] --> C["Catalog: what exists"]
  C --> E["Engine: run what is needed"]
  E --> M["Materializations: what happened"]
  M --> C
```

That loop is the whole idea. Declare, run, record, repeat.

## Materialization: the data version of "it's done"

Producing an asset is called **materializing** it. The word is deliberate. You are turning a logical definition into a physical artifact: rows in a table, a file on disk, a model in a registry.

A run usually looks like this:

1. You select the assets you want.
2. Dagster resolves the dependency graph.
3. It executes the assets in dependency order.
4. Each asset's code runs and produces its output.
5. Dagster records the result, the timing, and the metadata.
6. The UI updates the lineage and freshness view.

```mermaid
sequenceDiagram
  actor You
  participant UI as Dagster UI
  participant D as Dagster
  participant X as Executor
  participant DB as Postgres
  You->>UI: Materialize daily_revenue
  UI->>D: Request run
  D->>D: Resolve dependencies
  D->>X: Execute raw_transactions
  X->>DB: Read and write
  X-->>D: Success
  D->>X: Execute clean_transactions
  X-->>D: Success
  D->>X: Execute daily_revenue
  X-->>D: Success
  D-->>UI: Run complete
  UI-->>You: Freshness and lineage updated
```

If `clean_transactions` fails, `daily_revenue` never runs. The UI shows where the chain broke, what ran before it, and which dependency was missing. You get a crime scene with labeled evidence instead of a pile of logs.

### A useful detail

Assets do not have to produce files. An asset can update a table in place, call an API, or trigger something downstream. The "output" is whatever your code does. Dagster tracks the logical dependency and the execution state.

## Schedules vs sensors: alarm clock vs smoke detector

Dagster has two common ways to trigger a run.

| | Schedule | Sensor |
|---|---|---|
| Trigger | Time, usually a cron expression | A condition in your code |
| Runs when nothing changed? | Yes | No, only when the condition is met |
| Best for | Nightly loads, regular reports, weekly aggregations | New files, webhooks, row-count changes, upstream signals |
| Analogy | Alarm clock | Smoke detector |

A schedule says, "Run this every day at 6 AM." A sensor says, "Run this when the file lands." They are not rivals. A schedule can check for new data, and a sensor can react to the result.

The trap is using a sensor as a fancy timer. If the condition is always true, you built a schedule with extra steps.

## Resources: the adapter layer

Your pipeline needs to talk to the outside world: databases, cloud storage, APIs. In Dagster, those connections are **resources**.

You could import `psycopg2` directly in every asset. Please do not.

Resources give you three things:

1. **Configuration** — change the database host without editing pipeline code.
2. **Testability** — swap in a fake resource that writes to a temp directory.
3. **Sharing** — let several assets use one consistent connection definition.

Think of a resource as a plug adapter. The asset says, "I need a database connection." The resource worries about which database, which credentials, and where it lives.

**Rule of thumb:** if it touches the outside world, it belongs in a resource.

## Partitions: the backfill superpower

A **partition** splits an asset into independent slices, usually by date.

Without partitions, re-running `daily_revenue_report` means recomputing all history. With partitions, each day is its own slice:

| Partition | Status |
|---|---|
| `2024-01-01` | Materialized |
| `2024-01-02` | Materialized |
| `2024-01-03` | Failed |
| `2024-01-04` | Missing |

You can rerun the failed day without touching the healthy ones. You can backfill last Tuesday without editing three scripts. Different days can run in parallel because they do not depend on each other.

Think of partitions as columns in a spreadsheet. Each column is an independent computation. Fill one, refill another, or fill them all.

## How Dagster compares to the alternatives

| | Airflow | Prefect | Dagster |
|---|---|---|---|
| Unit of work | Task or function | Flow or task | **Asset: a data object** |
| Data lineage | Manual, via XComs and logs | Partial | **Built in and visual** |
| Backfilling | Re-run with parameters | Supported | **First-class partitions** |
| Freshness monitoring | External tools | Limited | **Native checks and alerts** |
| Learning curve | Medium | Low to medium | Medium to high, because the concepts are richer |

Dagster is not "Airflow but better." It is a different philosophy. If your work is mostly data transformation with clear inputs and outputs, the asset model fits naturally. If you are orchestrating complex ML training loops or microservice deployments, another tool may fit better.

## Four traps that make Dagster feel worse than it is

| Trap | The symptom | The fix |
|---|---|---|
| **The God Asset** | One `@asset` fetches, cleans, models, and reports. It works, but you lose lineage and partial reruns. | Split by meaningful stage. One asset, one human-sized responsibility. |
| **The SQL Salad** | You create 47 tiny assets for a three-step pipeline. The UI becomes noise. | Group related operations. An asset should be something a human would ask for by name. |
| **The Log Avalanche** | Every intermediate value is logged. The logs are technically complete and practically unreadable. | Log decisions, boundaries, and errors. Let lineage answer "where did this come from?" |
| **The Schedule Impostor** | A sensor checks `if True` every minute and calls itself event-driven. | Use a schedule. Save sensors for genuine conditions. |

## Vocabulary you can actually use

| Term | Meaning |
|---|---|
| **Asset** | A named piece of data your system produces |
| **Asset key** | The stable name Dagster uses to identify an asset |
| **Materialize** | Execute the code that produces an asset |
| **Job** | A bundle of assets that run together as a unit |
| **Schedule** | A time-based trigger, usually a cron expression |
| **Sensor** | An event-based trigger with conditional logic |
| **Resource** | An external dependency such as a database, bucket, or API client |
| **Partition** | An independent slice of an asset, usually by date |
| **Backfill** | Re-run historical partitions |
| **Lineage** | The graph showing how assets depend on each other |
| **Freshness** | How recently an asset was last materialized |
| **Run** | A single execution of a job, schedule, or sensor trigger |

If you remember only three words for now, remember **asset**, **materialize**, and **lineage**.

## When Dagster is the right tool

Reach for Dagster when:

- Your pipeline has clear inputs, transformations, and outputs.
- Your team needs lineage and observability, not just scheduling.
- "What data do we have?" is a question people ask often.
- You have time-series data that benefits from partitions.
- You want schedules and event-driven runs in the same model.

Reach for something else when:

- You need real-time streaming. Use Kafka, Flink, or Spark Streaming.
- You are running complex ML training loops with many hyperparameters. Use MLflow plus custom orchestration.
- You need a one-off script. A shell script is fine.
- You are deploying microservices. Use Argo CD or Spinnaker.

## The one-sentence mental model

> **Dagster lets you declare what data exists and how it is made, then provides the execution, scheduling, observability, and lineage to keep that data fresh and trustworthy.**

You define the **what**. Dagster handles the **when**, **how often**, **in what order**, and **is it working?**

## Where this shows up in P04

P04 uses five assets: `dbt_build`, `export_marts`, `bq_load`, `parity_gate`, and `notify`. Each one is a named output with a job to do. The schedule triggers the chain. The parity gate is the stop/go decision. The notifier writes the run record.

When you open `docs/build-walkthrough.md`, you will see that same loop in practice: declare the asset, run it, record what happened, and prove the numbers survived the trip.

## Now go build

You have the mental model. The code will make more sense now.

- Read `docs/build-walkthrough.md` for the full P04 chain.
- Open `TASKS.md` for the exact gate you are on.
- When a run fails, ask which asset failed, what it depended on, and what it was supposed to produce.

That is the whole job. The rest is details.
