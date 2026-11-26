# BeanStream Orchestrated ELT — Start here

> **Card scope:** this file holds the active task only. Put a complete card for every later gate in
> [`TASKS.md`](TASKS.md). A roadmap row is not a task card.

**Your first assignment:** write the run contract for the five-asset chain and prove the local source stack. Stop before any Dagster code.
**Timebox:** 45–75 minutes · **Review gate:** yes · **Reference:** `TASKS.md` stays locked until this gate passes.

## 🎬 Scenario

BeanStream is the same fictional coffee-subscription retailer from P02 and P03. P02 produces five tested marts in a PostgreSQL 16 container; P03 exports and loads those marts into BigQuery Sandbox and proves the six KPIs match. Both work, but the analyst still runs the chain by hand: `dbt build`, the export, the cloud load, the parity check, then a message to the team.

## 🧩 Problem

There is no schedule, no retry policy, no run history, and no single place to see whether the marts and the cloud copy are current. When a step fails, the business usually notices before the analyst does. The team needs an orchestrated chain with explicit contracts, a hard parity gate, and a runbook — but the first risk is building assets before the contracts are agreed.

## 🧠 Why this task comes first

An asset is only as good as the contract behind it. If you wire five assets before agreeing on their inputs, outputs, ownership, and failure behaviour, every later task inherits a guess: the exporter reshapes a column the loader did not expect, the parity gate compares the wrong grain, and a retry hides a real defect. Fixing one asset is cheap; reshaping an asset graph after four assets depend on it is not.

A run contract buys you a fixed target. It names the five asset keys and their order, the exact source counts and KPIs, the boundary between P02, P03, and P04, the retry and failure rules, and the evidence every run must leave behind. Once it is agreed, every later card is built and reviewed against a written promise instead of a moving idea.

## 🔗 How this sits in the pipeline

P02 is the kitchen: it already produces the tested marts (688 rows, 95/95 checks). P03 is the delivery route: it proved the BigQuery copy and the six-KPI parity. P04 is the operations layer: it runs, retries, logs, and documents that same route. Task 1 sits between those verified contracts and the five assets, translating what P02 and P03 already promise into the contract the chain must honour. It produces no code and changes no data — only the agreement the code will be checked against.

| Layer | What it owns | State entering Task 1 |
|---|---|---|
| P02 — kitchen | Tested dbt marts in PostgreSQL 16 | Verified: 688 rows, 95/95 checks |
| P03 — delivery route | BigQuery copy and six-KPI parity | Verified: 6/6 KPIs match |
| **Task 1 — blueprint** | The run contract and asset agreement | **This task: document only, no code** |
| P04 — operations layer | `dbt_build → export_marts → bq_load → parity_gate → notify`, retries, logs, runbook | Pending Tasks 2–8 |

## 📈 What this unlocks

Once the contract is accepted, Task 2 can wire the Dagster code location without guessing: each asset definition copies its key, upstream dependency, group, and metadata from the contract, and `dagster definitions validate` becomes a check against a written graph rather than an opinion. Every later card inherits that agreement — Task 3 wraps the build the contract describes, Tasks 4–6 implement the export, load, and gate it specifies, and Tasks 7–8 attach the retry, schedule, and notification rules it already fixed. If the design changes, change the contract first; never let the code drift from it.

## 📍 Where you are

- The repository exists at `~/projects/beanstream-orchestrated-elt`.
- The documentation gate, `Makefile`, health check, config, and empty `orchestration/` package placeholders exist.
- The P02 predecessor is expected at `~/projects/beanstream-dbt`, with the container `beanstream-dbt-postgres-1` and its five `marts` tables.
- Python dependencies are not installed yet. Task 1 only needs `python3`; run `make setup` before Task 2.
- **No `docs/run-contract.md` exists**, no asset is implemented, and `workspace.yaml` intentionally has `load_from: []`.
- This task adds **one document, `docs/run-contract.md`**. It does not add assets, scripts, a schedule, or a BigQuery load.

## ✅ What must already exist

| Path / state | Must contain |
|---|---|
| `Makefile` | A working `check` target |
| `scripts/check_env.sh` | The eight-step environment check behind `make check` |
| `scripts/p02_psql.sh` | The `docker exec` helper for the P02 container |
| `orchestration/` | The five placeholder files, with no implemented asset logic |
| Project virtual environment | Not required for Task 1; `make setup` creates `.venv/` before Task 2 |
| Running P02 container | `beanstream-dbt-postgres-1`, database `warehouse`, schema `marts` |
| `docs/run-contract.md` | **Absent** — Task 1 creates it |

Check the starting state:

```bash
cd ~/projects/beanstream-orchestrated-elt
test -f Makefile && test -f scripts/check_env.sh && test -f scripts/p02_psql.sh && echo "scaffold files: present"
test ! -e docs/run-contract.md && echo "run contract: absent — correct"
./scripts/p02_psql.sh -At -F/ -c "select (select count(*) from marts.dim_customer), (select count(*) from marts.dim_product), (select count(*) from marts.dim_channel), (select count(*) from marts.dim_date), (select count(*) from marts.fct_sales);"
```

**Expected:** `scaffold files: present`, then `run contract: absent — correct`, then `40/12/4/362/270`. If the last line fails, start P02 from its own repository: `cd ~/projects/beanstream-dbt && make up`. If the marts are empty or wrong, run `make raw && make build` there. Do not build on a broken source.

Run the canonical health check:

```bash
make check
```

**Expected:** the P02 container and marts checks `PASS`, and the result line is `RESULT: READY FOR TASK 1 — write the run contract`. Dagster, P02 dbt, and `bq` may be `WARN` at this gate; they are needed in Tasks 2, 3, and 5. `FAIL` is a stop condition.

## 🚦 Before you start

Do this before you write a word of the contract; a broken source makes every later instruction misleading.

1. Open a terminal in the project root:

   ```bash
   cd ~/projects/beanstream-orchestrated-elt
   pwd
   ```

   **Expected:** a path ending in `/projects/beanstream-orchestrated-elt`.

2. Confirm the source is healthy:

   ```bash
   make check
   ```

   **Expected:** `[6/8] P02 Postgres` and `[7/8] marts row counts` are `PASS`, and the marts line reads `40/12/4/362/270 (688 total)`.

3. If the check fails:

   ```bash
   cd ~/projects/beanstream-dbt && make up && make raw && make build
   cd ~/projects/beanstream-orchestrated-elt && make check
   ```

   **Expected:** the P02 build passes and the health check is green. If it still fails, stop and post the full output.

## 🎯 Your task

Write `docs/run-contract.md`: the agreed asset graph, input/output contracts, retry and failure semantics, schedule intent, notification contract, and success criteria for the five-asset chain.

**Do not** create a Dagster asset, resource, job, schedule, export script, load script, parity script, notifier, or BigQuery dataset. Those belong to Tasks 2–8.

## 🗂️ What to create

| Path | Change | Purpose |
|---|---|---|
| `docs/run-contract.md` | **Create** | The design contract that every later task card implements. |

That is the only file. Do not edit `README.md`, `STATUS.md`, `TASKS.md`, `orchestration/`, `scripts/`, `workspace.yaml`, or `dagster.yaml` in this task.

## 📥 Input contract

Use these verified facts. They come from P02 and P03; they are not P04 results.

**Source:** the P02 PostgreSQL 16 `marts` schema, reached through the running container `beanstream-dbt-postgres-1` with `docker exec`. Host port `5434`, database `warehouse`, user/password `learner` / `learner`.

| Mart | Grain | Key | Rows | Columns |
|---|---|---|---:|---|
| `dim_customer` | one customer | `customer_id` | 40 | `full_name`, `email`, `city`, `country`, `signup_date` |
| `dim_product` | one product | `product_id` | 12 | `product_name`, `category`, `unit_price` |
| `dim_channel` | one channel | `channel_id` | 4 | `channel` (app=1, partner=2, retail=3, web=4) |
| `dim_date` | one day | `date_id` | 362 | `full_date`, `year`, `quarter`, `month`, `month_name`, `day`, `day_of_week`, `day_name`, `is_weekend`, `month_start` |
| `fct_sales` | one order line | `order_item_id` | 270 | `order_id`, `date_id`, `customer_id`, `product_id`, `channel_id`, `order_status`, `quantity`, `unit_price`, `line_amount` |

**Expected totals:** five marts, **688 rows**. P02 `dbt build`: **95/95** checks pass.

**KPI targets:** revenue **7,261.50**, orders **99**, units **448**, AOV **73.35**, cancellation rate **0.1750**, customers with orders **39**.

**Cloud context:** BigQuery Sandbox dataset `beanstream_marts` in `US`; P03 measured a cloud end-to-end median of **6.511 s**, **13,530 bytes** per cache-disabled query, and **$0.000000076909** per query. These are context, not P04 targets.

**Tool decision:** Dagster, because it is Python-native, models assets with lineage, and provides a local UI. No production deployment and no real notification credentials.

**Run keys:** each run records a Dagster run ID, the asset key, the start/end time, the command, the exit code, and the evidence path. The contract must name the upstream dependency for every asset.

## 📤 Output contract

`docs/run-contract.md` must contain these sections, in this order. It is a design document, not a tutorial.

| Section | Required content |
|---|---|
| **Purpose** | One paragraph: what the chain does and why the parity gate is a hard stop. |
| **Asset graph** | A table with asset key, upstream dependency, owner of the work, input, output, and failure behavior for all five assets. |
| **Boundaries** | What P04 owns vs what P02 and P03 own. Name the read-only predecessors. |
| **Data contracts** | The five marts, their grains, keys, rows, and the 688-row total. Link the data dictionary for columns. |
| **Reconciliation** | The six KPI targets, five counts, four FK orphan checks, and five duplicate-PK checks. |
| **Retry policy** | Which assets retry, how many attempts, the delay, and why a parity mismatch must not retry. |
| **Failure semantics** | What fails the run, what the operator sees, what must not run next, and what is safe to rerun. |
| **Schedule intent** | A daily local schedule with an explicit timezone, stopped by default; no production SLA. |
| **Notification contract** | A local dry-run record with run ID, status, and parity summary; no real email or webhook. |
| **Run metadata** | The fields every asset must record for observability and the runbook. |
| **Out of scope** | Production deployment, real alerts, streaming, BI, new transforms, and scale claims. |
| **Open questions** | Any decision the owner must confirm before Task 2, with a default. |

**Hard rules for the document:** no project ID, credential, token, personal email, or absolute local path. Use `~/projects/...` for paths. Mark every unverified item as `pending`; do not describe a planned asset as implemented.

**Expected asset order:** `dbt_build → export_marts → bq_load → parity_gate → notify`.

## 🪜 Steps

Work through these six groups in order: orient in the scaffold, prove the source, write the graph and boundaries, write the failure rules, validate the document, then confirm the source is unchanged. Each group ends at a checkpoint, so a later step never starts on an unproven earlier one.

### 1. Read the scaffold and the source contract

Know what is intentionally missing before you design what must be added. The placeholders are the negative space of the contract: they show which files Tasks 2–8 will fill.

```bash
find orchestration scripts -maxdepth 1 -type f | sort
sed -n '1,40p' scripts/check_env.sh
sed -n '1,40p' docs/data-dictionary.md
```

**Expected:** five `orchestration/*.py` placeholders, `scripts/README.md`, `scripts/check_env.sh`, `scripts/p02_psql.sh`, and a data dictionary that declares five marts at 688 rows and shows the `dim_customer` grain, key, and columns. The orchestration files contain docstrings only.

### 2. Prove the source numbers

Prove the source before promising anything downstream. These two queries are the baseline; if either disagrees, there is no contract to write yet.

```bash
./scripts/p02_psql.sh -At -F/ -c "select (select count(*) from marts.dim_customer), (select count(*) from marts.dim_product), (select count(*) from marts.dim_channel), (select count(*) from marts.dim_date), (select count(*) from marts.fct_sales);"
```

**Expected:** `40/12/4/362/270`.

**Why counts first:** a KPI query can return a plausible-looking number even when you are on the wrong grain or a stale table. The five counts prove you are querying the intended five marts before you trust any aggregate.

```bash
./scripts/p02_psql.sh -At -F, -c "
select
  round(sum(line_amount) filter (where order_status <> 'cancelled'), 2) as revenue,
  count(distinct order_id) filter (where order_status <> 'cancelled') as orders,
  sum(quantity) filter (where order_status <> 'cancelled') as units,
  round(sum(line_amount) filter (where order_status <> 'cancelled') / count(distinct order_id) filter (where order_status <> 'cancelled'), 2) as aov,
  round(count(distinct order_id) filter (where order_status = 'cancelled')::numeric / count(distinct order_id), 4) as cancellation_rate,
  count(distinct customer_id) filter (where order_status <> 'cancelled') as customers_with_orders
from marts.fct_sales;"
```

**Expected:** `7261.50,99,448,73.35,0.1750,39`. If a value differs, stop; do not write a contract around a broken source.

### 3. Write the asset graph and boundaries

Turn the proven facts into the asset graph and the ownership boundary. This is where the contract stops being a description and becomes the agreement every later card implements.

Create `docs/run-contract.md` with the sections from the output contract. For the asset table, use this shape and fill every cell:

| Asset key | Upstream | P04 owns | Input | Output | On failure |
|---|---|---|---|---|---|
| `dbt_build` | P02 container and dbt project | Invoking the build and recording the result | P02 workspace | Exit code and 95/95 metadata | Fail the run; no export |
| `export_marts` | `dbt_build` | CSV and manifest export | Five marts | `data/export/*.csv` + manifest | Fail the run; no load |
| `bq_load` | `export_marts` | Dataset and typed load | CSV + manifest | Five BigQuery tables | Fail the run; no parity |
| `parity_gate` | `bq_load` | KPI, count, orphan, and duplicate checks | Local target + cloud tables | Parity report and exit code | Fail the run; no notification |
| `notify` | `parity_gate` | Local dry-run record | Run ID and parity summary | `data/notifications/` record | Fail the run; keep the evidence |

**Why the boundary matters:** P04 must not silently own a P02 transform or a P03 cloud contract. Naming what each project owns assigns every failure to the right owner and stops this repo from copying an upstream solution to make the chain look complete.

**Checkpoint:** the document names all five assets and no asset has an ambiguous upstream.

### 4. Write the retry, failure, schedule, and notification contracts

Lock down what happens when a step fails, not just when it succeeds. A contract that only describes the happy path cannot be reviewed or trusted.

- Retry only transient command failures on `dbt_build`, `export_marts`, and `bq_load`: **max 2 retries**, **30-second delay**.
- Do **not** retry `parity_gate`; a mismatch is a data or logic defect.
- Give `notify` at most **1 retry** for a local write failure.
- The schedule is daily at **06:00 Asia/Karachi**, local only, stopped by default.
- The notification is a **local dry-run** record: run ID, status, counts, KPI summary, and the parity result. No email, Slack, or webhook.
- Every failure must name the failed asset, the command, the exit code, and the next safe action.

**Why retries stop at the parity gate:** a retry is safe only when repeating the same command could plausibly succeed. A parity mismatch is deterministic — the data or logic disagrees — so retrying it just delays the alarm and risks turning a real defect into a false green.

**Why the notification is a local dry run:** this is a public portfolio repo, so a real channel would mean storing credentials and sending real mail. The local record proves the notification contract — run ID, status, parity summary — without pretending to be production alerting.

**Checkpoint:** the contract states exactly what fails the run and what must not run after a failure.

### 5. Validate the document

Check the document as a machine would, then read it as an operator would. The scripts catch missing sections and leaked identifiers; only you can catch a section that exists but says nothing.

First, run a structural check for the required sections and the five asset keys:

```bash
for section in "Purpose" "Asset graph" "Boundaries" "Data contracts" "Reconciliation" "Retry policy" "Failure semantics" "Schedule intent" "Notification contract" "Run metadata" "Out of scope" "Open questions"; do
  grep -Fqi "$section" docs/run-contract.md || echo "MISSING: $section"
done
for asset in dbt_build export_marts bq_load parity_gate notify; do
  grep -Fq "$asset" docs/run-contract.md || echo "MISSING ASSET: $asset"
done
echo "run contract structure checked"
```

**Expected:** no `MISSING` lines; only `run contract structure checked`. The exact heading style can differ, but every required idea and every asset key must be present.

Check for leaked identifiers and absolute paths:

```bash
grep -nE "AIza|BEGIN PRIVATE KEY|@gmail|@google|/home/|/mnt/" docs/run-contract.md || echo "no obvious identifiers or absolute paths"
```

**Expected:** `no obvious identifiers or absolute paths`. This is a basic scan, not proof; read the document once with your own eyes.

Check that only the intended file changed:

```bash
git status --short
```

**Expected:** `docs/run-contract.md` is the only intended new file. Pre-existing scaffold files may appear as untracked because the repo has no first commit; there must be nothing unexpected and no credentials. Do not stage or commit in this task.

### 6. Re-run the health check

Confirm the task changed documentation only, not the source you measured. A contract written on top of a broken source is worse than no contract.

```bash
make check
```

**Expected:** the P02 container and marts checks remain `PASS`. This task changes documentation only; it must not change the source state.

## 🏁 Definition of done

- [ ] `docs/run-contract.md` exists and contains every required section.
- [ ] All five asset keys and the dependency order are explicit.
- [ ] The five marts, grains, keys, 688-row total, and six KPI targets are recorded.
- [ ] The retry policy names the retried assets, the attempt count, and why parity is not retried.
- [ ] The failure semantics say what stops the chain and what must not run next.
- [ ] The schedule is daily, timezoned, local-only, and stopped by default.
- [ ] The notification is a local dry run with no real credentials.
- [ ] Every asset records the run metadata needed for observability.
- [ ] No project ID, token, personal email, or absolute local path appears.
- [ ] `make check` still shows the P02 marts at 688 rows.
- [ ] You can explain why the parity gate is a hard dependency, not a warning.

## 🛑 Stop conditions

Stop and ask for review if:

- `make check` fails on the P02 container or marts counts.
- Any KPI differs from `7261.50 / 99 / 448 / 73.35 / 0.1750 / 39`.
- You cannot explain what P04 owns versus what P02 and P03 own.
- You are about to create an asset, resource, job, schedule, script, or BigQuery dataset. That is Task 2 or later.
- You are about to put a project ID, credential, personal email, or absolute local path in the document.
- You are about to copy a P02 or P03 solution wholesale instead of writing the P04 contract.

## 📬 Handoff

Post:

1. the file you created: `docs/run-contract.md`;
2. the full output of the marts count and KPI queries;
3. the structural check output (`run contract structure checked`, no `MISSING` lines);
4. the identifier scan output;
5. exactly **three sentences**: (1) why the parity gate is a hard stop, (2) why `parity_gate` must not retry, and (3) what the local notification proves and does not prove.

Then wait for review. Do not start Task 2.

## 🧭 After review

The next task is **Task 2 — Dagster asset skeleton and contracts** in [`TASKS.md`](TASKS.md#task-2). It opens only after this gate passes. Task 2 adds the five asset definitions, the job, the resources, and the code-location wiring; it still does not run the real pipeline.
