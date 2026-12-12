# BeanStream Orchestrated ELT — Start here

> **Card scope:** this file holds the active card only. The complete build ladder for every later
> gate is in [`TASKS.md`](TASKS.md). A roadmap row is not a task card.

**Your assignment:** verify the published build of P04 against its own claims. Do not rebuild it.
**Timebox:** 20–40 minutes · **Review gate:** yes · **Reference:** [`TASKS.md`](TASKS.md) is the completed build record.

## 🎬 Scenario

BeanStream is the fictional coffee-subscription retailer from P02 and P03. P02 produces five tested
marts in a PostgreSQL 16 container; P03 proves the BigQuery copy. P04 is the operations layer that
decides when the chain runs, in what order, what happens when a station fails, and how to prove what
happened.

The build is finished. The five-station chain `dbt_build → export_marts → bq_load → parity_gate →
notify` is wired and verified end-to-end, the parity gate passes, and the repository is published at
[github.com/malikb0/beanstream-orchestrated-elt](https://github.com/malikb0/beanstream-orchestrated-elt)
(HEAD `b4e600d`, 2026-12-11). The active task is no longer to build; it is to confirm the published
state still says what it claims.

## 🧩 Problem

Published evidence rots quietly. A README can drift from the code, a "verified" badge can rest on a
run no one can reproduce, and a scaffold can go on claiming completion long after its last green run.
A portfolio repo whose claims cannot be re-checked is a story, not evidence. This card makes the
published state falsifiable from a clean shell: every headline number and every "done" label gets a
command that either reproduces it or exposes it.

## 🧠 Why verifying comes before extending

New work on an unverified base inherits every stale claim. If the graph does not validate, the parity
numbers no longer trace to a recorded run, or a credential leaked into a tracked file, adding features
only widens the gap between the story and the artifact. A short, honest verification pass fixes the
foundation first, so any later work — a new transform, a dashboard, a second schedule — starts from a
state someone else can reproduce.

## 🔗 How this sits in the pipeline

P02 is the kitchen: tested marts. P03 is the delivery route: the BigQuery copy and parity. P04 is the
operations layer: it runs, retries, logs, gates, and documents that same route. This card sits on top
of the finished chain and touches none of it; it re-reads the upstream contracts (P02 at 688 rows,
P03's six-KPI parity) through the P04 assets and evidence documents, and confirms they still agree.

| Layer | What it owns | State entering this card |
|---|---|---|
| P02 — kitchen | Tested dbt marts in PostgreSQL 16 | Verified: 688 rows, 95/95 checks |
| P03 — delivery route | BigQuery copy and six-KPI parity | Verified: 6/6 KPIs match |
| **P04 — operations layer** | `dbt_build → export_marts → bq_load → parity_gate → notify`, retries, logs, runbook | **Built and published: Tasks 1–9 complete, run `07968490`** |
| **This card — verification** | A PASS/FAIL record that the published claims hold | **This card: read and run, change nothing** |

## 📈 What this unlocks

Once the verification record is green, the repo can be handed to a reader or a hiring manager without
caveats: the graph loads, the local source reconciles, the recorded run exists, the parity result is
documented, and no secret is tracked. Any future change then has a baseline to regress against, and a
failed check is a precise pointer to the doc or artifact that drifted — not a vague sense that the
story is off.

## 📍 Where you are

- The repository exists at `~/projects/beanstream-orchestrated-elt` on branch `main`.
- `git rev-parse --short HEAD` reports the published commit `b4e600d` (2026-12-11).
- The five assets, job, resources, schedule, and code location exist under `orchestration/`; the run
  contract and evidence docs exist under `docs/`.
- The full chain was verified end-to-end in run `07968490`; parity passed 6/6 KPIs and 5/5 counts.
- The repository is public and the README/STATUS carry the published URL.

Prove the starting state:

```bash
cd ~/projects/beanstream-orchestrated-elt
git rev-parse --short HEAD
git log -1 --format='%h %ad %s' --date=short
test -f orchestration/definitions.py && echo "definitions: present"
test -f docs/run-contract.md && echo "run contract: present"
grep -c '^## 🪜 Task' TASKS.md
```

**Expected:** `b4e600d`; a one-line log entry for the published README commit; `definitions: present`;
`run contract: present`; and `8` completed task cards. A clean tree is ideal but not required during a
documentation pass: `git status --short` may show in-progress doc edits, which must be documentation
only.

## 📦 What must already exist

| Artifact | Check command | Expected |
|---|---|---|
| Published commit | `git rev-parse --short HEAD` | `b4e600d` or a later commit on `main` |
| Loadable code location | `test -f orchestration/definitions.py && echo present` | `present` |
| Run contract | `test -f docs/run-contract.md && echo present` | `present` |
| Data dictionary | `test -f docs/data-dictionary.md && echo present` | `present` |
| Evidence docs | `ls docs/parity-report.md docs/load-log.md docs/failure-drills.md docs/runbook.md` | all four listed |
| Screenshots | `ls screenshots/*.png` | five PNGs |
| Recorded full run | `ls data/notifications/run_07968490-*.json` | one notification record |
| P02 source | `docker ps --format '{{.Names}}' \| grep beanstream-dbt-postgres-1` | the container name |

Run the compact version:

```bash
cd ~/projects/beanstream-orchestrated-elt
test -f orchestration/definitions.py && test -f docs/run-contract.md && test -f docs/data-dictionary.md \
  && test -f docs/parity-report.md && test -f docs/load-log.md && test -f docs/failure-drills.md \
  && test -f docs/runbook.md && echo "core files: present"
ls data/notifications/run_07968490-*.json >/dev/null 2>&1 && echo "recorded run: present"
```

**Expected:** `core files: present`, then `recorded run: present`.

## 🚦 Before you start

Do this before you read a single number; a down source makes every "mismatch" a false alarm.

1. Confirm you are in the project root:

   ```bash
   cd ~/projects/beanstream-orchestrated-elt
   pwd
   ```

   **Expected:** a path ending in `/projects/beanstream-orchestrated-elt`.

2. Start the P02 predecessor and confirm the source is healthy:

   ```bash
   cd ~/projects/beanstream-dbt && make up
   cd ~/projects/beanstream-orchestrated-elt && make check
   ```

   **Expected:** the eight-step check ends `RESULT: READY FOR TASK 1` (older output may append ` — write the run contract`), with
   `[6/8] P02 Postgres` and `[7/8] marts row counts` both `PASS` and the marts line
   `40/12/4/362/270 (688 total)`. If P02's marts are empty or wrong, run `make raw && make build` in
   `~/projects/beanstream-dbt` and re-check.

3. Confirm Dagster is installed in the project venv:

   ```bash
   test -x .venv/bin/dagster && .venv/bin/dagster --version
   ```

   **Expected:** a Dagster version line. If it is missing, run `make setup`.

   **Cloud note:** the full chain needs an authenticated `bq` CLI and a `BQ_PROJECT`. The required
   local verification below does not need the cloud; only the optional cloud leg does.

## 🎯 Your task

Verify the published build without changing it. Prove, with a command and an observed value for each:

1. the code location validates and exposes the five-station graph;
2. the local P02 source reconciles at 688 rows and the six KPI targets;
3. the recorded run `07968490` and its parity result exist as claimed;
4. the docs, README, and STATUS agree on the headline numbers and the published URL;
5. no credential, project ID, or absolute home path is tracked in code or config.

Then write a short PASS/FAIL record of what you observed.

**Do not** rebuild models, refactor assets, edit the docs to make a check pass, or invent a cloud
result. If a claim fails, record the failure and stop; do not paper over it.

## 🛠️ What to create

No committed files. This card produces a **verification record** in your handoff: one row per claim
with the command, the observed value, and PASS/FAIL. If you keep scratch notes, put them outside the
repository (for example `/tmp/p04-verify.txt`) so the published tree stays clean.

## 📥 Input contract

These are the published facts to verify. They are owned by the docs named beside each row; this card
must not restate them as new claims.

| Fact | Value | Owner |
|---|---|---|
| Five marts | `dim_customer` 40, `dim_product` 12, `dim_channel` 4, `dim_date` 362, `fct_sales` 270 — **688 total** | `docs/data-dictionary.md` |
| Six KPIs | revenue **7261.50**, orders **99**, units **448**, AOV **73.35**, cancellation rate **0.1750**, customers with orders **39** | `docs/data-dictionary.md` |
| dbt build | **95/95** checks, `ERROR=0` | run metadata / `STATUS.md` |
| Parity | **6/6 KPIs, 5/5 counts**, 0 orphans (4 checks), 0 duplicate PKs (5 checks) | `docs/parity-report.md` |
| Recorded full run | run ID `07968490` | `STATUS.md`, `data/notifications/` |
| Schedule | `beanstream_daily`, daily `06:00 Asia/Karachi`, stopped by default | `orchestration/schedules.py`, `docs/runbook.md` |
| Publication | `github.com/malikb0/beanstream-orchestrated-elt` | `README.md`, `STATUS.md` |

## 📤 Output contract

Your verification record must contain, for every row in the input contract: the exact command you
ran, the observed value (or the file/line you read it from), and `PASS` or `FAIL`. It must also state
whether the full chain and parity were re-run live or verified from the recorded `07968490` evidence —
these are different levels of proof and must not be conflated. It must not modify code, data, or
committed docs, and it must not claim a cloud result you did not observe.

## 🪜 Steps

Work in five groups: validate the graph, prove the local source and numbers, verify the recorded
evidence, scan for leaks, then prove you changed nothing.

### 1. Validate the code location and graph

```bash
cd ~/projects/beanstream-orchestrated-elt
.venv/bin/dagster definitions validate -w workspace.yaml
```

**Expected:** `Validation successful for code location orchestration.definitions.` and
`All code locations passed validation.` A non-zero exit or a missing asset is a FAIL.

Confirm the five assets and their order are declared:

```bash
grep -nE "dbt_build|export_marts|bq_load|parity_gate|notify" orchestration/assets.py | grep -E "def |deps|asset"
```

**Expected:** five asset definitions, with each downstream asset declaring the previous one as a
dependency. Read the `deps` lines; do not trust the grep count alone.

### 2. Prove the local source and the six KPIs

With P02 running (see Before you start):

```bash
make check
```

**Expected:** `RESULT: READY FOR TASK 1` (older output may append ` — write the run contract`), marts at
`40/12/4/362/270 (688 total)`.

Recompute the six KPIs from the local source and compare with the published targets:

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

**Expected:** `7261.50,99,448,73.35,0.1750,39`. Any difference is a FAIL; stop and record it.

### 3. Verify the recorded run and parity evidence

Check that the docs state the same numbers the source just produced:

```bash
grep -F "7261.50 / 99 / 448 / 73.35 / 0.1750 / 39" docs/data-dictionary.md
grep -F "PASS — 6/6 KPIs, 5/5 counts" docs/parity-report.md
grep -F "stopped by default" orchestration/schedules.py
```

**Expected:** one matching line from each file, with no contradictory number elsewhere in the parity
report.

Check that the recorded full run `07968490` exists as an artifact:

```bash
ls data/notifications/run_07968490-*.json
ls data/runs/*/07968490-*.log
```

**Expected:** one notification JSON and one log per station (`dbt_build`, `export_marts`, `bq_load`,
`parity_gate`). Open the notification and confirm its run ID and parity verdict match `STATUS.md`.

### 4. Scan for leaked identifiers

Scan the code and config, not the docs that quote this scan's own pattern:

```bash
git grep -nIE "AIza|BEGIN PRIVATE KEY|@gmail|@google|/home/|/mnt/" -- orchestration scripts sql bq Makefile requirements.txt dagster.yaml workspace.yaml \
  || echo "no identifiers in code and config"
```

**Expected:** `no identifiers in code and config`. Also confirm the BigQuery project is read from
`BQ_PROJECT`, never hardcoded:

```bash
git grep -n "BQ_PROJECT" -- scripts bq orchestration | head
```

**Expected:** references to the environment variable, no literal project ID.

### 5. Verify the publication and prove you changed nothing

```bash
grep -F "github.com/malikb0/beanstream-orchestrated-elt" README.md STATUS.md
git status --short
```

**Expected:** the public URL appears in both files, and `git status --short` shows at most
documentation edits from an in-progress docs pass — nothing you changed in this card, and no stray
generated files staged.

**Optional cloud leg.** Only if the `bq` CLI is authenticated and `BQ_PROJECT` is set, re-run the full
chain:

```bash
export BQ_PROJECT="<your-project-id>"
.venv/bin/dagster asset materialize -m orchestration.definitions --select "*"
```

**Expected:** all five assets materialize, the parity gate passes, and a new notification record is
written. If the cloud is unavailable, mark this leg **not re-run** and verify from the recorded
`07968490` evidence instead — do not report it as passed.

## 🏁 Definition of done

- [ ] `git rev-parse --short HEAD` reports `b4e600d` (or a documented later commit).
- [ ] `dagster definitions validate` exits 0 and lists all five assets.
- [ ] `make check` passes with the marts at `40/12/4/362/270 (688 total)`.
- [ ] The six KPIs recomputed from P02 equal `7261.50 / 99 / 448 / 73.35 / 0.1750 / 39`.
- [ ] `docs/parity-report.md` records the same KPIs and `PASS — 6/6 KPIs, 5/5 counts`.
- [ ] The recorded run `07968490` exists as a notification plus per-station logs.
- [ ] The schedule is `beanstream_daily`, `06:00 Asia/Karachi`, stopped by default.
- [ ] The publication URL appears in `README.md` and `STATUS.md`.
- [ ] The code/config scan reports no identifiers or absolute home paths.
- [ ] You state whether the cloud leg was re-run or verified from recorded evidence — and do not conflate the two.
- [ ] `git status --short` shows no change you made in this card.

## 🛑 Stop conditions

Stop and record the failure, do not patch the artifact, if:

- `make check` fails on the P02 container or the marts counts.
- Any KPI differs from `7261.50 / 99 / 448 / 73.35 / 0.1750 / 39`.
- `dagster definitions validate` exits non-zero or an asset is missing.
- The parity report or data dictionary contradicts the recomputed numbers.
- The recorded run `07968490` is missing, or its verdict disagrees with `STATUS.md`.
- The scan finds a credential, project ID, or absolute home path in tracked code/config.
- You are about to edit code, data, or a committed doc to make a check pass. That is not verification.
- You are about to report a cloud result you did not observe.

## 📬 Handoff

Post:

1. the verification table: one row per input-contract claim, with command, observed value, PASS/FAIL;
2. the output of `dagster definitions validate` and `make check`;
3. the recorded-run check (`ls` of the `07968490` notification and logs);
4. the code/config scan output;
5. one sentence stating whether the cloud leg was re-run live or verified from the recorded `07968490`
   evidence;
6. `git status --short`, proving you changed nothing.

## 🧭 After review

This is the final published gate. Once the verification record is green, the repository is done: the
build matches its evidence, and the next work is maintenance or a new project, not another build card.
See [`STATUS.md`](STATUS.md) for the authoritative live state and [`docs/README.md`](docs/README.md)
for the document map. The completed build history is in [`TASKS.md`](TASKS.md).
