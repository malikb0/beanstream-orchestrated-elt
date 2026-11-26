# Scripts — BeanStream Orchestrated ELT

This directory holds the P04 preflight helper and the command scripts the owner builds in the task ladder.

## 📌 Assumption

The P02 container `beanstream-dbt-postgres-1` is already running; start it from `~/projects/beanstream-dbt` with `make up`. Override the container name with `P02_CONTAINER`. Host `psql` is not required.

## 🧰 Scripts

| Script | Status | Purpose |
|---|---|---|
| `check_env.sh` | `ready` | Preflight: repo root, Python, Dagster import, P02 dbt, Docker, P02 container, mart row counts, BigQuery CLI. |
| `p02_psql.sh` | `ready` | Run SQL inside the running P02 container via `docker exec`. |
| `dbt_build.sh` | `pending — Task 3` | Owner-written wrapper for the P02 `dbt build` command. |
| `export_marts.sh` | `pending — Task 4` | Owner-written export of the five marts to CSV plus a checksum manifest. |
| `load_marts.sh` | `pending — Task 5` | Owner-written BigQuery dataset creation and typed table load. |
| `parity_gate.sh` | `pending — Task 6` | Owner-written six-KPI, five-count, orphan, and duplicate-key gate. |
| `notify.sh` | `pending — Task 8` | Owner-written local dry-run notification writer. |

The pending scripts do not exist yet. A "No such file or directory" error is expected until the matching task creates the file.

## 📏 Rules

- Read the project from `$BQ_PROJECT`; never hardcode a project ID or write credentials to the repository.
- Exit non-zero on failure so Dagster can stop the run and apply the retry policy.
- Print an `Expected` line for each check or result so a reader can spot a mismatch.
- Keep committed artifacts free of secrets, account details, and absolute local paths.
