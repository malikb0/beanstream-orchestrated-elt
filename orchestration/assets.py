"""Asset definitions for the BeanStream ELT pipeline.

Task 3: ``dbt_build`` runs the tested P02 ``dbt build`` command through
scripts/dbt_build.sh as a subprocess, streams its output to the Dagster
log and to a per-run file under data/runs/dbt_build/, records run
metadata (command, exit code, duration, check counts, log path), and
fails the run on a non-zero dbt exit.

Task 4: ``export_marts`` runs scripts/export_marts.sh the same way. The
script exports the five P02 marts to data/export/*.csv plus
data/export/manifest.json; the asset streams the output to its log,
parses the manifest on success, and records the export summary (time,
per-table rows, total bytes, row total, manifest path) as metadata.

Task 5: ``bq_load`` runs scripts/load_marts.sh the same way. The script
creates or reuses the US dataset beanstream_marts and loads the five
exported CSVs with explicit typed schemas and --replace; the asset then
queries the loaded tables for their counts, verifies the 40/12/4/362/270
contract (688 rows), and records the load summary (dataset, location,
per-table counts, row total, log path) as metadata.

Task 6: ``parity_gate`` runs scripts/parity_gate.sh the same way. The
script runs the six-KPI query (sql/kpi_parity.sql) plus five row-count
checks, four FK orphan checks, and five duplicate-PK checks against the
BigQuery copy, compares every result with the Task 4 baseline constants,
and exits non-zero on any mismatch; the asset streams the output to its
log, records the parity summary (KPI values, counts, orphan and
duplicate results, report path) as metadata, and fails the run on a
non-zero gate exit. A mismatch is never retried.

Task 7: ``dbt_build``, ``export_marts``, and ``bq_load`` carry a retry
policy (max 2 retries, 30-second delay) for transient command failures;
``parity_gate`` deliberately has none, because a mismatch is
deterministic and retrying only reproduces it. Each retried asset checks
the ``P04_FAIL_STAGE`` environment variable at the very top of its body
and raises a clear injected-failure error BEFORE any external command or
write, so a deliberate failure drill cannot leave a partial table,
half-written manifest, or stray notification behind. The hook and a real
drill are documented in docs/failure-drills.md.

Task 8: on success ``parity_gate`` also drops a machine-readable result
JSON under data/parity/ (gitignored) so the chain has exactly one
go/no-go decision whose outcome is handed downstream. ``notify`` replaces
the Task 2 skeleton: it runs only after parity_gate succeeds, reads that
result (counts, six-KPI summary, parity verdict) instead of recomputing
anything, and writes ONE local dry-run record to data/notifications/
(run_<run_id>.json, gitignored). A write failure fails notify (one
retry) and never changes the parity result. No external notification
channel and no credential exists anywhere in this repository.
"""

import csv
import io
import json
import os
import re
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

from dagster import RetryPolicy, asset

from .resources import BigQueryResource, NotifierResource, P02DbtResource

REPO_ROOT = Path(__file__).resolve().parent.parent
DBT_BUILD_SCRIPT = REPO_ROOT / "scripts" / "dbt_build.sh"
RUN_LOG_DIR = REPO_ROOT / "data" / "runs" / "dbt_build"
EXPORT_MARTS_SCRIPT = REPO_ROOT / "scripts" / "export_marts.sh"
EXPORT_DIR = REPO_ROOT / "data" / "export"
EXPORT_MANIFEST = EXPORT_DIR / "manifest.json"
EXPORT_RUN_LOG_DIR = REPO_ROOT / "data" / "runs" / "export_marts"
LOAD_MARTS_SCRIPT = REPO_ROOT / "scripts" / "load_marts.sh"
BQ_LOAD_RUN_LOG_DIR = REPO_ROOT / "data" / "runs" / "bq_load"
PARITY_GATE_SCRIPT = REPO_ROOT / "scripts" / "parity_gate.sh"
PARITY_RUN_LOG_DIR = REPO_ROOT / "data" / "runs" / "parity_gate"
PARITY_RESULT_DIR = REPO_ROOT / "data" / "parity"
CLOUD_KPIS_CSV = REPO_ROOT / "data" / "parity" / "cloud_kpis.csv"
PARITY_REPORT_DOC = "docs/parity-report.md"
CONTRACT_DOC = "docs/run-contract.md"
# The five chain assets in execution order (docs/run-contract.md).
ASSET_KEYS = ("dbt_build", "export_marts", "bq_load", "parity_gate", "notify")


def parity_result_path(run_id: str) -> Path:
    """Machine-readable parity_gate outcome for one run (gitignored).

    parity_gate writes this on success; notify reads it so the
    notification reports the gate's actual decision instead of
    recomputing anything.
    """
    return PARITY_RESULT_DIR / f"{run_id}.json"
# Cloud-side row-count contract for the five loaded tables (Task 5 gate).
EXPECTED_BQ_COUNTS = {
    "dim_customer": 40,
    "dim_product": 12,
    "dim_channel": 4,
    "dim_date": 362,
    "fct_sales": 270,
}

# Task 7 failure-injection hook (documented in docs/failure-drills.md):
# setting P04_FAIL_STAGE to one of these stage names makes that asset
# raise a clear injected-failure error at the very top of its body,
# BEFORE any external command or write. "notify" became a valid value in
# Task 8: the injection raises before the record write, so a failed
# notify drill leaves no stray notification behind.
FAIL_STAGE_ENV_VAR = "P04_FAIL_STAGE"
FAIL_STAGE_VALUES = ("dbt_build", "export_marts", "bq_load", "notify")

ANSI_RE = re.compile(r"\x1b\[[0-9;]*[a-zA-Z]")
# dbt-core >= 1.12 final stats line, e.g.:
# "Done. PASS=95 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=95"
DBT_STATS_RE = re.compile(
    r"Done\.\s+PASS=(?P<passed>\d+)\s+WARN=(?P<warn>\d+)\s+ERROR=(?P<error>\d+)"
    r"(?:\s+SKIP=(?P<skip>\d+))?(?:\s+NO-OP=(?P<noop>\d+))?"
    r"(?:\s+REUSED=(?P<reused>\d+))?\s+TOTAL=(?P<total>\d+)"
)
# Classic dbt summary line, e.g. "95 of 95 tests PASS"
CLASSIC_SUMMARY_RE = re.compile(r"(?P<passed>\d+)\s+of\s+(?P<total>\d+)\s+tests?\s+PASS")
# One per-metric line from scripts/parity_gate.sh, e.g.:
# "KPI revenue: cloud=7261.5 target=7261.50 PASS"
PARITY_CHECK_RE = re.compile(
    r"^(?P<kind>KPI|COUNT|ORPHAN|DUPPK)\s+(?P<name>\S+):\s+"
    r"cloud=(?P<cloud>\S+)\s+target=(?P<target>\S+)\s+(?P<verdict>PASS|FAIL)$"
)


def _parse_dbt_summary(output: str) -> dict:
    """Extract check counts from the dbt build output.

    Returns the parsed counts when a known summary line is found. When
    nothing matches, records ``summary_parsed=False`` plus the tail of
    the output so the run shows what was actually seen instead of
    fabricated numbers.
    """
    clean = ANSI_RE.sub("", output)
    match = DBT_STATS_RE.search(clean)
    if match:
        return {
            "checks_passed": int(match.group("passed")),
            "checks_warn": int(match.group("warn")),
            "checks_error": int(match.group("error")),
            "checks_total": int(match.group("total")),
            "summary_parsed": True,
        }
    match = CLASSIC_SUMMARY_RE.search(clean)
    if match:
        return {
            "checks_passed": int(match.group("passed")),
            "checks_total": int(match.group("total")),
            "summary_parsed": True,
        }
    tail = "\n".join(clean.splitlines()[-5:])
    return {
        "checks_passed": None,
        "checks_total": None,
        "summary_parsed": False,
        "summary_tail": tail or "<no output>",
    }


def _raise_injected_failure_if_requested(context, stage: str) -> None:
    """Task 7 failure-injection hook: raise BEFORE any external side effect.

    Called at the very top of each retried asset body. When the
    ``P04_FAIL_STAGE`` environment variable names this stage, log the
    injection and raise immediately, so no subprocess, table write,
    manifest, or notification can follow: a failed drill is guaranteed
    to leave no partial side effect behind.
    """
    fail_stage = os.environ.get(FAIL_STAGE_ENV_VAR, "").strip()
    if fail_stage != stage:
        return
    context.log.error(
        f"{stage}: INJECTED failure requested via {FAIL_STAGE_ENV_VAR}={stage} - "
        "aborting before the external command; no partial side effect is possible"
    )
    raise RuntimeError(
        f"Injected failure for stage '{stage}' ({FAIL_STAGE_ENV_VAR}) - "
        "aborting before external call"
    )


@asset(
    group_name="transform",
    retry_policy=RetryPolicy(max_retries=2, delay=30),
    metadata={
        "owner": "P04 pipeline owner (portfolio)",
        "predecessor": "P02 container beanstream-dbt-postgres-1 (dbt project)",
        "contract_doc": CONTRACT_DOC,
        "expected_output": "exit code 0 and dbt tests 95/95",
    },
)
def dbt_build(context, p02: P02DbtResource) -> dict:
    """Run the tested P02 ``dbt build`` via scripts/dbt_build.sh.

    Streams the command output to the Dagster log and to a per-run file
    under data/runs/dbt_build/, records run metadata, and raises on a
    non-zero dbt exit so the run fails instead of passing bad parts on.
    The P02 directory is resolved at run time (P02_DIR env var or the
    resource field); the wrapper script owns the default location.
    Task 7: transient failures are retried up to 2 times with a 30-second
    delay, and the P04_FAIL_STAGE hook can inject a failure here before
    the external call (docs/failure-drills.md).
    """
    _raise_injected_failure_if_requested(context, "dbt_build")

    if not DBT_BUILD_SCRIPT.is_file():
        raise RuntimeError(f"dbt_build wrapper script not found: {DBT_BUILD_SCRIPT}")

    p02_dir = p02.resolve_dbt_dir()
    script_rel = "scripts/dbt_build.sh"
    command = ["bash", script_rel]
    command_display = f"bash {script_rel}"
    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"
    cwd = REPO_ROOT
    if p02_dir:
        env["P02_DIR"] = p02_dir
        command_display = f"P02_DIR={p02_dir} {command_display}"
        candidate = Path(p02_dir).expanduser()
        if candidate.is_dir():
            cwd = candidate

    RUN_LOG_DIR.mkdir(parents=True, exist_ok=True)
    log_path = RUN_LOG_DIR / f"{context.run_id}.log"

    started = datetime.now(timezone.utc)
    t0 = time.monotonic()
    context.log.info(f"dbt_build: running {command_display} (cwd: {cwd})")

    proc = subprocess.Popen(
        command,
        cwd=str(cwd),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    lines: list[str] = []
    header = (
        f"command: {command_display}\n"
        f"cwd: {cwd}\n"
        f"run_id: {context.run_id}\n"
        f"started: {started.isoformat()}\n"
        f"dbt_executable: {p02.dbt_executable}\n"
        + "-" * 72
        + "\n"
    )
    with log_path.open("w", encoding="utf-8") as log_file:
        log_file.write(header)
        if proc.stdout is None:  # pragma: no cover - Popen guarantees a pipe here
            raise RuntimeError("dbt_build: failed to capture dbt output (no stdout pipe)")
        for line in proc.stdout:
            line = line.rstrip("\n")
            lines.append(line)
            log_file.write(line + "\n")
            context.log.info(line)
        exit_code = proc.wait()
    duration_seconds = round(time.monotonic() - t0, 3)
    ended = datetime.now(timezone.utc)
    output = "\n".join(lines)
    summary = _parse_dbt_summary(output)

    metadata = {
        "run_id": context.run_id,
        "asset_key": "dbt_build",
        "start_time": started.isoformat(),
        "end_time": ended.isoformat(),
        "command": command_display,
        "exit_code": exit_code,
        "duration_seconds": duration_seconds,
        "evidence_path": str(log_path.relative_to(REPO_ROOT)),
        "log_path": str(log_path),
        **summary,
    }
    context.add_asset_metadata(metadata)

    if exit_code != 0:
        tail = "\n".join(lines[-10:]) or "<no output>"
        context.log.error(
            f"dbt_build failed: command `{command_display}` exited with code {exit_code}; "
            f"see log {log_path}"
        )
        raise RuntimeError(
            f"dbt_build failed: command `{command_display}` exited with code {exit_code}. "
            f"Full output: {log_path}. Last lines:\n{tail}"
        )

    result = {
        "asset": "dbt_build",
        "run_id": context.run_id,
        "result": "pass",
        "exit_code": exit_code,
        "checks_passed": summary.get("checks_passed"),
        "checks_total": summary.get("checks_total"),
        "summary_parsed": summary.get("summary_parsed"),
        "log_path": str(log_path),
    }
    context.log.info(f"dbt_build: exit_code={exit_code} summary={summary}")
    return result


@asset(
    deps=[dbt_build],
    group_name="publish",
    retry_policy=RetryPolicy(max_retries=2, delay=30),
    metadata={
        "owner": "P04 pipeline owner (portfolio)",
        "predecessor": "dbt_build",
        "contract_doc": CONTRACT_DOC,
        "expected_output": "data/export/*.csv and data/export/manifest.json",
    },
)
def export_marts(context) -> dict:
    """Run scripts/export_marts.sh: five P02 marts to CSV plus manifest.

    Streams the command output to the Dagster log and to a per-run file
    under data/runs/export_marts/, then parses data/export/manifest.json
    and records the export summary (export time, per-table rows, total
    bytes, row total, manifest path) as metadata. Raises on a non-zero
    export exit - or on a manifest that disagrees with the 688-row
    contract - so the run fails instead of passing bad parts to bq_load.
    No BigQuery, load, or parity call happens here. Task 7: transient
    failures are retried up to 2 times with a 30-second delay, and the
    P04_FAIL_STAGE hook can inject a failure here before the external
    call (docs/failure-drills.md).
    """
    _raise_injected_failure_if_requested(context, "export_marts")

    if not EXPORT_MARTS_SCRIPT.is_file():
        raise RuntimeError(f"export_marts wrapper script not found: {EXPORT_MARTS_SCRIPT}")

    script_rel = "scripts/export_marts.sh"
    command = ["bash", script_rel]
    command_display = f"bash {script_rel}"
    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"
    cwd = REPO_ROOT

    EXPORT_RUN_LOG_DIR.mkdir(parents=True, exist_ok=True)
    log_path = EXPORT_RUN_LOG_DIR / f"{context.run_id}.log"

    started = datetime.now(timezone.utc)
    t0 = time.monotonic()
    context.log.info(f"export_marts: running {command_display} (cwd: {cwd})")

    proc = subprocess.Popen(
        command,
        cwd=str(cwd),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    lines: list[str] = []
    header = (
        f"command: {command_display}\n"
        f"cwd: {cwd}\n"
        f"run_id: {context.run_id}\n"
        f"started: {started.isoformat()}\n"
        + "-" * 72
        + "\n"
    )
    with log_path.open("w", encoding="utf-8") as log_file:
        log_file.write(header)
        if proc.stdout is None:  # pragma: no cover - Popen guarantees a pipe here
            raise RuntimeError("export_marts: failed to capture export output (no stdout pipe)")
        for line in proc.stdout:
            line = line.rstrip("\n")
            lines.append(line)
            log_file.write(line + "\n")
            context.log.info(line)
        exit_code = proc.wait()
    duration_seconds = round(time.monotonic() - t0, 3)
    ended = datetime.now(timezone.utc)

    if exit_code != 0:
        tail = "\n".join(lines[-10:]) or "<no output>"
        context.log.error(
            f"export_marts failed: command `{command_display}` exited with code {exit_code}; "
            f"see log {log_path}"
        )
        raise RuntimeError(
            f"export_marts failed: command `{command_display}` exited with code {exit_code}. "
            f"Full output: {log_path}. Last lines:\n{tail}"
        )

    # Export command succeeded; the manifest is the handoff contract, so a
    # missing or malformed manifest fails the asset rather than passing.
    try:
        manifest = json.loads(EXPORT_MANIFEST.read_text(encoding="utf-8"))
        tables = manifest["tables"]
        per_table_rows = {name: entry["rows"] for name, entry in sorted(tables.items())}
        total_rows = sum(entry["rows"] for entry in tables.values())
        total_bytes = sum(entry["bytes"] for entry in tables.values())
    except (OSError, KeyError, TypeError, ValueError) as exc:
        raise RuntimeError(
            f"export_marts: command exited 0 but the manifest at {EXPORT_MANIFEST} "
            f"is unreadable or malformed: {exc}. Log: {log_path}"
        ) from exc

    if len(tables) != 5 or total_rows != 688:
        raise RuntimeError(
            f"export_marts: manifest contract violated: {len(tables)} tables and "
            f"{total_rows} rows (expected 5 tables, 688 rows). Manifest: {EXPORT_MANIFEST}. "
            f"Log: {log_path}"
        )

    export_ok_line = next(
        (line for line in reversed(lines) if line.startswith("export OK")), "<missing>"
    )
    metadata = {
        "run_id": context.run_id,
        "asset_key": "export_marts",
        "start_time": started.isoformat(),
        "end_time": ended.isoformat(),
        "command": command_display,
        "exit_code": exit_code,
        "duration_seconds": duration_seconds,
        "source": manifest.get("source"),
        "exported_at_utc": manifest.get("exported_at_utc"),
        "tables_exported": len(tables),
        "rows_per_table": per_table_rows,
        "rows_total": total_rows,
        "bytes_total": total_bytes,
        "manifest_path": str(EXPORT_MANIFEST.relative_to(REPO_ROOT)),
        "export_ok_line": export_ok_line,
        "evidence_path": str(log_path.relative_to(REPO_ROOT)),
        "log_path": str(log_path),
    }
    context.add_asset_metadata(metadata)

    result = {
        "asset": "export_marts",
        "run_id": context.run_id,
        "result": "pass",
        "exit_code": exit_code,
        "tables_exported": len(tables),
        "rows_total": total_rows,
        "bytes_total": total_bytes,
        "manifest_path": metadata["manifest_path"],
        "log_path": str(log_path),
    }
    context.log.info(
        f"export_marts: exit_code=0 rows_total={total_rows} tables={len(tables)} "
        f"bytes_total={total_bytes} manifest={metadata['manifest_path']}"
    )
    return result


@asset(
    deps=[export_marts],
    group_name="cloud",
    retry_policy=RetryPolicy(max_retries=2, delay=30),
    metadata={
        "owner": "P04 pipeline owner (portfolio)",
        "predecessor": "export_marts",
        "contract_doc": CONTRACT_DOC,
        "expected_output": "five BigQuery tables in dataset beanstream_marts (US)",
    },
)
def bq_load(context, bigquery: BigQueryResource) -> dict:
    """Run scripts/load_marts.sh: five exported marts into BigQuery.

    Streams the command output to the Dagster log and to a per-run file
    under data/runs/bq_load/, then queries the loaded tables for their
    row counts and records the load summary (dataset, location, per-table
    counts, row total, log path) as metadata. Raises if the project env
    var is unset, the load script exits non-zero, or the cloud counts do
    not match the 40/12/4/362/270 (688) contract - so the run fails
    instead of passing a mistyped or partial load to parity_gate. No
    parity or KPI logic happens here. Task 7: transient failures are
    retried up to 2 times with a 30-second delay, and the P04_FAIL_STAGE
    hook can inject a failure here before the external call
    (docs/failure-drills.md).
    """
    _raise_injected_failure_if_requested(context, "bq_load")

    project_env_var = bigquery.project_env_var
    bq_project = os.environ.get(project_env_var, "").strip()
    if not bq_project:
        raise RuntimeError(
            f"bq_load: environment variable {project_env_var} is not set. Export the "
            f"target BigQuery project id before running this asset (it is never stored "
            f"in a tracked file)."
        )

    if not LOAD_MARTS_SCRIPT.is_file():
        raise RuntimeError(f"bq_load wrapper script not found: {LOAD_MARTS_SCRIPT}")

    script_rel = "scripts/load_marts.sh"
    command = ["bash", script_rel]
    command_display = f"bash {script_rel}"
    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"
    cwd = REPO_ROOT

    BQ_LOAD_RUN_LOG_DIR.mkdir(parents=True, exist_ok=True)
    log_path = BQ_LOAD_RUN_LOG_DIR / f"{context.run_id}.log"

    started = datetime.now(timezone.utc)
    t0 = time.monotonic()
    context.log.info(f"bq_load: running {command_display} (cwd: {cwd})")

    proc = subprocess.Popen(
        command,
        cwd=str(cwd),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    lines: list[str] = []
    header = (
        f"command: {command_display}\n"
        f"cwd: {cwd}\n"
        f"run_id: {context.run_id}\n"
        f"started: {started.isoformat()}\n"
        f"dataset: {bigquery.dataset}\n"
        f"location: {bigquery.location}\n"
        + "-" * 72
        + "\n"
    )
    with log_path.open("w", encoding="utf-8") as log_file:
        log_file.write(header)
        if proc.stdout is None:  # pragma: no cover - Popen guarantees a pipe here
            raise RuntimeError("bq_load: failed to capture load output (no stdout pipe)")
        for line in proc.stdout:
            line = line.rstrip("\n")
            lines.append(line)
            log_file.write(line + "\n")
            context.log.info(line)
        exit_code = proc.wait()
    duration_seconds = round(time.monotonic() - t0, 3)
    ended = datetime.now(timezone.utc)

    if exit_code != 0:
        tail = "\n".join(lines[-10:]) or "<no output>"
        context.log.error(
            f"bq_load failed: command `{command_display}` exited with code {exit_code}; "
            f"see log {log_path}"
        )
        raise RuntimeError(
            f"bq_load failed: command `{command_display}` exited with code {exit_code}. "
            f"Full output: {log_path}. Last lines:\n{tail}"
        )

    # Load command succeeded; the cloud tables are the source of truth for
    # the counts, so query them rather than trusting the local manifest.
    counts, count_output = _query_bq_counts(context, bigquery, bq_project)
    rows_total = sum(counts.values())

    if counts != EXPECTED_BQ_COUNTS or rows_total != 688:
        raise RuntimeError(
            f"bq_load: cloud row-count contract violated: {counts} (total {rows_total}); "
            f"expected {EXPECTED_BQ_COUNTS} (total 688). Log: {log_path}. "
            f"Count output:\n{count_output}"
        )

    load_ok_line = next(
        (line for line in reversed(lines) if line.startswith("load OK")), "<missing>"
    )
    metadata = {
        "run_id": context.run_id,
        "asset_key": "bq_load",
        "start_time": started.isoformat(),
        "end_time": ended.isoformat(),
        "command": command_display,
        "exit_code": exit_code,
        "duration_seconds": duration_seconds,
        "dataset": bigquery.dataset,
        "location": bigquery.location,
        "rows_per_table": counts,
        "rows_total": rows_total,
        "load_ok_line": load_ok_line,
        "evidence_path": str(log_path.relative_to(REPO_ROOT)),
        "log_path": str(log_path),
    }
    context.add_asset_metadata(metadata)

    result = {
        "asset": "bq_load",
        "run_id": context.run_id,
        "result": "pass",
        "exit_code": exit_code,
        "dataset": bigquery.dataset,
        "location": bigquery.location,
        "rows_per_table": counts,
        "rows_total": rows_total,
        "log_path": str(log_path),
    }
    context.log.info(
        f"bq_load: exit_code=0 dataset={bigquery.dataset} location={bigquery.location} "
        f"rows_total={rows_total} counts={counts}"
    )
    return result


def _query_bq_counts(context, bigquery: BigQueryResource, bq_project: str) -> tuple[dict, str]:
    """Query the loaded BigQuery tables for their row counts.

    Returns ``(counts, raw_output)`` where ``counts`` maps table name to
    row count. The project id is passed to the bq CLI only; it is never
    written to the log or metadata. Raises if the query fails or the
    output cannot be parsed.
    """
    dataset = bigquery.dataset
    union_parts = []
    for index, table in enumerate(sorted(EXPECTED_BQ_COUNTS)):
        keyword = "SELECT" if index == 0 else "UNION ALL SELECT"
        if index == 0:
            union_parts.append(
                f"SELECT '{table}' AS table_name, COUNT(*) AS row_count "
                f"FROM `{bq_project}.{dataset}.{table}`"
            )
        else:
            union_parts.append(
                f"{keyword} '{table}', COUNT(*) FROM `{bq_project}.{dataset}.{table}`"
            )
    sql = "\n".join(union_parts) + "\nORDER BY table_name"

    command = [
        "bq",
        f"--project_id={bq_project}",
        "query",
        "--use_legacy_sql=false",
        "--format=csv",
        sql,
    ]
    context.log.info("bq_load: querying loaded table counts from BigQuery")
    try:
        completed = subprocess.run(
            command,
            cwd=str(REPO_ROOT),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=120,
        )
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError("bq_load: BigQuery count query timed out after 120s") from exc

    output = completed.stdout or ""
    if completed.returncode != 0:
        raise RuntimeError(
            f"bq_load: BigQuery count query failed (exit {completed.returncode}). "
            f"Output:\n{output}"
        )

    counts: dict[str, int] = {}
    reader = csv.reader(io.StringIO(output))
    for row in reader:
        if len(row) != 2:
            continue
        name, value = row[0].strip(), row[1].strip()
        if name == "table_name" or not name:  # skip the CSV header
            continue
        try:
            counts[name] = int(value)
        except ValueError:
            raise RuntimeError(f"bq_load: could not parse count row {row!r} from {output!r}")
    if not counts:
        raise RuntimeError(f"bq_load: count query returned no rows. Output:\n{output}")
    return counts, output


@asset(
    deps=[bq_load],
    group_name="quality",
    metadata={
        "owner": "P04 pipeline owner (portfolio)",
        "predecessor": "bq_load",
        "contract_doc": CONTRACT_DOC,
        "expected_output": "docs/parity-report.md, data/parity/cloud_kpis.csv, exit code 0",
    },
)
def parity_gate(context, bigquery: BigQueryResource) -> dict:
    """Run scripts/parity_gate.sh: the hard parity gate (Task 6).

    Streams the command output to the Dagster log and to a per-run file
    under data/runs/parity_gate/, parses the per-metric PASS/FAIL lines,
    and records the parity summary (six KPI values, five counts, four
    FK orphan checks, five duplicate-PK checks, report path) as
    metadata. Raises if the project env var is unset, the gate script
    exits non-zero, or a zero exit did not carry the full 6+5+4+5 check
    set - a mismatch or a skipped check fails the run, and the gate is
    never retried, because retrying a wrong number only reproduces it.
    Task 8: on success the gate also writes a machine-readable result
    JSON to data/parity/<run_id>.json (gitignored) so notify can report
    the gate's actual outcome instead of recomputing it.
    """
    project_env_var = bigquery.project_env_var
    bq_project = os.environ.get(project_env_var, "").strip()
    if not bq_project:
        raise RuntimeError(
            f"parity_gate: environment variable {project_env_var} is not set. Export the "
            f"target BigQuery project id before running this asset (it is never stored "
            f"in a tracked file)."
        )

    if not PARITY_GATE_SCRIPT.is_file():
        raise RuntimeError(f"parity_gate wrapper script not found: {PARITY_GATE_SCRIPT}")

    script_rel = "scripts/parity_gate.sh"
    command = ["bash", script_rel]
    command_display = f"bash {script_rel}"
    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"
    cwd = REPO_ROOT

    PARITY_RUN_LOG_DIR.mkdir(parents=True, exist_ok=True)
    log_path = PARITY_RUN_LOG_DIR / f"{context.run_id}.log"

    started = datetime.now(timezone.utc)
    t0 = time.monotonic()
    context.log.info(f"parity_gate: running {command_display} (cwd: {cwd})")

    proc = subprocess.Popen(
        command,
        cwd=str(cwd),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    lines: list[str] = []
    header = (
        f"command: {command_display}\n"
        f"cwd: {cwd}\n"
        f"run_id: {context.run_id}\n"
        f"started: {started.isoformat()}\n"
        + "-" * 72
        + "\n"
    )
    with log_path.open("w", encoding="utf-8") as log_file:
        log_file.write(header)
        if proc.stdout is None:  # pragma: no cover - Popen guarantees a pipe here
            raise RuntimeError("parity_gate: failed to capture gate output (no stdout pipe)")
        for line in proc.stdout:
            line = line.rstrip("\n")
            lines.append(line)
            log_file.write(line + "\n")
            context.log.info(line)
        exit_code = proc.wait()
    duration_seconds = round(time.monotonic() - t0, 3)
    ended = datetime.now(timezone.utc)

    if exit_code != 0:
        tail = "\n".join(lines[-10:]) or "<no output>"
        context.log.error(
            f"parity_gate failed: command `{command_display}` exited with code {exit_code}; "
            f"see log {log_path}"
        )
        raise RuntimeError(
            f"parity_gate failed: command `{command_display}` exited with code {exit_code}. "
            f"Full output: {log_path}. Last lines:\n{tail}"
        )

    checks: dict[str, dict[str, dict]] = {"KPI": {}, "COUNT": {}, "ORPHAN": {}, "DUPPK": {}}
    for line in lines:
        match = PARITY_CHECK_RE.match(line)
        if match:
            checks[match.group("kind")][match.group("name")] = {
                "cloud": match.group("cloud"),
                "target": match.group("target"),
                "verdict": match.group("verdict"),
            }

    # A zero exit must carry the full check set, every verdict PASS: a
    # gate that silently skipped checks or compared zero rows is exactly
    # what this asset exists to prevent.
    expected_checks = {"KPI": 6, "COUNT": 5, "ORPHAN": 4, "DUPPK": 5}
    for kind, expected in expected_checks.items():
        if len(checks[kind]) != expected or any(
            result["verdict"] != "PASS" for result in checks[kind].values()
        ):
            raise RuntimeError(
                f"parity_gate: gate exited 0 but the check set is incomplete or not all "
                f"PASS ({kind}: {len(checks[kind])}/{expected} parsed). Log: {log_path}"
            )

    parity_ok_line = next(
        (line for line in reversed(lines) if line.startswith("parity OK")), "<missing>"
    )
    metadata = {
        "run_id": context.run_id,
        "asset_key": "parity_gate",
        "start_time": started.isoformat(),
        "end_time": ended.isoformat(),
        "command": command_display,
        "exit_code": exit_code,
        "duration_seconds": duration_seconds,
        "kpi_summary": checks["KPI"],
        "kpi_passed": f"{sum(1 for r in checks['KPI'].values() if r['verdict'] == 'PASS')}/6",
        "count_summary": checks["COUNT"],
        "counts_passed": f"{sum(1 for r in checks['COUNT'].values() if r['verdict'] == 'PASS')}/5",
        "orphan_checks": checks["ORPHAN"],
        "duplicate_pk_checks": checks["DUPPK"],
        "parity_ok_line": parity_ok_line,
        "report_path": PARITY_REPORT_DOC,
        "cloud_kpis_path": str(CLOUD_KPIS_CSV.relative_to(REPO_ROOT)),
        "evidence_path": str(log_path.relative_to(REPO_ROOT)),
        "log_path": str(log_path),
    }
    context.add_asset_metadata(metadata)

    # Task 8: hand the gate's actual outcome to notify as a machine-readable
    # result file (gitignored), so the chain has exactly one go/no-go
    # decision and the notification reports it instead of recomputing it.
    # A failure to write the handoff fails the gate: notify would otherwise
    # fail downstream with a less precise error.
    PARITY_RESULT_DIR.mkdir(parents=True, exist_ok=True)
    result_path = parity_result_path(context.run_id)
    parity_handoff = {
        "asset": "parity_gate",
        "run_id": context.run_id,
        "result": "pass",
        "exit_code": exit_code,
        "start_time": started.isoformat(),
        "end_time": ended.isoformat(),
        "duration_seconds": duration_seconds,
        "parity_ok_line": parity_ok_line,
        "kpi_passed": metadata["kpi_passed"],
        "counts_passed": metadata["counts_passed"],
        "counts": {table: int(checks["COUNT"][table]["cloud"]) for table in sorted(checks["COUNT"])},
        "kpi_summary": checks["KPI"],
        "orphan_check_count": len(checks["ORPHAN"]),
        "duplicate_pk_check_count": len(checks["DUPPK"]),
        "report_path": PARITY_REPORT_DOC,
    }
    try:
        result_path.write_text(
            json.dumps(parity_handoff, indent=2) + "\n", encoding="utf-8"
        )
    except OSError as exc:
        raise RuntimeError(
            f"parity_gate: all checks passed but the machine-readable result file could "
            f"not be written to {result_path}: {exc}. notify reads this file, so the "
            f"chain handoff is broken. Log: {log_path}"
        ) from exc

    result = {
        "asset": "parity_gate",
        "run_id": context.run_id,
        "result": "pass",
        "exit_code": exit_code,
        "kpi_passed": metadata["kpi_passed"],
        "counts_passed": metadata["counts_passed"],
        "orphan_checks": len(checks["ORPHAN"]),
        "duplicate_pk_checks": len(checks["DUPPK"]),
        "report_path": PARITY_REPORT_DOC,
        "log_path": str(log_path),
        "result_path": str(result_path.relative_to(REPO_ROOT)),
    }
    context.log.info(
        f"parity_gate: exit_code=0 kpi_passed={metadata['kpi_passed']} "
        f"counts_passed={metadata['counts_passed']} "
        f"orphans={len(checks['ORPHAN'])} duplicate_pks={len(checks['DUPPK'])} "
        f"report={PARITY_REPORT_DOC}"
    )
    return result


@asset(
    deps=[parity_gate],
    group_name="ops",
    retry_policy=RetryPolicy(max_retries=1, delay=5),
    metadata={
        "owner": "P04 pipeline owner (portfolio)",
        "predecessor": "parity_gate",
        "contract_doc": CONTRACT_DOC,
        "expected_output": "data/notifications/run_<run_id>.json (local dry-run record)",
    },
)
def notify(context, notifier: NotifierResource) -> dict:
    """Write ONE local dry-run record for a successful run (Task 8).

    Runs only after parity_gate succeeds, so a parity or load failure
    stops the chain and no notification is ever written for a run that
    did not earn one. It reads the run context and the parity gate's
    recorded outcome (data/parity/<run_id>.json: counts, six-KPI
    summary, verdict) instead of recomputing anything - the chain has
    exactly one go/no-go decision - and writes a single record to
    data/notifications/run_<run_id>.json containing the run ID, asset
    keys, start/end times, overall status, the five counts, the six-KPI
    summary, and the parity result, marked ``dry-run``. No external
    channel exists: no email, Slack, webhook, token, or project ID is
    read, stored, or sent. A write failure fails notify (one retry per
    the run contract) and never changes the parity result. The
    P04_FAIL_STAGE hook can inject a failure here before the write.
    """
    _raise_injected_failure_if_requested(context, "notify")

    if notifier.mode != "local":
        raise RuntimeError(
            f"notify: only 'local' mode is supported (got {notifier.mode!r}); no external "
            "notification channel (email, Slack, webhook) is configured in this repository."
        )

    started = datetime.now(timezone.utc)
    context.log.info("notify: composing the local dry-run record")

    # The parity gate's recorded outcome is the single source of truth for
    # this record. notify runs only after parity_gate succeeds, so a
    # missing or non-pass result means the handoff is broken - fail loudly
    # rather than notify about a run that did not pass the gate.
    result_path = parity_result_path(context.run_id)
    try:
        parity = json.loads(result_path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise RuntimeError(
            f"notify: parity result file {result_path} not found for run {context.run_id}. "
            "notify runs only after parity_gate succeeds; a missing result file means the "
            "gate did not record an outcome for this run."
        ) from exc
    except (OSError, ValueError) as exc:
        raise RuntimeError(
            f"notify: parity result file {result_path} is unreadable or malformed: {exc}"
        ) from exc

    if parity.get("result") != "pass":
        raise RuntimeError(
            f"notify: parity result for run {context.run_id} is not a pass "
            f"({parity.get('result')!r}); a notification may only report a run that "
            "passed the parity gate."
        )

    kpi_summary = {
        name: {"target": entry["target"], "actual": entry["cloud"], "verdict": entry["verdict"]}
        for name, entry in parity["kpi_summary"].items()
    }

    ended = datetime.now(timezone.utc)
    # notify only ever runs after the whole chain succeeded, so every
    # upstream entry is a real success; attempt counts come from the run's
    # event log rather than being assumed. If the event log cannot be read,
    # attempt_count is recorded as null instead of failing the notification.
    step_stats: dict = {}
    try:
        for step_stat in context.instance.event_log_storage.get_step_stats_for_run(
            context.run_id
        ):
            step_stats[step_stat.step_key] = step_stat
    except Exception as exc:  # best-effort metadata only; never blocks the record
        context.log.warning(f"notify: could not read step stats from the event log: {exc}")
    asset_summary = [
        {
            "key": key,
            "status": "succeeded",
            "attempt_count": getattr(step_stats.get(key), "attempts", None),
        }
        for key in ASSET_KEYS
    ]

    record = {
        "mode": "dry-run",
        "run_id": context.run_id,
        "job_name": context.job_name,
        # The run contract's status enum (success, retry_exhausted,
        # parity_mismatch) collapses to "success" here by construction:
        # a failed or mismatched run never reaches notify.
        "status": "success",
        "asset_keys": list(ASSET_KEYS),
        "asset_summary": asset_summary,
        "start_time": started.isoformat(),
        "end_time": ended.isoformat(),
        "counts": parity["counts"],
        "kpi_summary": kpi_summary,
        "parity_result": "passed",
        "parity_ok_line": parity.get("parity_ok_line"),
        "parity_gate": {
            "start_time": parity.get("start_time"),
            "end_time": parity.get("end_time"),
            "kpi_passed": parity.get("kpi_passed"),
            "counts_passed": parity.get("counts_passed"),
            "orphan_checks": parity.get("orphan_check_count"),
            "duplicate_pk_checks": parity.get("duplicate_pk_check_count"),
            "report_path": parity.get("report_path"),
        },
        "note": (
            "Local dry-run record: no email, Slack, webhook, or other external channel "
            "is configured and no credential is stored. The parity gate is the single "
            "go/no-go decision for the chain; this record reports its outcome rather "
            "than recomputing it."
        ),
    }

    output_dir = Path(notifier.output_dir)
    if not output_dir.is_absolute():
        output_dir = REPO_ROOT / output_dir
    record_path = output_dir / f"run_{context.run_id}.json"
    try:
        output_dir.mkdir(parents=True, exist_ok=True)
        record_path.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    except OSError as exc:
        raise RuntimeError(
            f"notify: failed to write the local dry-run record to {record_path}: {exc}. "
            "The parity result is unchanged; only the notification record write failed."
        ) from exc

    relative_record_path = str(record_path.relative_to(REPO_ROOT))
    metadata = {
        "run_id": context.run_id,
        "asset_key": "notify",
        "start_time": started.isoformat(),
        "end_time": ended.isoformat(),
        "exit_code": None,  # non-command asset (run contract: exit_code is null for notify)
        "mode": "dry-run",
        "parity_result": "passed",
        "counts": record["counts"],
        "kpi_passed": parity.get("kpi_passed"),
        "counts_passed": parity.get("counts_passed"),
        "record_path": relative_record_path,
        "evidence_path": relative_record_path,
    }
    context.add_asset_metadata(metadata)

    result = {
        "asset": "notify",
        "run_id": context.run_id,
        "result": "pass",
        "mode": "dry-run",
        "record_path": relative_record_path,
        "parity_result": "passed",
    }
    context.log.info(
        f"notify: wrote local dry-run record {relative_record_path} for run {context.run_id} "
        f"(counts={record['counts']}, parity_result=passed, mode=dry-run)"
    )
    return result
