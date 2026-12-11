"""Asset definitions for the BeanStream ELT pipeline.

Task 3: ``dbt_build`` runs the tested P02 ``dbt build`` command through
scripts/dbt_build.sh as a subprocess, streams its output to the Dagster
log and to a per-run file under data/runs/dbt_build/, records run
metadata (command, exit code, duration, check counts, log path), and
fails the run on a non-zero dbt exit. The remaining four assets are
still Task 2 skeletons: they log and return without running any command.
Real behaviour arrives in Tasks 4-8.
"""

import os
import re
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

from dagster import asset

from .resources import BigQueryResource, NotifierResource, P02DbtResource

REPO_ROOT = Path(__file__).resolve().parent.parent
DBT_BUILD_SCRIPT = REPO_ROOT / "scripts" / "dbt_build.sh"
RUN_LOG_DIR = REPO_ROOT / "data" / "runs" / "dbt_build"
CONTRACT_DOC = "docs/run-contract.md"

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


@asset(
    group_name="transform",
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
    """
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
    metadata={
        "owner": "P04 pipeline owner (portfolio)",
        "predecessor": "dbt_build",
        "contract_doc": CONTRACT_DOC,
        "expected_output": "data/export/*.csv and data/export/manifest.json",
    },
)
def export_marts(context) -> dict:
    """Skeleton only: export the five marts to CSV (Task 4)."""
    context.log.info("export_marts: not implemented in Task 2 - skeleton; no command is run")
    return {"asset": "export_marts", "implemented": False}


@asset(
    deps=[export_marts],
    group_name="cloud",
    metadata={
        "owner": "P04 pipeline owner (portfolio)",
        "predecessor": "export_marts",
        "contract_doc": CONTRACT_DOC,
        "expected_output": "five BigQuery tables in dataset beanstream_marts (US)",
    },
)
def bq_load(context, bigquery: BigQueryResource) -> dict:
    """Skeleton only: load the CSVs into BigQuery via the bq CLI (Task 5)."""
    context.log.info("bq_load: not implemented in Task 2 - skeleton; no command is run")
    return {"asset": "bq_load", "implemented": False, "dataset": bigquery.dataset}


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
def parity_gate(context) -> dict:
    """Skeleton only: verify counts and KPIs against BigQuery (Task 6-7)."""
    context.log.info("parity_gate: not implemented in Task 2 - skeleton; no command is run")
    return {"asset": "parity_gate", "implemented": False}


@asset(
    deps=[parity_gate],
    group_name="ops",
    metadata={
        "owner": "P04 pipeline owner (portfolio)",
        "predecessor": "parity_gate",
        "contract_doc": CONTRACT_DOC,
        "expected_output": "data/notifications/run_<run_id>.json (local dry-run record)",
    },
)
def notify(context, notifier: NotifierResource) -> dict:
    """Skeleton only: write the local dry-run notification record (Task 8)."""
    context.log.info("notify: not implemented in Task 2 - skeleton; no command is run")
    return {"asset": "notify", "implemented": False, "mode": notifier.mode}
