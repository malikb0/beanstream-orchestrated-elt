"""Asset definitions for the BeanStream ELT pipeline.

Task 2 skeleton: the five asset keys, groups, dependency links, and
metadata are the contract pinned by docs/run-contract.md. The functions
are deliberately empty: they log and return without running any command.
Real behaviour arrives in Tasks 3-8.
"""

from dagster import asset

from .resources import BigQueryResource, NotifierResource, P02DbtResource

CONTRACT_DOC = "docs/run-contract.md"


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
    """Skeleton only: invoke the P02 dbt build command (Task 3)."""
    context.log.info("dbt_build: not implemented in Task 2 - skeleton; no command is run")
    return {"asset": "dbt_build", "implemented": False, "container": p02.container_name}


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
