"""Dagster code location for the BeanStream orchestrated ELT pipeline.

Registers the five assets, the full-chain asset job, the daily schedule
(stopped by default; Task 8), and the resource config contracts
including the local dry-run notifier.
"""

from dagster import Definitions

from .assets import bq_load, dbt_build, export_marts, notify, parity_gate
from .jobs import beanstream_elt_job
from .resources import BigQueryResource, NotifierResource, P02DbtResource
from .schedules import schedules

defs = Definitions(
    assets=[dbt_build, export_marts, bq_load, parity_gate, notify],
    jobs=[beanstream_elt_job],
    resources={
        "p02": P02DbtResource(),
        "bigquery": BigQueryResource(),
        "notifier": NotifierResource(),
    },
    schedules=schedules,
)
