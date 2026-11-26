"""Dagster code location for the BeanStream orchestrated ELT pipeline.

Registers the five Task 2 assets, the asset job, and the resource config
contracts; the schedule list stays empty until Task 8.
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
