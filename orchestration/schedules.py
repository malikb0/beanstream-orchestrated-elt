"""Schedule definitions for the BeanStream ELT pipeline.

Task 8: one daily schedule runs the full five-asset job
(``beanstream_elt_job``) at 06:00 Asia/Karachi, per the run contract's
Schedule Intent section. It is local development only and STOPPED by
default: ``default_status`` below is explicit, nothing here starts the
schedule, and no daemon configuration enables it. Starting it is a
deliberate operator action, documented in docs/runbook.md
("Schedule pause/resume").
"""

from dagster import DefaultScheduleStatus, ScheduleDefinition

from .jobs import beanstream_elt_job

beanstream_daily_schedule = ScheduleDefinition(
    name="beanstream_daily",
    job=beanstream_elt_job,
    cron_schedule="0 6 * * *",
    execution_timezone="Asia/Karachi",
    default_status=DefaultScheduleStatus.STOPPED,
    description=(
        "Daily 06:00 Asia/Karachi run of the full five-asset chain "
        "(dbt_build -> export_marts -> bq_load -> parity_gate -> notify). "
        "Local development only; stopped by default - start it deliberately."
    ),
)

schedules: list = [beanstream_daily_schedule]