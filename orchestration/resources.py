"""Resource/config contracts for the BeanStream ELT pipeline.

These fields are config contracts only: non-secret defaults resolved at
run time. The BigQuery project is read from the environment variable
named by ``project_env_var``; live connection values are supplied by the
operator, never committed here.
"""

from dagster import ConfigurableResource


class P02DbtResource(ConfigurableResource):
    """Config contract for the P02 (PostgreSQL + dbt) workspace."""

    container_name: str = "beanstream-dbt-postgres-1"
    dbt_dir: str = "beanstream-dbt"  # P02 checkout directory name, resolved at run time
    database: str = "warehouse"
    user: str = "learner"


class BigQueryResource(ConfigurableResource):
    """Config contract for the P03 BigQuery destination."""

    project_env_var: str = "BQ_PROJECT"  # environment variable that carries the project at run time
    dataset: str = "beanstream_marts"
    location: str = "US"


class NotifierResource(ConfigurableResource):
    """Config contract for the local dry-run notifier (Task 8 fills behaviour)."""

    mode: str = "local"
    output_dir: str = "data/notifications"
