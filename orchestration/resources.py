"""Resource/config contracts for the BeanStream ELT pipeline.

These fields are config contracts only: non-secret defaults resolved at
run time. The BigQuery project is read from the environment variable
named by ``project_env_var``; live connection values are supplied by the
operator, never committed here.
"""

import os

from dagster import ConfigurableResource


class P02DbtResource(ConfigurableResource):
    """Config contract for the P02 (PostgreSQL + dbt) workspace."""

    container_name: str = "beanstream-dbt-postgres-1"
    # P02 checkout directory, resolved at run time. Empty means the
    # wrapper script (scripts/dbt_build.sh) applies its own default;
    # set this field or the P02_DIR environment variable to override.
    # Never a committed absolute path; no secrets.
    dbt_dir: str = ""
    # dbt executable, relative to the resolved P02 directory; the wrapper
    # runs <dbt_dir>/.venv/bin/dbt.
    dbt_executable: str = ".venv/bin/dbt"
    database: str = "warehouse"
    user: str = "learner"

    def resolve_dbt_dir(self) -> str | None:
        """Resolve the P02 checkout directory at run time.

        The ``P02_DIR`` environment variable wins, then the ``dbt_dir``
        config field. Returns None when neither is set, so the wrapper
        script can apply its own default instead of the asset hardcoding
        one.
        """
        env_dir = (os.environ.get("P02_DIR") or "").strip()
        if env_dir:
            return env_dir
        configured = (self.dbt_dir or "").strip()
        return configured or None


class BigQueryResource(ConfigurableResource):
    """Config contract for the P03 BigQuery destination."""

    project_env_var: str = "BQ_PROJECT"  # environment variable that carries the project at run time
    dataset: str = "beanstream_marts"
    location: str = "US"


class NotifierResource(ConfigurableResource):
    """Config contract for the local dry-run notifier (Task 8).

    Only ``local`` mode exists: the notify asset writes ONE record under
    ``output_dir`` (repo-relative) and never calls an external channel.
    No email, Slack, webhook, token, or project ID is required, read, or
    stored; the asset raises on any other mode.
    """

    mode: str = "local"
    output_dir: str = "data/notifications"
