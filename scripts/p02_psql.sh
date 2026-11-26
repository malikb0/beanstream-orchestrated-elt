#!/usr/bin/env bash
# Dependency: the P02 container beanstream-dbt-postgres-1 must already be running.
# Start it from ~/projects/beanstream-dbt with `make up`; override with P02_CONTAINER.
set -euo pipefail

CONTAINER="${P02_CONTAINER:-beanstream-dbt-postgres-1}"
DB_USER="${PGUSER:-learner}"
DB_NAME="${PGDATABASE:-warehouse}"
DB_PASSWORD="${PGPASSWORD:-learner}"

if ! command -v docker >/dev/null 2>&1; then
    printf 'missing dependency: docker\n' >&2
    exit 1
fi

state="$(docker inspect -f '{{.State.Running}}' "$CONTAINER" 2>/dev/null || true)"
if [ "$state" != "true" ]; then
    printf 'P02 Postgres container %s is not running.\n' "$CONTAINER" >&2
    printf 'Start it from the P02/beanstream-dbt checkout: cd ~/projects/beanstream-dbt && make up\n' >&2
    printf 'Set P02_CONTAINER if your container has a different name.\n' >&2
    exit 1
fi

exec docker exec -i -e PGPASSWORD="$DB_PASSWORD" "$CONTAINER" \
    psql -X -U "$DB_USER" -d "$DB_NAME" -v ON_ERROR_STOP=1 "$@"
