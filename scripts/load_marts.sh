#!/usr/bin/env bash
# BeanStream P04 load of the five exported marts into BigQuery (Task 5).
# Requires BQ_PROJECT to be set in the environment; never contains a
# literal project ID. Creates dataset beanstream_marts in US only if it
# is absent, and fails if it exists in a non-US location. Each mart is
# loaded with the explicit JSON schema from bq/schemas/, --replace (so a
# rerun overwrites instead of appending), --source_format=CSV, and
# --skip_leading_rows=1. Dimensions load first, the fact last.
# Prints "load OK: 5 tables loaded" on success; exits non-zero on any
# error so the Dagster asset can fail the run. The Dagster asset owns the
# row-count verification (it queries the loaded tables afterwards).
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
EXPORT_DIR="$REPO_ROOT/data/export"
SCHEMA_DIR="$REPO_ROOT/bq/schemas"
DATASET="beanstream_marts"

if [ -z "${BQ_PROJECT:-}" ]; then
    printf 'BQ_PROJECT is not set. Export the target BigQuery project id in your shell before running this script (it is never stored in a tracked file).\n' >&2
    exit 1
fi

if ! command -v bq >/dev/null 2>&1; then
    printf 'missing dependency: bq (BigQuery CLI) not on PATH\n' >&2
    exit 1
fi

for t in dim_customer dim_product dim_channel dim_date fct_sales; do
    if [ ! -f "$EXPORT_DIR/$t.csv" ]; then
        printf 'missing export: %s (run scripts/export_marts.sh first)\n' "$EXPORT_DIR/$t.csv" >&2
        exit 1
    fi
    if [ ! -f "$SCHEMA_DIR/$t.json" ]; then
        printf 'missing schema: %s\n' "$SCHEMA_DIR/$t.json" >&2
        exit 1
    fi
done

# Dataset handling: reuse only a US dataset; create it in US if absent;
# refuse anything else. Branch on the bq exit code (an absent dataset
# exits non-zero and prints a "Not found" notice on stdout, which is not
# JSON).
if dataset_json="$(bq --project_id="$BQ_PROJECT" show --format=prettyjson --dataset "$BQ_PROJECT:$DATASET" 2>/dev/null)"; then
    dataset_location="$(printf '%s' "$dataset_json" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("location",""))')"
    if [ "$dataset_location" != "US" ]; then
        printf 'dataset %s exists in location %r, refusing to load into a non-US dataset\n' "$DATASET" "$dataset_location" >&2
        exit 1
    fi
    printf 'dataset %s exists in US, reusing\n' "$DATASET"
else
    printf 'creating dataset %s in US\n' "$DATASET"
    bq --project_id="$BQ_PROJECT" mk --dataset --location=US "$BQ_PROJECT:$DATASET" >/dev/null
fi

# Dimensions first, fact last. --replace makes every load idempotent: a
# rerun overwrites the table instead of appending or colliding.
for t in dim_customer dim_product dim_channel dim_date fct_sales; do
    printf 'loading %s -> beanstream_marts.%s\n' "$t.csv" "$t"
    bq --project_id="$BQ_PROJECT" load \
        --replace \
        --source_format=CSV \
        --skip_leading_rows=1 \
        --schema="$SCHEMA_DIR/$t.json" \
        "$BQ_PROJECT:$DATASET.$t" \
        "$EXPORT_DIR/$t.csv"
done

printf 'load OK: 5 tables loaded\n'