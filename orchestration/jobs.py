"""Job definitions for the BeanStream ELT pipeline."""

from dagster import AssetSelection, define_asset_job

beanstream_elt_job = define_asset_job(
    name="beanstream_elt_job",
    selection=AssetSelection.keys(
        "dbt_build", "export_marts", "bq_load", "parity_gate", "notify"
    ),
    description=(
        "Full chain: dbt_build -> export_marts -> bq_load -> parity_gate -> notify."
    ),
)
