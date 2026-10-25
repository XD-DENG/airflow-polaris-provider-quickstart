"""DAG that runs a Bash command supplied at manual trigger time."""

from __future__ import annotations

import json
from airflow.sdk import DAG


from airflow.providers.apache.polaris.operators.catalog import PolarisCreateCatalogOperator
from airflow.sdk import dag, Param

ROOT_CONN_ID = "polaris_quickstart_root"

with DAG(
    dag_id="create_catalog_on_request",
    description="Create a new catalog using the name provided in the manual/API trigger parameter",
    schedule=None,  # manual/CLI/API triggers only
    catchup=False,
    tags=["example", "bash", "manual"],
    render_template_as_native_obj=True,  # this line is important to ensure the parameter is rendered into a Dic (otherwise it will be a string)
    params={
        "catalog": Param(
            type="object",
            title="Details the catalog to create",
        )
    },
) as dag:
    create_catalog = PolarisCreateCatalogOperator(
        task_id="create_catalog",
        polaris_conn_id=ROOT_CONN_ID,
        catalog="{{ params.catalog }}"
    )