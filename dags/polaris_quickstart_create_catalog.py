"""
Quickstart: create a catalog from a definition passed when the Dag is triggered.

Trigger it from the UI (Trigger, then fill in the catalog parameter), the REST API or the
CLI, with the catalog in Polaris's JSON shape, for example::

    airflow dags trigger polaris_quickstart_create_catalog --conf '{"catalog": {
        "type": "INTERNAL", "name": "team_catalog",
        "properties": {"default-base-location": "s3://team-bucket/team_catalog"},
        "storageConfigInfo": {"storageType": "S3", "allowedLocations": ["s3://team-bucket/team_catalog"],
            "endpoint": "http://localhost:9000", "endpointInternal": "http://rustfs:9000",
            "pathStyleAccess": true, "region": "us-west-2"}}}'

Polaris refuses a catalog whose locations overlap another catalog's, and quickstart_catalog
owns all of s3://bucket123, so use another bucket. Polaris does not check that the bucket exists
when it creates the catalog; RustFS only has bucket123, so writing tables to the new catalog
would need the bucket created first. Re-running with an existing name succeeds without changing
that catalog.
"""

from __future__ import annotations

from airflow.providers.apache.polaris.operators.catalog import PolarisCreateCatalogOperator
from airflow.sdk import DAG, Param

# Every Polaris task authenticates through this Airflow Connection, which holds Polaris's URL,
# the realm, and the root principal's client ID and secret. See it under Admin -> Connections in
# the Airflow UI; docker-compose.airflow.yml creates it when Airflow starts.
ROOT_CONN_ID = "polaris_quickstart_root"

with DAG(
    dag_id="polaris_quickstart_create_catalog",
    description="Create a catalog from the definition passed when the Dag is triggered",
    schedule=None,  # manual, CLI and API triggers only
    tags=["polaris", "quickstart"],
    # Render "{{ params.catalog }}" as a dict; by default templates render to strings.
    render_template_as_native_obj=True,
    params={
        "catalog": Param(
            type="object",
            title="Catalog to create",
            description="The catalog in Polaris's JSON shape; see the Dag's documentation for an example.",
        )
    },
    doc_md=__doc__,
):
    PolarisCreateCatalogOperator(
        task_id="create_catalog",
        polaris_conn_id=ROOT_CONN_ID,
        catalog="{{ params.catalog }}",
    )
