# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""
Quickstart: manage namespaces and tables in Polaris with operators.

Everything runs in ``quickstart_catalog`` as ``root``:

1. create namespaces ``inventory`` and ``inventory_archive``, and update the properties of the
   first (one property set, one removed);
2. create table ``inventory.stock``, partitioned by day and sorted by SKU;
3. rename it to ``inventory_archive.stock_2026``;
4. drop it *without* purging: its data and metadata files stay in storage...
5. ...so it can be registered again, as ``inventory.stock``, from its metadata file;
6. set table properties (snapshot retention) on the registered table;
7. drop the now empty ``inventory_archive`` namespace and log the final state.

Every run ends in the same state, so the Dag can be re-run. Open the task logs and XComs to see
what each step returned.
"""

from __future__ import annotations

import os

from airflow.providers.apache.polaris.hooks.polaris import PolarisCatalogHook
from airflow.providers.apache.polaris.operators.namespace import (
    PolarisCreateNamespaceOperator,
    PolarisDropNamespaceOperator,
    PolarisUpdateNamespacePropertiesOperator,
)
from airflow.providers.apache.polaris.operators.table import (
    PolarisCreateTableOperator,
    PolarisDropTableOperator,
    PolarisRegisterTableOperator,
    PolarisRenameTableOperator,
    PolarisUpdateTablePropertiesOperator,
)
from airflow.sdk import dag, task

CATALOG = os.environ.get("POLARIS_QUICKSTART_CATALOG", "quickstart_catalog")

# Every Polaris task authenticates through this Airflow Connection, which holds Polaris's URL,
# the realm, and the root principal's client ID and secret. See it under Admin -> Connections in
# the Airflow UI; docker-compose.airflow.yml creates it when Airflow starts.
ROOT_CONN_ID = "polaris_quickstart_root"

# Table definitions use the JSON shapes of the Iceberg REST specification.
STOCK_SCHEMA = {
    "type": "struct",
    "fields": [
        {"id": 1, "name": "sku", "type": "string", "required": True},
        {"id": 2, "name": "warehouse", "type": "string", "required": False},
        {"id": 3, "name": "quantity", "type": "int", "required": False},
        {"id": 4, "name": "updated_at", "type": "timestamptz", "required": False},
    ],
}


@dag(schedule=None, tags=["polaris", "quickstart"], doc_md=__doc__)
def polaris_quickstart_tables():
    create_inventory = PolarisCreateNamespaceOperator(
        task_id="create_inventory_namespace",
        polaris_conn_id=ROOT_CONN_ID,
        namespace="inventory",
        properties={"owner": "supply-chain", "draft": "true"},
    )
    create_archive = PolarisCreateNamespaceOperator(
        task_id="create_archive_namespace", polaris_conn_id=ROOT_CONN_ID, namespace="inventory_archive"
    )
    update_namespace = PolarisUpdateNamespacePropertiesOperator(
        task_id="update_namespace_properties",
        polaris_conn_id=ROOT_CONN_ID,
        namespace="inventory",
        updates={"retention": "90 days"},
        removals=["draft"],
    )

    create_table = PolarisCreateTableOperator(
        task_id="create_table",
        polaris_conn_id=ROOT_CONN_ID,
        namespace="inventory",
        table="stock",
        schema=STOCK_SCHEMA,
        partition_spec={
            "fields": [{"source-id": 4, "field-id": 1000, "name": "updated_day", "transform": "day"}]
        },
        sort_order={
            "fields": [
                {"source-id": 1, "transform": "identity", "direction": "asc", "null-order": "nulls-first"}
            ]
        },
        properties={"write.format.default": "parquet"},
    )
    rename_table = PolarisRenameTableOperator(
        task_id="rename_table",
        polaris_conn_id=ROOT_CONN_ID,
        namespace="inventory",
        table="stock",
        new_namespace="inventory_archive",
        new_table="stock_2026",
    )
    drop_table = PolarisDropTableOperator(
        task_id="drop_table_keep_files",
        polaris_conn_id=ROOT_CONN_ID,
        namespace="inventory_archive",
        table="stock_2026",
    )
    register_table = PolarisRegisterTableOperator(
        task_id="register_table",
        polaris_conn_id=ROOT_CONN_ID,
        namespace="inventory",
        table="stock",
        # The metadata file create_table returned: renaming and dropping left it in place.
        metadata_location="{{ ti.xcom_pull(task_ids='create_table')['metadata_location'] }}",
    )
    update_table = PolarisUpdateTablePropertiesOperator(
        task_id="update_table_properties",
        polaris_conn_id=ROOT_CONN_ID,
        namespace="inventory",
        table="stock",
        updates={
            "history.expire.max-snapshot-age-ms": "604800000",
            "history.expire.min-snapshots-to-keep": "5",
        },
    )
    drop_archive = PolarisDropNamespaceOperator(
        task_id="drop_archive_namespace", polaris_conn_id=ROOT_CONN_ID, namespace="inventory_archive"
    )

    @task
    def show_state() -> None:
        hook = PolarisCatalogHook(polaris_conn_id=ROOT_CONN_ID)
        table = hook.load_table("inventory", "stock")  # Iceberg REST JSON
        metadata = table["metadata"]
        print(f"Namespaces: {hook.list_namespaces()}")
        print(f"inventory properties: {hook.get_namespace_properties('inventory')}")
        print(f"inventory.stock: uuid {metadata['table-uuid']}, metadata {table['metadata-location']}")
        print(f"inventory.stock properties: {metadata.get('properties')}")

    [create_inventory, create_archive] >> update_namespace >> create_table
    (
        create_table
        >> rename_table
        >> drop_table
        >> register_table
        >> update_table
        >> drop_archive
        >> show_state()
    )


polaris_quickstart_tables()
