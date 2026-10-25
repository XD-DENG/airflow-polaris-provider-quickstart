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
Quickstart: policy-driven table maintenance.

Polaris stores and resolves table-maintenance policies but does not run them. This DAG:

1. creates namespace ``sales`` with tables ``customers`` and ``orders``;
2. declares snapshot expiry in Polaris: ``keep-7-days`` on the namespace, overridden by
   ``keep-30-days`` on ``sales.orders``;
3. asks Polaris which policy is in effect on every table (inheritance resolved by Polaris);
4. fans out one mapped task per (table, policy) that prints the Iceberg procedure a Spark job
   would run. Running it for real needs Spark, which the quickstart does not include.

Change a policy in Polaris and re-run: the plan follows without touching the DAG.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from typing import Any

from airflow.providers.apache.polaris.operators.namespace import PolarisCreateNamespaceOperator
from airflow.providers.apache.polaris.operators.policy import (
    PolarisAttachPolicyOperator,
    PolarisCreatePolicyOperator,
    PolarisGetApplicablePoliciesOperator,
)
from airflow.providers.apache.polaris.operators.table import PolarisCreateTableOperator
from airflow.sdk import dag, task

CATALOG = os.environ.get("POLARIS_QUICKSTART_CATALOG", "quickstart_catalog")

# Every Polaris task authenticates through this Airflow Connection, which holds Polaris's URL,
# the realm, and the root principal's client ID and secret. See it under Admin -> Connections in
# the Airflow UI; docker-compose.airflow.yml creates it when Airflow starts.
ROOT_CONN_ID = "polaris_quickstart_root"
NAMESPACE = "sales"
EXPIRY = "system.snapshot-expiry"
SCHEMA = {
    "type": "struct",
    "fields": [
        {"id": 1, "name": "id", "type": "long", "required": False},
        {"id": 2, "name": "name", "type": "string", "required": False},
    ],
}


def _expiry(days: int, keep: int | None = None) -> dict[str, Any]:
    config: dict[str, Any] = {"max_snapshot_age_days": days}
    if keep is not None:
        config["min_snapshot_to_keep"] = keep
    return {"version": "2025-02-03", "enable": True, "config": config}


@dag(schedule=None, tags=["polaris", "quickstart"])
def polaris_quickstart_table_maintenance():
    create_namespace = PolarisCreateNamespaceOperator(
        task_id="create_namespace", polaris_conn_id=ROOT_CONN_ID, namespace=NAMESPACE
    )
    tables = [
        PolarisCreateTableOperator(
            task_id=f"create_{table}",
            polaris_conn_id=ROOT_CONN_ID,
            namespace=NAMESPACE,
            table=table,
            schema=SCHEMA,
        )
        for table in ("customers", "orders")
    ]

    keep_7_days = PolarisCreatePolicyOperator(
        task_id="create_keep_7_days",
        polaris_conn_id=ROOT_CONN_ID,
        namespace=NAMESPACE,
        policy_name="keep-7-days",
        policy_type=EXPIRY,
        content=_expiry(days=7, keep=10),
        description="Default for sales: a week of snapshots, at least 10",
    )
    attach_7_days = PolarisAttachPolicyOperator(
        task_id="attach_to_namespace",
        polaris_conn_id=ROOT_CONN_ID,
        namespace=NAMESPACE,
        policy_name="keep-7-days",
        target={"type": "namespace", "path": [NAMESPACE]},
    )
    keep_30_days = PolarisCreatePolicyOperator(
        task_id="create_keep_30_days",
        polaris_conn_id=ROOT_CONN_ID,
        namespace=NAMESPACE,
        policy_name="keep-30-days",
        policy_type=EXPIRY,
        content=_expiry(days=30),
        description="Orders are audited: keep a month",
    )
    attach_30_days = PolarisAttachPolicyOperator(
        task_id="override_on_orders",
        polaris_conn_id=ROOT_CONN_ID,
        namespace=NAMESPACE,
        policy_name="keep-30-days",
        target={"type": "table-like", "path": [NAMESPACE, "orders"]},
    )
    resolve = PolarisGetApplicablePoliciesOperator(
        task_id="resolve_policies",
        polaris_conn_id=ROOT_CONN_ID,
        namespace=NAMESPACE,
        policy_types=[EXPIRY],
        per_table=True,
    )

    @task
    def plan_maintenance(item: dict[str, Any]) -> str:
        policy, config = item["policy"], item["policy"]["content"].get("config", {})
        cutoff = datetime.now(UTC) - timedelta(days=config.get("max_snapshot_age_days", 5))
        args = [f"table => '{'.'.join([*item['namespace'], item['table']])}'"]
        args.append(f"older_than => TIMESTAMP '{cutoff:%Y-%m-%d %H:%M:%S}'")
        if "min_snapshot_to_keep" in config:
            args.append(f"retain_last => {config['min_snapshot_to_keep']}")
        sql = f"CALL {item['catalog']}.system.expire_snapshots({', '.join(args)})"
        source = "inherited" if policy["inherited"] else "attached to the table"
        print(f"{item['table']}: policy {policy['name']!r} ({source}) -> {sql}")
        return sql

    create_namespace >> tables
    tables >> keep_7_days >> attach_7_days
    tables >> keep_30_days >> attach_30_days
    [attach_7_days, attach_30_days] >> resolve
    plan_maintenance.expand(item=resolve.output)


polaris_quickstart_table_maintenance()
