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
Quickstart, Spark add-on: policy-driven table maintenance on Spark.

Polaris stores maintenance policies and resolves which ones apply to a table; an engine (here
Spark) runs them. In practice, different parties own the steps:

- **Data engineers** create the table and load it: ``create_namespace``, ``create_table``,
  ``write_rows``.
- **The platform team** declares the policies once, on the namespace, so every table in it
  inherits them: the ``create_*`` and ``attach_*`` tasks.
- **A scheduled maintenance job** resolves each table's policies and runs them on Spark:
  ``resolve_policies``, ``run_maintenance`` (which logs the table's files before and after).

For the demo, everything runs in one Dag as ``quickstart_user``, whose ``CATALOG_MANAGE_CONTENT``
grant covers all of it. Needs ``./start.sh --with-spark``; see README.md.
"""

from __future__ import annotations

from typing import Any

from airflow.providers.apache.polaris.operators.namespace import PolarisCreateNamespaceOperator
from airflow.providers.apache.polaris.operators.policy import (
    PolarisAttachPolicyOperator,
    PolarisCreatePolicyOperator,
    PolarisGetApplicablePoliciesOperator,
)
from airflow.providers.apache.polaris.operators.table import PolarisCreateTableOperator
from airflow.providers.apache.polaris.utils.maintenance import to_spark_sql
from airflow.sdk import dag, task

# quickstart_user may manage the catalog's content, and Spark authenticates as the same principal.
POLARIS_CONN_ID = "polaris_quickstart_user"
# The Spark Connect server of the add-on; docker-compose.airflow.yml creates this connection.
SPARK_CONN_ID = "spark_quickstart"
NAMESPACE = "spark_demo"
TABLE = f"{NAMESPACE}.events"
# Each policy is named after its type. Declared in the order they run: compaction first, so the
# expiry that follows also removes the snapshots compaction replaced.
POLICIES = {
    "data-compaction": ("system.data-compaction", {"compaction_strategy": "bin-pack", "min-input-files": 2}),
    "metadata-compaction": ("system.metadata-compaction", {}),
    # Keeps only the latest snapshot.
    "snapshot-expiry": ("system.snapshot-expiry", {"max_snapshot_age_days": 0, "min_snapshot_to_keep": 1}),
}
# The policy types this Dag resolves and runs, in that order. Policies of other types (for example
# one attached to the whole catalog) are not even resolved.
POLICY_TYPES = [policy_type for policy_type, _ in POLICIES.values()]


def table_state(spark) -> str:
    # Counts for the current snapshot (files, manifests) and for the whole table (snapshots).
    row = spark.sql(
        f"SELECT (SELECT count(*) FROM {TABLE}.files) AS files, "
        f"(SELECT count(*) FROM {TABLE}.manifests) AS manifests, "
        f"(SELECT count(*) FROM {TABLE}.snapshots) AS snapshots"
    ).first()
    return f"{row.files} data files, {row.manifests} manifests, {row.snapshots} snapshots"


@dag(schedule=None, tags=["polaris", "quickstart", "spark"], doc_md=__doc__)
def polaris_quickstart_spark_maintenance():
    create_namespace = PolarisCreateNamespaceOperator(
        task_id="create_namespace", polaris_conn_id=POLARIS_CONN_ID, namespace=NAMESPACE
    )
    create_table = PolarisCreateTableOperator(
        task_id="create_table",
        polaris_conn_id=POLARIS_CONN_ID,
        namespace=NAMESPACE,
        table="events",
        schema={
            "type": "struct",
            "fields": [
                {"id": 1, "name": "id", "type": "long", "required": False},
                {"id": 2, "name": "kind", "type": "string", "required": False},
            ],
        },
    )

    @task.pyspark(conn_id=SPARK_CONN_ID)
    def write_rows(spark=None) -> None:
        for i in range(3):
            spark.sql(f"INSERT INTO {TABLE} VALUES ({i}, 'click')")

    rows_written = write_rows()
    create_namespace >> create_table >> rows_written

    policies = []
    for name, (policy_type, config) in POLICIES.items():
        task_suffix = name.replace("-", "_")  # policy names use hyphens, task IDs underscores
        create = PolarisCreatePolicyOperator(
            task_id=f"create_{task_suffix}_policy",
            polaris_conn_id=POLARIS_CONN_ID,
            namespace=NAMESPACE,
            policy_name=name,
            policy_type=policy_type,
            content={"version": "2025-02-03", "enable": True, "config": config},
        )
        attach = PolarisAttachPolicyOperator(
            task_id=f"attach_{task_suffix}_policy",
            polaris_conn_id=POLARIS_CONN_ID,
            namespace=NAMESPACE,
            policy_name=name,
            target={"type": "namespace", "path": [NAMESPACE]},
        )
        rows_written >> create >> attach
        policies.append(attach)

    resolve = PolarisGetApplicablePoliciesOperator(
        task_id="resolve_policies",
        polaris_conn_id=POLARIS_CONN_ID,
        namespace=NAMESPACE,
        policy_types=POLICY_TYPES,
        per_table=True,
    )

    @task.pyspark(conn_id=SPARK_CONN_ID)
    def run_maintenance(items: list[dict[str, Any]], spark=None) -> None:
        print(f"Before: {table_state(spark)}")
        for item in sorted(items, key=lambda item: POLICY_TYPES.index(item["policy"]["type"])):
            sql = to_spark_sql(item)
            print(f"{item['table']}: policy {item['policy']['name']!r} -> {sql}")
            print(f"  {spark.sql(sql).collect()}")
        print(f"After: {table_state(spark)}")

    policies >> resolve
    run_maintenance(resolve.output)


polaris_quickstart_spark_maintenance()
