"""
Quickstart: policy-driven table maintenance, run on Spark.

Polaris stores maintenance policies and resolves which ones apply to a table; an engine (here
Spark) runs them. In practice, different parties own the steps:

- **Data engineers** create the table and load it: ``create_namespace``, ``create_table``,
  ``write_rows``.
- **The platform team** declares defaults once, on the namespace, so every table in it inherits
  them: data compaction, metadata compaction, and snapshot expiry ``keep-7-days`` (a week of
  snapshots, at least 10).
- **The table's owner** overrides one of them on the table: ``keep-latest`` replaces the
  namespace's snapshot expiry for ``spark_demo.events``. A policy attached to a table wins over
  one of the same type inherited from its namespace.
- **A scheduled maintenance job** resolves each table's policies and runs them on Spark:
  ``resolve_policies``, ``run_maintenance``. It logs which policies the table inherited and which
  are attached to it, the Iceberg procedure each one becomes (built with the provider's
  ``to_spark_sql`` helper), and the table's files before and after.

For the demo, everything runs in one Dag as ``quickstart_user``, whose ``CATALOG_MANAGE_CONTENT``
grant covers all of it. Change a policy in Polaris and re-run: the maintenance follows without
touching the Dag.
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

# Every Polaris task authenticates through this Airflow Connection, which holds the URL, the
# realm, and quickstart_user's client ID and secret. See it under Admin -> Connections in the
# Airflow UI; docker-compose.airflow.yml creates it from the credentials start.sh passes in.
# quickstart_user may manage the catalog's content, and Spark authenticates as the same principal.
POLARIS_CONN_ID = "polaris_quickstart_user"
# The Spark Connect server of the spark service; docker-compose.airflow.yml creates this connection.
SPARK_CONN_ID = "spark_quickstart"
NAMESPACE = "spark_demo"
TABLE = f"{NAMESPACE}.events"

DATA_COMPACTION = "system.data-compaction"
METADATA_COMPACTION = "system.metadata-compaction"
SNAPSHOT_EXPIRY = "system.snapshot-expiry"
# The order maintenance runs in: compaction first, so the expiry that follows also removes the
# snapshots compaction replaced. Policies of other types are not even resolved.
POLICY_TYPES = [DATA_COMPACTION, METADATA_COMPACTION, SNAPSHOT_EXPIRY]

# Each policy: name -> (type, config, where it is attached).
POLICIES = {
    # Defaults for the namespace, inherited by every table in it.
    "data-compaction": (
        DATA_COMPACTION,
        {"compaction_strategy": "bin-pack", "min-input-files": 2},
        {"type": "namespace", "path": [NAMESPACE]},
    ),
    "metadata-compaction": (METADATA_COMPACTION, {}, {"type": "namespace", "path": [NAMESPACE]}),
    "keep-7-days": (
        SNAPSHOT_EXPIRY,
        {"max_snapshot_age_days": 7, "min_snapshot_to_keep": 10},
        {"type": "namespace", "path": [NAMESPACE]},
    ),
    # The table's override of the namespace's snapshot expiry: keep only the latest snapshot.
    "keep-latest": (
        SNAPSHOT_EXPIRY,
        {"max_snapshot_age_days": 0, "min_snapshot_to_keep": 1},
        {"type": "table-like", "path": [NAMESPACE, "events"]},
    ),
}


def table_state(spark) -> str:
    # Counts for the current snapshot (files, manifests) and for the whole table (snapshots).
    row = spark.sql(
        f"SELECT (SELECT count(*) FROM {TABLE}.files) AS files, "
        f"(SELECT count(*) FROM {TABLE}.manifests) AS manifests, "
        f"(SELECT count(*) FROM {TABLE}.snapshots) AS snapshots"
    ).first()
    return f"{row.files} data files, {row.manifests} manifests, {row.snapshots} snapshots"


@dag(schedule=None, tags=["polaris", "quickstart", "spark"], doc_md=__doc__)
def polaris_quickstart_table_maintenance():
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
        # Three inserts: three data files, three manifests, three snapshots.
        for i in range(3):
            spark.sql(f"INSERT INTO {TABLE} VALUES ({i}, 'click')")

    rows_written = write_rows()
    create_namespace >> create_table >> rows_written

    attached = []
    for name, (policy_type, config, target) in POLICIES.items():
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
            target=target,
        )
        rows_written >> create >> attach
        attached.append(attach)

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
            source = "inherited" if item["policy"]["inherited"] else "attached to the table"
            print(f"{item['table']}: policy {item['policy']['name']!r} ({source}) -> {sql}")
            print(f"  {spark.sql(sql).collect()}")
        print(f"After: {table_state(spark)}")

    attached >> resolve
    run_maintenance(resolve.output)


polaris_quickstart_table_maintenance()
