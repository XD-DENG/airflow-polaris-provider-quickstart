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
Declare a table-maintenance policy in Polaris and fan out one task per (table, policy).

Polaris stores and resolves maintenance policies but does not run them. This DAG shows the
Airflow side: ``PolarisGetApplicablePoliciesOperator(per_table=True)`` resolves the policies in
effect on every table of a namespace (inheritance applied by Polaris), and dynamic task mapping
runs one maintenance task per item. Here the mapped task only logs what it would do; a real
deployment would run the matching Iceberg procedure on Spark or Trino.

Requires a ``polaris_default`` connection with ``default_catalog`` set to a catalog that contains
the namespace ``NAMESPACE`` with at least one table.
"""

from __future__ import annotations

import datetime
import os
from typing import Any

from airflow.providers.apache.polaris.operators.policy import (
    PolarisAttachPolicyOperator,
    PolarisCreatePolicyOperator,
    PolarisDetachPolicyOperator,
    PolarisDropPolicyOperator,
    PolarisGetApplicablePoliciesOperator,
)
from airflow.providers.common.compat.sdk import DAG, task

ENV_ID = os.environ.get("SYSTEM_TESTS_ENV_ID", "default")
DAG_ID = "example_polaris_policies"
NAMESPACE = os.environ.get("POLARIS_NAMESPACE", "sales")
POLICY = f"snapshot_expiry_{ENV_ID}"

with DAG(
    dag_id=DAG_ID,
    schedule=None,
    start_date=datetime.datetime(2026, 1, 1),
    catchup=False,
    tags=["example", "polaris"],
) as dag:
    # [START howto_operator_polaris_create_policy]
    create_policy = PolarisCreatePolicyOperator(
        task_id="create_policy",
        namespace=NAMESPACE,
        policy_name=POLICY,
        policy_type="system.snapshot-expiry",
        content={
            "version": "2025-02-03",
            "enable": True,
            "config": {"min_snapshot_to_keep": 10, "max_snapshot_age_days": 7},
        },
        description="Keep a week of snapshots, at least ten.",
    )
    # [END howto_operator_polaris_create_policy]

    # [START howto_operator_polaris_attach_policy]
    attach_policy = PolarisAttachPolicyOperator(
        task_id="attach_policy",
        namespace=NAMESPACE,
        policy_name=POLICY,
        target={"type": "namespace", "path": [NAMESPACE]},
    )
    # [END howto_operator_polaris_attach_policy]

    # [START howto_operator_polaris_get_applicable_policies]
    resolve_policies = PolarisGetApplicablePoliciesOperator(
        task_id="resolve_policies",
        namespace=NAMESPACE,
        policy_types=["system.snapshot-expiry"],
        per_table=True,
    )

    @task
    def run_maintenance(item: dict[str, Any]) -> str:
        table = ".".join([*item["namespace"], item["table"]])
        config = item["policy"]["content"].get("config", {})
        # A real task would run e.g. CALL <catalog>.system.expire_snapshots(...) on Spark.
        return f"would expire snapshots on {item['catalog']}.{table} with {config}"

    maintenance = run_maintenance.expand(item=resolve_policies.output)
    # [END howto_operator_polaris_get_applicable_policies]

    detach_policy = PolarisDetachPolicyOperator(
        task_id="detach_policy",
        namespace=NAMESPACE,
        policy_name=POLICY,
        target={"type": "namespace", "path": [NAMESPACE]},
    )
    drop_policy = PolarisDropPolicyOperator(task_id="drop_policy", namespace=NAMESPACE, policy_name=POLICY)

    create_policy >> attach_policy >> resolve_policies
    maintenance >> detach_policy.as_teardown(setups=attach_policy)
    detach_policy >> drop_policy.as_teardown(setups=create_policy)

    from tests_common.test_utils.watcher import watcher

    # This test needs watcher in order to properly mark success/failure
    # when "tearDown" task with trigger rule is part of the DAG
    list(dag.tasks) >> watcher()


from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

# Needed to run the example DAG with pytest (see: contributing-docs/testing/system_tests.rst)
test_run = get_test_run(dag)
