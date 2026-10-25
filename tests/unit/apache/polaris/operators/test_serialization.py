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
"""Every operator must survive DAG serialization, which checks its template fields and arguments."""

from __future__ import annotations

import datetime

from airflow.providers.apache.polaris.operators import catalog, policy, principal, rbac
from airflow.providers.common.compat.sdk import DAG
from airflow.serialization.serialized_objects import DagSerialization

GRANT = {"type": "catalog", "privilege": "TABLE_READ_DATA"}
TARGET = {"type": "namespace", "path": ["sales"]}


def _dag() -> DAG:
    with DAG("polaris_serialization", schedule=None, start_date=datetime.datetime(2026, 1, 1)) as dag:
        catalog.PolarisCreateCatalogOperator(task_id="create_catalog", catalog={"name": "{{ ds_nodash }}"})
        catalog.PolarisUpdateCatalogOperator(
            task_id="update_catalog", catalog_name="c", properties={"a": "1"}
        )
        catalog.PolarisDeleteCatalogOperator(task_id="delete_catalog", catalog_name="c")
        principal.PolarisCreatePrincipalOperator(task_id="create_principal", principal_name="p")
        principal.PolarisDeletePrincipalOperator(task_id="delete_principal", principal_name="p")
        rbac.PolarisCreatePrincipalRoleOperator(task_id="create_principal_role", role_name="r")
        rbac.PolarisDeletePrincipalRoleOperator(task_id="delete_principal_role", role_name="r")
        rbac.PolarisCreateCatalogRoleOperator(task_id="create_catalog_role", catalog_name="c", role_name="w")
        rbac.PolarisDeleteCatalogRoleOperator(task_id="delete_catalog_role", catalog_name="c", role_name="w")
        rbac.PolarisAssignPrincipalRoleOperator(
            task_id="assign_principal_role", principal_name="p", principal_role_name="r"
        )
        rbac.PolarisRevokePrincipalRoleOperator(
            task_id="revoke_principal_role", principal_name="p", principal_role_name="r"
        )
        rbac.PolarisAssignCatalogRoleOperator(
            task_id="assign_catalog_role", principal_role_name="r", catalog_name="c", catalog_role_name="w"
        )
        rbac.PolarisRevokeCatalogRoleOperator(
            task_id="revoke_catalog_role", principal_role_name="r", catalog_name="c", catalog_role_name="w"
        )
        rbac.PolarisGrantPrivilegeOperator(
            task_id="grant", catalog_name="c", catalog_role_name="w", grants=[GRANT]
        )
        rbac.PolarisRevokePrivilegeOperator(
            task_id="revoke", catalog_name="c", catalog_role_name="w", grants=GRANT
        )
        policy.PolarisCreatePolicyOperator(
            task_id="create_policy",
            namespace="sales",
            policy_name="expiry",
            policy_type="system.snapshot-expiry",
            content={"version": "2025-02-03", "enable": True},
        )
        policy.PolarisDropPolicyOperator(task_id="drop_policy", namespace="sales", policy_name="expiry")
        policy.PolarisAttachPolicyOperator(
            task_id="attach_policy", namespace="sales", policy_name="expiry", target=TARGET
        )
        policy.PolarisDetachPolicyOperator(
            task_id="detach_policy", namespace="sales", policy_name="expiry", target=TARGET
        )
        policy.PolarisGetApplicablePoliciesOperator(
            task_id="applicable", namespace="sales", per_table=True, policy_types=["system.snapshot-expiry"]
        )
    return dag


def test_all_operators_serialize():
    dag = _dag()
    serialized = DagSerialization.to_dict(dag)
    restored = DagSerialization.from_dict(serialized)
    assert set(restored.task_ids) == set(dag.task_ids)
    assert len(dag.task_ids) == 20
