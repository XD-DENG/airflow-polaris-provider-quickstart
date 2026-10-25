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
Quickstart: give an ``analyst`` principal read-only access to the quickstart catalog.

Builds Polaris's two-level RBAC chain with the provider's operators:

    principal "analyst" -> principal role "analyst_role" -> catalog role "reader" -> read privileges

Every task is idempotent, so the Dag can be re-run. The ``analyst`` principal is meant for an
external identity provider; the operator never returns its client secret.
"""

from __future__ import annotations

import json
import os

from airflow.providers.apache.polaris.hooks.polaris import PolarisManagementHook
from airflow.providers.apache.polaris.operators.principal import PolarisCreatePrincipalOperator
from airflow.providers.apache.polaris.operators.rbac import (
    PolarisAssignCatalogRoleOperator,
    PolarisAssignPrincipalRoleOperator,
    PolarisCreateCatalogRoleOperator,
    PolarisCreatePrincipalRoleOperator,
    PolarisGrantPrivilegeOperator,
)
from airflow.sdk import dag, task

CATALOG = os.environ.get("POLARIS_QUICKSTART_CATALOG", "quickstart_catalog")

# Every Polaris task authenticates through this Airflow Connection, which holds Polaris's URL,
# the realm, and the root principal's client ID and secret. See it under Admin -> Connections in
# the Airflow UI; docker-compose.airflow.yml creates it when Airflow starts.
ROOT_CONN_ID = "polaris_quickstart_root"


@dag(schedule=None, tags=["polaris", "quickstart"])
def polaris_quickstart_access():
    principal_role = PolarisCreatePrincipalRoleOperator(
        task_id="create_principal_role", polaris_conn_id=ROOT_CONN_ID, role_name="analyst_role"
    )
    catalog_role = PolarisCreateCatalogRoleOperator(
        task_id="create_catalog_role",
        polaris_conn_id=ROOT_CONN_ID,
        catalog_name=CATALOG,
        role_name="reader",
    )
    grant = PolarisGrantPrivilegeOperator(
        task_id="grant_read_privileges",
        polaris_conn_id=ROOT_CONN_ID,
        catalog_name=CATALOG,
        catalog_role_name="reader",
        # In Polaris, NAMESPACE_READ_PROPERTIES also allows listing namespaces, and TABLE_READ_DATA
        # also allows listing tables and reading their properties.
        grants=[
            {"type": "catalog", "privilege": "NAMESPACE_READ_PROPERTIES"},
            {"type": "catalog", "privilege": "TABLE_READ_DATA"},
        ],
    )
    link_roles = PolarisAssignCatalogRoleOperator(
        task_id="assign_catalog_role",
        polaris_conn_id=ROOT_CONN_ID,
        principal_role_name="analyst_role",
        catalog_name=CATALOG,
        catalog_role_name="reader",
    )
    principal = PolarisCreatePrincipalOperator(
        task_id="create_principal",
        polaris_conn_id=ROOT_CONN_ID,
        principal_name="analyst",
        properties={"team": "analytics"},
    )
    assign = PolarisAssignPrincipalRoleOperator(
        task_id="assign_principal_role",
        polaris_conn_id=ROOT_CONN_ID,
        principal_name="analyst",
        principal_role_name="analyst_role",
    )

    @task
    def show_access() -> list[dict]:
        hook = PolarisManagementHook(polaris_conn_id=ROOT_CONN_ID)
        grants = [json.loads(g.to_json()) for g in hook.list_grants(CATALOG, "reader")]
        print(f"Catalog role 'reader' in {CATALOG!r} holds: {grants}")
        return grants

    catalog_role >> grant >> link_roles
    principal_role >> [link_roles, assign]
    principal >> assign
    [link_roles, assign] >> show_access()


polaris_quickstart_access()
