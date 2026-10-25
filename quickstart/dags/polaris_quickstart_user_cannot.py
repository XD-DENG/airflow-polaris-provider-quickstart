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
Quickstart: what the ``quickstart_user`` principal **cannot** do. Every task should FAIL.

Each task tries one action that ``quickstart_user`` holds no privilege for. Polaris refuses with
HTTP 403, and the task fails with Polaris's message: which principal and roles were refused, and
for which operation. That is the expected result, and how a real Dag behaves when its connection
lacks a privilege.

``quickstart_user`` holds ``CATALOG_MANAGE_CONTENT`` on ``quickstart_catalog`` (see
``polaris_quickstart_user_can``). It manages the catalog's *content*, but not:

* the service: catalogs, principals and principal roles need the ``service_admin`` role;
* access: catalog roles and grants need ``CATALOG_MANAGE_ACCESS`` (``catalog_admin``).

The tasks are independent, so all of them run. They also set ``retries=2``, yet each fails at
once: a missing privilege is not fixed by retrying, so the provider's operators skip retries for it.
"""

from __future__ import annotations

import os

from airflow.providers.apache.polaris.operators.catalog import PolarisCreateCatalogOperator
from airflow.providers.apache.polaris.operators.principal import PolarisCreatePrincipalOperator
from airflow.providers.apache.polaris.operators.rbac import (
    PolarisCreateCatalogRoleOperator,
    PolarisCreatePrincipalRoleOperator,
    PolarisGrantPrivilegeOperator,
)
from airflow.sdk import dag

CATALOG = os.environ.get("POLARIS_QUICKSTART_CATALOG", "quickstart_catalog")

# Every Polaris task authenticates through this Airflow Connection, which holds the URL, the
# realm, and quickstart_user's client ID and secret. See it under Admin -> Connections in the
# Airflow UI; docker-compose.airflow.yml creates it from the credentials start.sh passes in.
USER_CONN_ID = "polaris_quickstart_user"


@dag(schedule=None, tags=["polaris", "quickstart"], doc_md=__doc__, default_args={"retries": 2})
def polaris_quickstart_user_cannot():
    # Service administration: needs service_admin.
    PolarisCreateCatalogOperator(
        task_id="create_catalog",
        polaris_conn_id=USER_CONN_ID,
        catalog={
            "type": "INTERNAL",
            "name": "user_catalog",
            "properties": {"default-base-location": "s3://bucket123/user_catalog"},
            "storageConfigInfo": {"storageType": "S3", "allowedLocations": ["s3://bucket123/user_catalog"]},
        },
    )
    PolarisCreatePrincipalOperator(
        task_id="create_principal", polaris_conn_id=USER_CONN_ID, principal_name="another_user"
    )
    PolarisCreatePrincipalRoleOperator(
        task_id="create_principal_role", polaris_conn_id=USER_CONN_ID, role_name="another_role"
    )

    # Access management in quickstart_catalog: needs CATALOG_MANAGE_ACCESS.
    PolarisCreateCatalogRoleOperator(
        task_id="create_catalog_role",
        polaris_conn_id=USER_CONN_ID,
        catalog_name=CATALOG,
        role_name="another_catalog_role",
    )
    # Try to give its own catalog role the right to manage access: privilege escalation.
    PolarisGrantPrivilegeOperator(
        task_id="grant_itself_manage_access",
        polaris_conn_id=USER_CONN_ID,
        catalog_name=CATALOG,
        catalog_role_name="quickstart_catalog_role",
        grants={"type": "catalog", "privilege": "CATALOG_MANAGE_ACCESS"},
    )


polaris_quickstart_user_cannot()
