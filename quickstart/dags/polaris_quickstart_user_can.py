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
Quickstart: what the ``quickstart_user`` principal **can** do. Every task should succeed.

Every task authenticates as ``quickstart_user``, not ``root``. The quickstart's setup gave it:

    principal "quickstart_user" -> principal role "quickstart_user_role"
        -> catalog role "quickstart_catalog_role" (in quickstart_catalog) -> CATALOG_MANAGE_CONTENT

``CATALOG_MANAGE_CONTENT`` covers the *content* of ``quickstart_catalog``: namespaces, tables
and policies. This Dag uses exactly that. For what it does not cover, see the
``polaris_quickstart_user_cannot`` DAG.
"""

from __future__ import annotations

import os

from airflow.providers.apache.polaris.operators.namespace import PolarisCreateNamespaceOperator
from airflow.providers.apache.polaris.operators.policy import (
    PolarisAttachPolicyOperator,
    PolarisCreatePolicyOperator,
    PolarisGetApplicablePoliciesOperator,
)
from airflow.providers.apache.polaris.operators.table import PolarisCreateTableOperator
from airflow.sdk import dag

CATALOG = os.environ.get("POLARIS_QUICKSTART_CATALOG", "quickstart_catalog")
NAMESPACE = "marketing"

# Every Polaris task authenticates through this Airflow Connection, which holds the URL, the
# realm, and quickstart_user's client ID and secret. See it under Admin -> Connections in the
# Airflow UI; docker-compose.airflow.yml creates it from the credentials start.sh passes in.
USER_CONN_ID = "polaris_quickstart_user"


@dag(schedule=None, tags=["polaris", "quickstart"], doc_md=__doc__)
def polaris_quickstart_user_can():
    create_namespace = PolarisCreateNamespaceOperator(
        task_id="create_namespace", polaris_conn_id=USER_CONN_ID, namespace=NAMESPACE
    )
    create_table = PolarisCreateTableOperator(
        task_id="create_table",
        polaris_conn_id=USER_CONN_ID,
        namespace=NAMESPACE,
        table="campaigns",
        schema={
            "type": "struct",
            "fields": [
                {"id": 1, "name": "id", "type": "long", "required": False},
                {"id": 2, "name": "channel", "type": "string", "required": False},
            ],
        },
    )

    create_policy = PolarisCreatePolicyOperator(
        task_id="create_policy",
        polaris_conn_id=USER_CONN_ID,
        namespace=NAMESPACE,
        policy_name="keep-14-days",
        policy_type="system.snapshot-expiry",
        content={"version": "2025-02-03", "enable": True, "config": {"max_snapshot_age_days": 14}},
        description="Marketing keeps two weeks of snapshots",
    )
    attach_policy = PolarisAttachPolicyOperator(
        task_id="attach_policy",
        polaris_conn_id=USER_CONN_ID,
        namespace=NAMESPACE,
        policy_name="keep-14-days",
        target={"type": "namespace", "path": [NAMESPACE]},
    )
    resolve_policies = PolarisGetApplicablePoliciesOperator(
        task_id="resolve_policies",
        polaris_conn_id=USER_CONN_ID,
        namespace=NAMESPACE,
        per_table=True,
    )

    create_namespace >> create_table >> create_policy >> attach_policy >> resolve_policies


polaris_quickstart_user_can()
