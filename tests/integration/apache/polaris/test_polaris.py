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
Integration tests against a real Polaris server.

Start the server with ``tests/integration/apache/polaris/docker-compose.yml`` and set
``POLARIS_INTEGRATION_URL=http://localhost:8181`` (credentials default to the compose file's
bootstrap ``root`` / ``s3cr3t`` in realm ``POLARIS``; override with ``POLARIS_INTEGRATION_CLIENT_ID``,
``POLARIS_INTEGRATION_CLIENT_SECRET`` and ``POLARIS_INTEGRATION_REALM``).
"""

from __future__ import annotations

import json
import os
import uuid

import pytest

from airflow.models import Connection
from airflow.providers.apache.polaris.exceptions import PolarisAuthenticationError, PolarisConflictError
from airflow.providers.apache.polaris.hooks.polaris import (
    PolarisCatalogHook,
    PolarisHook,
    PolarisManagementHook,
)
from airflow.providers.apache.polaris.operators.policy import PolarisGetApplicablePoliciesOperator

URL = os.environ.get("POLARIS_INTEGRATION_URL")
CLIENT_ID = os.environ.get("POLARIS_INTEGRATION_CLIENT_ID", "root")
CLIENT_SECRET = os.environ.get("POLARIS_INTEGRATION_CLIENT_SECRET", "s3cr3t")
REALM = os.environ.get("POLARIS_INTEGRATION_REALM", "POLARIS")

pytestmark = [
    pytest.mark.integration("polaris"),
    pytest.mark.skipif(not URL, reason="set POLARIS_INTEGRATION_URL to run against a Polaris server"),
]


@pytest.fixture
def conn(create_connection_without_db):
    def _create(conn_id: str = "polaris_it", login=CLIENT_ID, password=CLIENT_SECRET, **extra):
        extra.setdefault("realm", REALM)
        create_connection_without_db(
            Connection(
                conn_id=conn_id,
                conn_type="polaris",
                host=URL,
                login=login,
                password=password,
                extra=json.dumps(extra),
            )
        )
        return conn_id

    return _create


def _catalog(name: str) -> dict:
    return {
        "type": "INTERNAL",
        "name": name,
        "properties": {"default-base-location": f"file:///tmp/polaris/{name}"},
        "storageConfigInfo": {"storageType": "FILE", "allowedLocations": [f"file:///tmp/polaris/{name}"]},
    }


@pytest.fixture
def catalog_name(conn):
    """A fresh FILE-backed catalog, deleted (with its contents) afterwards."""
    name = f"it_{uuid.uuid4().hex[:8]}"
    hook = PolarisManagementHook(conn())
    hook.create_catalog(_catalog(name))
    # root's catalog_admin role manages metadata only; tables and policies need content privileges.
    hook.add_grant(name, "catalog_admin", {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"})
    yield name
    catalog_hook = PolarisCatalogHook(conn(default_catalog=name))
    iceberg = catalog_hook.get_iceberg_catalog()
    for namespace in iceberg.list_namespaces():
        for table in iceberg.list_tables(namespace):
            iceberg.purge_table(table)
        for ident in catalog_hook.list_policies(list(namespace)):
            catalog_hook.drop_policy(namespace, ident.name, detach_all=True, if_missing="skip")
        iceberg.drop_namespace(namespace)
    hook.delete_catalog(name, if_missing="skip")


def test_test_connection(conn):
    assert PolarisHook(conn()).test_connection()[0]


def test_unknown_realm_is_reported(conn):
    with pytest.raises(PolarisAuthenticationError, match="rejected the realm"):
        PolarisHook(conn(realm="NO_SUCH_REALM")).get_token()


def test_ungranted_role_fails_on_use_not_on_token(conn):
    hook = PolarisManagementHook(conn(scope="PRINCIPAL_ROLE:no_such_role"))
    hook.get_token()  # Polaris issues the token...
    with pytest.raises(PolarisAuthenticationError, match="HTTP 401"):
        hook.list_catalogs()  # ...and rejects it when used.


def test_static_token(conn):
    token = PolarisHook(conn()).get_token()
    hook = PolarisManagementHook(conn("polaris_it_token", login=None, password=token, auth_type="token"))
    assert isinstance(hook.list_catalogs(), list)


def test_catalog_lifecycle_is_idempotent(conn, catalog_name):
    hook = PolarisManagementHook(conn())
    again = hook.create_catalog(_catalog(catalog_name), if_exists="skip")
    assert again.name == catalog_name
    with pytest.raises(PolarisConflictError):
        hook.create_catalog(_catalog(catalog_name))
    updated = hook.update_catalog(catalog_name, properties={"owner": "data-eng"})
    assert updated.properties.to_dict()["owner"] == "data-eng"


def test_rbac(conn, catalog_name):
    hook = PolarisManagementHook(conn())
    suffix = uuid.uuid4().hex[:6]
    principal, principal_role, catalog_role = f"p_{suffix}", f"pr_{suffix}", f"cr_{suffix}"
    try:
        created = hook.create_principal(principal)
        assert created.name == principal
        assert "credentials" not in created.to_dict()
        hook.create_principal_role(principal_role)
        hook.create_principal_role(principal_role, if_exists="skip")
        hook.create_catalog_role(catalog_name, catalog_role)
        hook.assign_principal_role(principal, principal_role)
        hook.assign_principal_role(principal, principal_role)  # idempotent
        hook.assign_catalog_role(principal_role, catalog_name, catalog_role)
        grant = {"type": "catalog", "privilege": "TABLE_READ_DATA"}
        hook.add_grant(catalog_name, catalog_role, grant)
        assert grant in [g.to_dict() for g in hook.list_grants(catalog_name, catalog_role)]
        assert hook.revoke_grant(catalog_name, catalog_role, grant)
        # Revoking what is not granted: Polaris answers 400 GRANT_NOT_FOUND, treated as missing.
        assert hook.revoke_grant(catalog_name, catalog_role, grant, if_missing="skip") is False
        assert hook.revoke_catalog_role(principal_role, catalog_name, catalog_role) is True
        assert (
            hook.revoke_catalog_role(principal_role, catalog_name, catalog_role, if_missing="skip") is False
        )
        assert hook.revoke_principal_role(principal, principal_role) is True
        assert hook.revoke_principal_role(principal, principal_role, if_missing="skip") is False
    finally:
        hook.revoke_catalog_role(principal_role, catalog_name, catalog_role, if_missing="skip")
        hook.delete_catalog_role(catalog_name, catalog_role, if_missing="skip")
        hook.delete_principal_role(principal_role, if_missing="skip")
        hook.delete_principal(principal, if_missing="skip")


def test_policies_resolve_per_table(conn, catalog_name):
    pyiceberg = pytest.importorskip("pyiceberg")
    from pyiceberg.schema import Schema
    from pyiceberg.types import LongType, NestedField

    conn_id = conn(default_catalog=catalog_name)
    hook = PolarisCatalogHook(conn_id)
    iceberg = hook.get_iceberg_catalog()  # exercises the pyiceberg credential flow with the realm header
    assert pyiceberg
    iceberg.create_namespace("sales")
    iceberg.create_table("sales.orders", schema=Schema(NestedField(1, "id", LongType(), required=False)))

    content = {"version": "2025-02-03", "enable": True, "config": {"min_snapshot_to_keep": 1}}
    hook.create_policy("sales", "expiry", "system.snapshot-expiry", content=content)
    hook.attach_policy("sales", "expiry", {"type": "namespace", "path": ["sales"]})
    hook.attach_policy("sales", "expiry", {"type": "namespace", "path": ["sales"]})  # idempotent

    hook.update_policy("sales", "expiry", description="Keep one snapshot")
    newer = {**content, "config": {"min_snapshot_to_keep": 5}}
    updated = hook.create_policy(
        "sales", "expiry", "system.snapshot-expiry", content=newer, if_exists="update"
    )
    assert json.loads(updated.content) == newer
    assert updated.description == "Keep one snapshot"  # not cleared by a content-only update

    # A target holds one inheritable policy per type: attaching a second one is refused.
    hook.create_policy("sales", "expiry2", "system.snapshot-expiry", content=content)
    with pytest.raises(PolarisConflictError) as info:
        hook.attach_policy("sales", "expiry2", {"type": "namespace", "path": ["sales"]})
    assert info.value.retryable is False
    assert hook.drop_policy("sales", "expiry2")

    items = PolarisGetApplicablePoliciesOperator(
        task_id="t", namespace="sales", per_table=True, polaris_conn_id=conn_id
    ).execute({})
    assert [(i["table"], i["policy"]["name"], i["policy"]["inherited"]) for i in items] == [
        ("orders", "expiry", True)
    ]
    assert items[0]["policy"]["content"] == newer

    assert hook.detach_policy("sales", "expiry", {"type": "namespace", "path": ["sales"]})
    assert hook.drop_policy("sales", "expiry")


def test_engine_properties_use_a_token(conn, catalog_name):
    props = PolarisHook(conn()).get_iceberg_rest_properties(catalog=catalog_name)
    assert props["header.Polaris-Realm"] == REALM
    assert CLIENT_SECRET not in json.dumps(props)
