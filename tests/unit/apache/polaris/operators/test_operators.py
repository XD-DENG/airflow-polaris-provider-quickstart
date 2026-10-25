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
from __future__ import annotations

import json
from unittest import mock

import pytest
from apache_polaris.sdk.catalog.models.applicable_policy import ApplicablePolicy
from apache_polaris.sdk.catalog.models.policy import Policy
from apache_polaris.sdk.catalog.models.table_identifier import TableIdentifier
from apache_polaris.sdk.management import Catalog, CatalogRole, Principal, PrincipalRole

from airflow.providers.apache.polaris.exceptions import (
    PolarisApiError,
    PolarisAuthenticationError,
    PolarisConflictError,
    PolarisConnectionError,
    PolarisForbiddenError,
    PolarisNotFoundError,
)
from airflow.providers.apache.polaris.hooks.polaris import PolarisCatalogHook, PolarisManagementHook
from airflow.providers.apache.polaris.operators.base import PolarisBaseOperator
from airflow.providers.apache.polaris.operators.catalog import (
    PolarisCreateCatalogOperator,
    PolarisDeleteCatalogOperator,
    PolarisUpdateCatalogOperator,
)
from airflow.providers.apache.polaris.operators.policy import (
    PolarisAttachPolicyOperator,
    PolarisCreatePolicyOperator,
    PolarisDetachPolicyOperator,
    PolarisDropPolicyOperator,
    PolarisGetApplicablePoliciesOperator,
)
from airflow.providers.apache.polaris.operators.principal import (
    PolarisCreatePrincipalOperator,
    PolarisDeletePrincipalOperator,
)
from airflow.providers.apache.polaris.operators.rbac import (
    PolarisAssignCatalogRoleOperator,
    PolarisAssignPrincipalRoleOperator,
    PolarisCreateCatalogRoleOperator,
    PolarisCreatePrincipalRoleOperator,
    PolarisDeleteCatalogRoleOperator,
    PolarisDeletePrincipalRoleOperator,
    PolarisGrantPrivilegeOperator,
    PolarisRevokeCatalogRoleOperator,
    PolarisRevokePrincipalRoleOperator,
    PolarisRevokePrivilegeOperator,
)
from airflow.providers.common.compat.sdk import AirflowFailException

CATALOG = {
    "type": "INTERNAL",
    "name": "analytics",
    "properties": {"default-base-location": "s3://lake/analytics"},
    "storageConfigInfo": {"storageType": "S3", "roleArn": "arn:aws:iam::1:role/r"},
}


@pytest.fixture
def mgmt():
    with mock.patch.object(PolarisManagementHook, "__init__", return_value=None):
        with mock.patch.multiple(
            PolarisManagementHook,
            create_catalog=mock.DEFAULT,
            update_catalog=mock.DEFAULT,
            delete_catalog=mock.DEFAULT,
            create_principal=mock.DEFAULT,
            delete_principal=mock.DEFAULT,
            create_principal_role=mock.DEFAULT,
            delete_principal_role=mock.DEFAULT,
            create_catalog_role=mock.DEFAULT,
            delete_catalog_role=mock.DEFAULT,
            assign_principal_role=mock.DEFAULT,
            revoke_principal_role=mock.DEFAULT,
            assign_catalog_role=mock.DEFAULT,
            revoke_catalog_role=mock.DEFAULT,
            add_grant=mock.DEFAULT,
            revoke_grant=mock.DEFAULT,
        ) as mocks:
            yield mocks


class TestBase:
    def test_hook_uses_conn_id_and_class(self):
        op = PolarisCreateCatalogOperator(task_id="t", catalog=CATALOG, polaris_conn_id="my_polaris")
        assert isinstance(op.hook, PolarisManagementHook)
        assert op.hook.polaris_conn_id == "my_polaris"
        assert op.hook is op.hook  # cached

    def test_default_conn_id(self):
        assert PolarisDropPolicyOperator(task_id="t", namespace="n", policy_name="p").polaris_conn_id == (
            "polaris_default"
        )


class TestFailWithoutRetry:
    @pytest.mark.parametrize(
        "error",
        [
            PolarisForbiddenError(403, "Principal 'p' is not authorized for op CREATE_CATALOG"),
            PolarisNotFoundError(404, "Catalog does not exist"),
            PolarisApiError(400, "Invalid catalog"),
            PolarisAuthenticationError("Token request failed with HTTP 401. Check Client ID."),
            PolarisConnectionError("Host is empty"),
        ],
    )
    def test_permanent_errors_fail_the_task_without_retry(self, mgmt, error):
        mgmt["create_catalog"].side_effect = error
        with pytest.raises(AirflowFailException, match="Not retrying") as info:
            PolarisCreateCatalogOperator(task_id="t", catalog=CATALOG).execute({})
        assert str(error) in str(info.value)
        assert ". Not retrying" in str(info.value)  # one sentence break, with or without a final period
        assert ".. Not retrying" not in str(info.value)
        assert info.value.__cause__ is error

    @pytest.mark.parametrize(
        "error",
        [
            PolarisApiError(503, "Service unavailable"),
            PolarisConflictError(409, "Concurrent update"),
            PolarisAuthenticationError("Token endpoint unreachable", retryable=True),
        ],
    )
    def test_transient_errors_are_raised_for_retries(self, mgmt, error):
        mgmt["create_catalog"].side_effect = error
        with pytest.raises(type(error)) as info:
            PolarisCreateCatalogOperator(task_id="t", catalog=CATALOG, if_exists="fail").execute({})
        assert info.value is error

    def test_other_errors_are_untouched(self, mgmt):
        error = RuntimeError("boom")
        mgmt["create_catalog"].side_effect = error
        with pytest.raises(RuntimeError) as info:
            PolarisCreateCatalogOperator(task_id="t", catalog=CATALOG).execute({})
        assert info.value is error

    def test_applies_to_every_subclass(self):
        class MyOperator(PolarisBaseOperator):
            def execute(self, context):
                raise PolarisForbiddenError(403, "denied")

        with pytest.raises(AirflowFailException, match="denied"):
            MyOperator(task_id="t").execute({})


class TestCatalogOperators:
    def test_create_defaults_to_skip_and_returns_dict(self, mgmt):
        mgmt["create_catalog"].return_value = Catalog.from_dict({**CATALOG, "entityVersion": 1})
        result = PolarisCreateCatalogOperator(task_id="t", catalog=CATALOG).execute({})
        mgmt["create_catalog"].assert_called_once_with(CATALOG, if_exists="skip")
        assert result["name"] == "analytics"
        assert result["entityVersion"] == 1
        json.dumps(result)

    def test_update(self, mgmt):
        mgmt["update_catalog"].return_value = Catalog.from_dict(CATALOG)
        PolarisUpdateCatalogOperator(
            task_id="t", catalog_name="analytics", properties={"a": "1"}, replace_properties=True
        ).execute({})
        mgmt["update_catalog"].assert_called_once_with(
            "analytics", properties={"a": "1"}, storage_config_info=None, replace_properties=True
        )

    def test_delete(self, mgmt):
        mgmt["delete_catalog"].return_value = False
        assert PolarisDeleteCatalogOperator(task_id="t", catalog_name="analytics").execute({}) is False
        mgmt["delete_catalog"].assert_called_once_with("analytics", if_missing="skip")

    def test_template_fields(self):
        assert set(PolarisCreateCatalogOperator.template_fields) == {"catalog", "polaris_conn_id"}
        assert "storage_config_info" in PolarisUpdateCatalogOperator.template_fields


class TestPrincipalOperators:
    def test_create_returns_no_credentials(self, mgmt):
        mgmt["create_principal"].return_value = Principal(name="etl", client_id="cid")
        result = PolarisCreatePrincipalOperator(
            task_id="t", principal_name="etl", properties={"team": "data"}, credential_rotation_required=True
        ).execute({})
        assert result == {"name": "etl", "clientId": "cid"}
        mgmt["create_principal"].assert_called_once_with(
            "etl", properties={"team": "data"}, credential_rotation_required=True, if_exists="skip"
        )

    def test_delete(self, mgmt):
        mgmt["delete_principal"].return_value = True
        assert PolarisDeletePrincipalOperator(task_id="t", principal_name="etl", if_missing="fail").execute(
            {}
        )
        mgmt["delete_principal"].assert_called_once_with("etl", if_missing="fail")


class TestRbacOperators:
    def test_roles(self, mgmt):
        mgmt["create_principal_role"].return_value = PrincipalRole(name="r")
        mgmt["create_catalog_role"].return_value = CatalogRole(name="w")
        assert PolarisCreatePrincipalRoleOperator(task_id="a", role_name="r").execute({})["name"] == "r"
        assert (
            PolarisCreateCatalogRoleOperator(task_id="b", catalog_name="c", role_name="w").execute({})["name"]
            == "w"
        )
        PolarisDeletePrincipalRoleOperator(task_id="c", role_name="r").execute({})
        PolarisDeleteCatalogRoleOperator(task_id="d", catalog_name="c", role_name="w").execute({})
        mgmt["create_principal_role"].assert_called_once_with("r", properties=None, if_exists="skip")
        mgmt["create_catalog_role"].assert_called_once_with("c", "w", properties=None, if_exists="skip")
        mgmt["delete_principal_role"].assert_called_once_with("r", if_missing="skip")
        mgmt["delete_catalog_role"].assert_called_once_with("c", "w", if_missing="skip")

    def test_assignments(self, mgmt):
        PolarisAssignPrincipalRoleOperator(task_id="a", principal_name="p", principal_role_name="r").execute(
            {}
        )
        PolarisRevokePrincipalRoleOperator(task_id="b", principal_name="p", principal_role_name="r").execute(
            {}
        )
        PolarisAssignCatalogRoleOperator(
            task_id="c", principal_role_name="r", catalog_name="cat", catalog_role_name="w"
        ).execute({})
        PolarisRevokeCatalogRoleOperator(
            task_id="d", principal_role_name="r", catalog_name="cat", catalog_role_name="w"
        ).execute({})
        mgmt["assign_principal_role"].assert_called_once_with("p", "r")
        mgmt["revoke_principal_role"].assert_called_once_with("p", "r", if_missing="skip")
        mgmt["assign_catalog_role"].assert_called_once_with("r", "cat", "w")
        mgmt["revoke_catalog_role"].assert_called_once_with("r", "cat", "w", if_missing="skip")

    def test_grants_rendered_as_text_fail(self, mgmt):
        op = PolarisGrantPrivilegeOperator(
            task_id="t", catalog_name="c", catalog_role_name="w", grants="[{'type': 'catalog'}]"
        )
        with pytest.raises(AirflowFailException, match="render_template_as_native_obj"):
            op.execute({})
        mgmt["add_grant"].assert_not_called()

    def test_grant_accepts_one_or_many(self, mgmt):
        one = {"type": "catalog", "privilege": "TABLE_READ_DATA"}
        two = {"type": "namespace", "namespace": ["sales"], "privilege": "TABLE_WRITE_DATA"}
        PolarisGrantPrivilegeOperator(
            task_id="a", catalog_name="c", catalog_role_name="w", grants=one
        ).execute({})
        PolarisGrantPrivilegeOperator(
            task_id="b", catalog_name="c", catalog_role_name="w", grants=[one, two]
        ).execute({})
        assert mgmt["add_grant"].call_args_list == [
            mock.call("c", "w", one),
            mock.call("c", "w", one),
            mock.call("c", "w", two),
        ]

    def test_revoke(self, mgmt):
        grant = {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"}
        PolarisRevokePrivilegeOperator(
            task_id="a", catalog_name="c", catalog_role_name="w", grants=[grant], cascade=True
        ).execute({})
        mgmt["revoke_grant"].assert_called_once_with("c", "w", grant, cascade=True, if_missing="skip")


def _policy(name, policy_type, content, inherited=False):
    return ApplicablePolicy.from_dict(
        {
            "policy-type": policy_type,
            "inheritable": True,
            "name": name,
            "version": 0,
            "content": json.dumps(content),
            "inherited": inherited,
            "namespace": ["sales"],
        }
    )


EXPIRY = _policy(
    "expiry", "system.snapshot-expiry", {"version": "2025-02-03", "enable": True}, inherited=True
)
COMPACT_OFF = _policy("compact", "system.data-compaction", {"version": "2025-02-03", "enable": False})
ORPHANS = _policy(
    "orphans", "system.orphan-file-removal", {"enable": True, "locations": ["s3://lake/sales/t1"]}
)


@pytest.fixture
def cat():
    with mock.patch.object(PolarisCatalogHook, "__init__", return_value=None):
        with mock.patch.multiple(
            PolarisCatalogHook,
            create_policy=mock.DEFAULT,
            drop_policy=mock.DEFAULT,
            attach_policy=mock.DEFAULT,
            detach_policy=mock.DEFAULT,
            get_applicable_policies=mock.DEFAULT,
            list_tables=mock.DEFAULT,
            get_table_location=mock.DEFAULT,
            resolve_catalog=mock.DEFAULT,
        ) as mocks:
            mocks["resolve_catalog"].side_effect = lambda c: c or "analytics"
            yield mocks


class TestPolicyOperators:
    def test_create_defaults_to_update_and_parses_content(self, cat):
        cat["create_policy"].return_value = Policy.from_dict(
            {
                "policy-type": "system.snapshot-expiry",
                "inheritable": True,
                "name": "expiry",
                "version": 2,
                "content": '{"enable": true}',
            }
        )
        result = PolarisCreatePolicyOperator(
            task_id="t",
            namespace="sales",
            policy_name="expiry",
            policy_type="system.snapshot-expiry",
            content={"enable": True},
        ).execute({})
        cat["create_policy"].assert_called_once_with(
            "sales",
            "expiry",
            "system.snapshot-expiry",
            content={"enable": True},
            description=None,
            catalog=None,
            if_exists="update",
        )
        assert result == {
            "name": "expiry",
            "type": "system.snapshot-expiry",
            "description": None,
            "inheritable": True,
            "version": 2,
            "content": {"enable": True},
        }

    def test_drop_attach_detach(self, cat):
        target = {"type": "table-like", "path": ["sales", "orders"]}
        PolarisDropPolicyOperator(task_id="a", namespace="sales", policy_name="p", detach_all=True).execute(
            {}
        )
        PolarisAttachPolicyOperator(task_id="b", namespace="sales", policy_name="p", target=target).execute(
            {}
        )
        PolarisDetachPolicyOperator(task_id="c", namespace="sales", policy_name="p", target=target).execute(
            {}
        )
        cat["drop_policy"].assert_called_once_with(
            "sales", "p", catalog=None, detach_all=True, if_missing="skip"
        )
        cat["attach_policy"].assert_called_once_with("sales", "p", target, parameters=None, catalog=None)
        cat["detach_policy"].assert_called_once_with("sales", "p", target, catalog=None, if_missing="skip")


class TestGetApplicablePolicies:
    def test_single_target_filters_disabled(self, cat):
        cat["get_applicable_policies"].return_value = [EXPIRY, COMPACT_OFF]
        result = PolarisGetApplicablePoliciesOperator(task_id="t", namespace="sales", table="orders").execute(
            {}
        )
        cat["get_applicable_policies"].assert_called_once_with(
            catalog="analytics", namespace="sales", table="orders", policy_type=None
        )
        assert [p["name"] for p in result] == ["expiry"]
        assert result[0]["inherited"] is True
        assert result[0]["defined_in"] == ["sales"]

    def test_enabled_only_false_keeps_disabled(self, cat):
        cat["get_applicable_policies"].return_value = [EXPIRY, COMPACT_OFF]
        result = PolarisGetApplicablePoliciesOperator(task_id="t", enabled_only=False).execute({})
        assert [p["name"] for p in result] == ["expiry", "compact"]

    def test_one_type_is_filtered_server_side(self, cat):
        cat["get_applicable_policies"].return_value = [EXPIRY]
        PolarisGetApplicablePoliciesOperator(task_id="t", policy_types=["system.snapshot-expiry"]).execute({})
        assert cat["get_applicable_policies"].call_args.kwargs["policy_type"] == "system.snapshot-expiry"

    def test_several_types_are_filtered_locally(self, cat):
        cat["get_applicable_policies"].return_value = [EXPIRY, ORPHANS]
        result = PolarisGetApplicablePoliciesOperator(
            task_id="t", policy_types=["system.snapshot-expiry", "system.data-compaction"]
        ).execute({})
        assert cat["get_applicable_policies"].call_args.kwargs["policy_type"] is None
        assert [p["name"] for p in result] == ["expiry"]

    def test_per_table(self, cat):
        cat["list_tables"].return_value = [
            TableIdentifier(namespace=["sales"], name="t1"),
            TableIdentifier(namespace=["sales"], name="t2"),
        ]
        cat["get_applicable_policies"].side_effect = lambda **kw: (
            [EXPIRY, ORPHANS] if kw["table"] == "t1" else [EXPIRY, COMPACT_OFF]
        )
        cat["get_table_location"].return_value = "s3://lake/sales/t1"
        result = PolarisGetApplicablePoliciesOperator(
            task_id="t", catalog="lake", namespace="sales", per_table=True
        ).execute({})
        assert [(i["table"], i["policy"]["name"]) for i in result] == [
            ("t1", "expiry"),
            ("t1", "orphans"),
            ("t2", "expiry"),
        ]
        assert all(i["catalog"] == "lake" and i["namespace"] == ["sales"] for i in result)
        assert "table_location" not in result[0]
        assert result[1]["table_location"] == "s3://lake/sales/t1"
        cat["get_table_location"].assert_called_once_with(["sales"], "t1", catalog="lake")
        json.dumps(result)

    @pytest.mark.parametrize(
        ("kwargs", "match"),
        [
            ({"per_table": True}, "namespace is required"),
            ({"table": "t"}, "namespace is required"),
            ({"namespace": "s", "table": "t", "per_table": True}, "either table or per_table"),
        ],
    )
    def test_invalid_arguments_fail_when_the_dag_is_parsed(self, kwargs, match):
        with pytest.raises(ValueError, match=match):
            PolarisGetApplicablePoliciesOperator(task_id="t", **kwargs)

    def test_invalid_namespace_fails_without_retry(self, cat):
        op = PolarisGetApplicablePoliciesOperator(task_id="t", namespace="sales..eu", per_table=True)
        with pytest.raises(AirflowFailException, match="Invalid namespace"):
            op.execute({})

    def test_one_policy_type_as_a_string(self, cat):
        cat["get_applicable_policies"].return_value = [EXPIRY, ORPHANS]
        result = PolarisGetApplicablePoliciesOperator(
            task_id="t", policy_types="system.snapshot-expiry"
        ).execute({})
        assert cat["get_applicable_policies"].call_args.kwargs["policy_type"] == "system.snapshot-expiry"
        assert [p["name"] for p in result] == ["expiry"]

    def test_policy_types_rendered_as_text_fail(self, cat):
        op = PolarisGetApplicablePoliciesOperator(task_id="t", policy_types="['system.snapshot-expiry']")
        with pytest.raises(AirflowFailException, match="render_template_as_native_obj"):
            op.execute({})


class TestEndToEnd:
    """One operator through the real hook and SDK against the fake server."""

    def test_get_applicable_policies_per_table(self, fake_polaris, polaris_conn):
        cat_api = "/api/catalog"
        fake_polaris.route(
            "GET",
            f"{cat_api}/v1/lake/namespaces/sales/tables",
            (200, {"identifiers": [{"namespace": ["sales"], "name": "t1"}]}),
        )
        fake_polaris.route(
            "GET",
            f"{cat_api}/polaris/v1/lake/applicable-policies",
            (200, {"applicable-policies": [EXPIRY.to_dict()]}),
        )
        op = PolarisGetApplicablePoliciesOperator(
            task_id="t",
            namespace="sales",
            per_table=True,
            polaris_conn_id=polaris_conn(default_catalog="lake"),
        )
        result = op.execute({})
        assert result == [
            {
                "catalog": "lake",
                "namespace": ["sales"],
                "table": "t1",
                "policy": {
                    "name": "expiry",
                    "type": "system.snapshot-expiry",
                    "description": None,
                    "inheritable": True,
                    "version": 0,
                    "content": {"version": "2025-02-03", "enable": True},
                    "inherited": True,
                    "defined_in": ["sales"],
                },
            }
        ]

    def test_revoking_an_absent_assignment_is_skipped(self, fake_polaris, polaris_conn):
        fake_polaris.route(
            "DELETE",
            "/api/management/v1/principal-roles/pr/catalog-roles/lake/cr",
            (
                400,
                {
                    "error": {
                        "message": "Operation failed: GRANT_NOT_FOUND",
                        "type": "GRANT_NOT_FOUND",
                        "code": 400,
                    }
                },
            ),
        )
        op = PolarisRevokeCatalogRoleOperator(
            task_id="t",
            principal_role_name="pr",
            catalog_name="lake",
            catalog_role_name="cr",
            polaris_conn_id=polaris_conn(),
        )
        assert op.execute({}) is False

    def test_attaching_over_another_policy_of_the_type_fails_without_retry(self, fake_polaris, polaris_conn):
        fake_polaris.route(
            "PUT",
            "/api/catalog/polaris/v1/lake/namespaces/sales/policies/expiry/mappings",
            (
                409,
                {
                    "error": {
                        "message": "The policy mapping of same type (system.snapshot-expiry) already exists",
                        "type": "PolicyMappingAlreadyExistsException",
                        "code": 409,
                    }
                },
            ),
        )
        op = PolarisAttachPolicyOperator(
            task_id="t",
            namespace="sales",
            policy_name="expiry",
            target={"type": "namespace", "path": ["sales"]},
            polaris_conn_id=polaris_conn(default_catalog="lake"),
        )
        with pytest.raises(AirflowFailException, match="same type"):
            op.execute({})
