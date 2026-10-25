 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

Apache Polaris Operators
========================

`Apache Polaris <https://polaris.apache.org/>`__ is an Apache Iceberg REST catalog that adds a
Management API (catalogs, principals, roles, grants) and Polaris-only catalog APIs such as
policies. These operators cover what Polaris adds; reading and writing Iceberg tables stays with
the Iceberg provider, pyiceberg and the engine providers.

All operators:

* take ``polaris_conn_id`` (default ``polaris_default``, see :ref:`howto/connection:polaris`);
* are **idempotent** by default: creating something that exists, or deleting something that is
  gone, succeeds (``if_exists="skip"``, ``if_missing="skip"``; pass ``"fail"`` to raise instead),
  so tasks are safe to retry and DAGs safe to re-run;
* **fail without retrying** on errors a retry cannot fix: a misconfigured connection, rejected
  credentials, missing privileges (HTTP 403), a bad request or a missing entity. They raise
  ``AirflowFailException``, so the task's ``retries`` are not spent waiting on a fix that needs a
  person. An entity that already exists (with ``if_exists="fail"``) and a conflicting policy
  attachment count as such errors too. Transient errors (network failures, server errors, rate
  limiting, concurrent updates) are raised as usual and retried. Code calling the hooks directly
  can check the same classification through the ``retryable`` attribute of
  :class:`~airflow.providers.apache.polaris.exceptions.PolarisError`;
* accept Polaris entities as plain dicts in Polaris's JSON shape. The names and definitions they
  act on (catalog, namespace, role, principal, policy, grants, properties, targets) are templated;
  ``polaris_conn_id`` and the behaviour switches (``if_exists``, ``if_missing``, ``cascade``, ...)
  are not. Fields that take a dict or list need ``render_template_as_native_obj=True`` on the Dag
  when they come from a template;
* return only JSON-serializable, non-secret values.

Catalogs
--------

.. _howto/operator:PolarisCreateCatalogOperator:

PolarisCreateCatalogOperator
""""""""""""""""""""""""""""

:class:`~airflow.providers.apache.polaris.operators.catalog.PolarisCreateCatalogOperator` creates
an internal catalog, or a federated (``"type": "EXTERNAL"``) one. An existing catalog is returned
unchanged, not updated; use ``PolarisUpdateCatalogOperator`` for changes.

.. exampleinclude:: /../tests/system/apache/polaris/example_polaris_provisioning.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_polaris_create_catalog]
    :end-before: [END howto_operator_polaris_create_catalog]

.. _howto/operator:PolarisUpdateCatalogOperator:

PolarisUpdateCatalogOperator
""""""""""""""""""""""""""""

:class:`~airflow.providers.apache.polaris.operators.catalog.PolarisUpdateCatalogOperator` merges
``properties`` into the catalog's existing properties (or replaces them with
``replace_properties=True``) and can change ``storage_config_info``. It reads the catalog's
current entity version first, as Polaris requires.

.. _howto/operator:PolarisDeleteCatalogOperator:

PolarisDeleteCatalogOperator
""""""""""""""""""""""""""""

:class:`~airflow.providers.apache.polaris.operators.catalog.PolarisDeleteCatalogOperator` deletes a
catalog. Polaris refuses to delete a catalog that still contains namespaces or catalog roles
other than the default one.

Principals
----------

.. _howto/operator:PolarisCreatePrincipalOperator:

PolarisCreatePrincipalOperator
""""""""""""""""""""""""""""""

:class:`~airflow.providers.apache.polaris.operators.principal.PolarisCreatePrincipalOperator`
creates a principal and returns its name, client ID and properties.

.. important::

    Polaris returns a new principal's client secret only once, in the create response. This
    operator never returns, logs or stores it. It suits principals that authenticate through an
    external identity provider. For Polaris-issued credentials, obtain them out of band (for
    example with ``polaris principals reset`` in the Polaris CLI) and put them in your secrets
    backend. For the same reason the provider has no operator to rotate credentials.

.. exampleinclude:: /../tests/system/apache/polaris/example_polaris_provisioning.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_polaris_create_principal]
    :end-before: [END howto_operator_polaris_create_principal]

.. _howto/operator:PolarisDeletePrincipalOperator:

PolarisDeletePrincipalOperator
""""""""""""""""""""""""""""""

:class:`~airflow.providers.apache.polaris.operators.principal.PolarisDeletePrincipalOperator`
deletes a principal.

Roles and grants
----------------

Polaris access control has two levels: a principal is assigned **principal roles**, a principal
role is assigned **catalog roles**, and a catalog role is granted **privileges** on the catalog,
a namespace, a table, a view or a policy.

.. _howto/operator:PolarisCreatePrincipalRoleOperator:

.. _howto/operator:PolarisCreateCatalogRoleOperator:

.. _howto/operator:PolarisAssignPrincipalRoleOperator:

.. _howto/operator:PolarisAssignCatalogRoleOperator:

Roles and assignments
"""""""""""""""""""""

* :class:`~airflow.providers.apache.polaris.operators.rbac.PolarisCreatePrincipalRoleOperator`
  and :class:`~airflow.providers.apache.polaris.operators.rbac.PolarisCreateCatalogRoleOperator`
  create roles; the matching ``Delete...`` operators remove them.
* :class:`~airflow.providers.apache.polaris.operators.rbac.PolarisAssignPrincipalRoleOperator`
  and :class:`~airflow.providers.apache.polaris.operators.rbac.PolarisAssignCatalogRoleOperator`
  assign them; the matching ``Revoke...`` operators undo that. Assigning an already-assigned role
  is a no-op.

.. exampleinclude:: /../tests/system/apache/polaris/example_polaris_provisioning.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_polaris_roles]
    :end-before: [END howto_operator_polaris_roles]

.. _howto/operator:PolarisGrantPrivilegeOperator:

.. _howto/operator:PolarisRevokePrivilegeOperator:

PolarisGrantPrivilegeOperator and PolarisRevokePrivilegeOperator
""""""""""""""""""""""""""""""""""""""""""""""""""""""""""""""""

:class:`~airflow.providers.apache.polaris.operators.rbac.PolarisGrantPrivilegeOperator` grants one
privilege or a list of them to a catalog role.
:class:`~airflow.providers.apache.polaris.operators.rbac.PolarisRevokePrivilegeOperator` revokes
them, optionally with ``cascade=True``. Grant types are ``catalog``, ``namespace`` (with
``namespace``), ``table`` (adds ``tableName``), ``view`` (``viewName``) and ``policy``
(``policyName``).

.. exampleinclude:: /../tests/system/apache/polaris/example_polaris_provisioning.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_polaris_grant]
    :end-before: [END howto_operator_polaris_grant]

Policies
--------

Polaris stores policies, attaches them to catalogs, namespaces and tables, and resolves which ones
are in effect on a table through inheritance (a table-level policy overrides a namespace-level
one of the same type). It **does not execute** them: the table-maintenance types
``system.snapshot-expiry``, ``system.data-compaction``, ``system.metadata-compaction`` and
``system.orphan-file-removal`` only take effect when something runs the matching Iceberg
procedures. Airflow can.

.. _howto/operator:PolarisCreatePolicyOperator:

PolarisCreatePolicyOperator
"""""""""""""""""""""""""""

:class:`~airflow.providers.apache.polaris.operators.policy.PolarisCreatePolicyOperator` creates a
policy in a namespace. By default (``if_exists="update"``) an existing policy is updated when its
content or description differ, so the task declares the desired state; an argument left out keeps
its current value. An existing policy of a different type fails the task.

.. exampleinclude:: /../tests/system/apache/polaris/example_polaris_policies.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_polaris_create_policy]
    :end-before: [END howto_operator_polaris_create_policy]

.. _howto/operator:PolarisAttachPolicyOperator:

.. _howto/operator:PolarisDetachPolicyOperator:

PolarisAttachPolicyOperator and PolarisDetachPolicyOperator
"""""""""""""""""""""""""""""""""""""""""""""""""""""""""""

:class:`~airflow.providers.apache.polaris.operators.policy.PolarisAttachPolicyOperator` attaches a
policy to ``{"type": "catalog"}``, ``{"type": "namespace", "path": [...]}`` or
``{"type": "table-like", "path": [..., "<table>"]}``;
:class:`~airflow.providers.apache.polaris.operators.policy.PolarisDetachPolicyOperator` detaches
it. :class:`~airflow.providers.apache.polaris.operators.policy.PolarisDropPolicyOperator` drops a
policy (``detach_all=True`` detaches it everywhere first). Re-attaching a policy is a no-op, but a
target holds at most one inheritable policy of each type: attaching a second one fails the task,
so detach the old policy first.

.. exampleinclude:: /../tests/system/apache/polaris/example_polaris_policies.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_polaris_attach_policy]
    :end-before: [END howto_operator_polaris_attach_policy]

.. _howto/operator:PolarisGetApplicablePoliciesOperator:

PolarisGetApplicablePoliciesOperator
""""""""""""""""""""""""""""""""""""

:class:`~airflow.providers.apache.polaris.operators.policy.PolarisGetApplicablePoliciesOperator`
returns the policies in effect on the catalog, a namespace or one table, with ``content`` parsed
from JSON. Disabled policies (``"enable": false``) are dropped unless ``enabled_only=False``;
``policy_types`` narrows the result.

With ``per_table=True`` it resolves policies for every table in ``namespace`` and returns one item
per (table, policy), ready for dynamic task mapping:

.. code-block:: python

    {
        "catalog": "analytics",
        "namespace": ["sales"],
        "table": "orders",
        "policy": {"name": "...", "type": "system.snapshot-expiry", "inherited": True, "content": {...}, ...},
        # only for system.orphan-file-removal: the table's base location, so a task can check
        # that the policy's "locations" stay inside it
        "table_location": "s3://lake/sales/orders",
    }

.. exampleinclude:: /../tests/system/apache/polaris/example_polaris_policies.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_polaris_get_applicable_policies]
    :end-before: [END howto_operator_polaris_get_applicable_policies]

Reference
^^^^^^^^^

For further information, look at:

* `Apache Polaris documentation <https://polaris.apache.org/>`__
* `Polaris access control <https://polaris.apache.org/releases/1.8.0/managing-security/access-control/>`__
* `Polaris policies <https://polaris.apache.org/releases/1.8.0/policy/>`__
* `Polaris identity providers <https://polaris.apache.org/releases/1.8.0/managing-security/external-idp/>`__
