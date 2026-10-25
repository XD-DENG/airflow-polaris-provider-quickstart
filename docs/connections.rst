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

.. _howto/connection:polaris:

Apache Polaris Connection
=========================

The ``polaris`` connection type points at one Polaris deployment (one base URL) and says how to
authenticate to it. :class:`~airflow.providers.apache.polaris.hooks.polaris.PolarisHook` and its
subclasses turn it into authenticated clients of the official ``apache-polaris`` SDK, and can hand
the same settings to pyiceberg, Spark and Trino.

Default Connection IDs
----------------------

Polaris hooks and operators use ``polaris_default`` by default.

How Polaris authenticates
-------------------------

Every Polaris request carries ``Authorization: Bearer <token>`` and, in multi-realm deployments,
a realm header. Each realm is configured server-side with one of three authentication types,
and the connection's **Auth Type** must match how its tokens are obtained:

========================  =============================================  ================================
Server realm type         Who issues tokens                              Connection ``auth_type``
========================  =============================================  ================================
``internal`` (default)    Polaris, from its token endpoint               ``internal``
``external``              An OIDC identity provider (Keycloak, Okta,     ``oidc``
                          Entra ID, ...); Polaris's token endpoint
                          returns HTTP 501
``mixed``                 Either                                         ``internal`` or ``oidc``
any                       A token obtained outside Airflow               ``token``
========================  =============================================  ================================

Configuring the Connection
--------------------------

Polaris URL (host)
    Base URL of Polaris, for example ``https://polaris.example.com``. The scheme defaults to
    ``https``; a path prefix is kept (``https://gateway.example.com/polaris``). Port is optional.

Client ID (login)
    ``internal``: the Polaris principal's client ID. ``oidc``: the client ID registered with the
    identity provider. Unused for ``token``.

Client Secret or Token (password)
    ``internal`` / ``oidc``: the matching client secret. ``token``: the bearer token itself. This
    is the only field that holds a secret.

Extra (optional)
    A JSON dictionary. The connection form shows these as separate fields.

    * ``auth_type``: ``internal`` (default), ``oidc`` or ``token``.
    * ``realm``: realm to send in the realm header on every Polaris request, and on ``internal``
      token requests (Polaris tokens are bound to a realm). Leave empty for the server's default
      realm.
    * ``realm_header``: realm header name, default ``Polaris-Realm``. Change it only if the
      server sets ``polaris.realm-context.header-name``.
    * ``scope``:

      * ``internal``: the principal roles the token activates, as space-separated
        ``PRINCIPAL_ROLE:<name>`` entries, default ``PRINCIPAL_ROLE:ALL``. Polaris rejects token
        requests without a valid scope. Prefer naming roles explicitly over ``ALL`` (see
        `Least privilege`_).
      * ``oidc``: sent to the identity provider unchanged, for example
        ``api://polaris/.default`` for Entra ID. With an identity provider, the Polaris roles
        come from claims in the token, not from this scope.

    * ``oauth2_server_uri``: token endpoint. Required for ``oidc`` (the identity provider's
      endpoint). Optional for ``internal``, where it defaults to
      ``<host>/api/catalog/v1/oauth/tokens``; override it behind a proxy or if Polaris moves the
      endpoint.
    * ``audience``, ``resource`` (``oidc`` only): extra token-request parameters some identity
      providers require.
    * ``client_auth_method``: ``client_secret_basic`` (default, HTTP Basic header) or
      ``client_secret_post`` (in the request body). Polaris accepts both; identity providers
      may accept only one.
    * ``default_catalog``: catalog used when an operator or hook call does not name one. Also
      used by **Test Connection**.
    * ``verify``: ``true`` (default), ``false``, or the path to a CA bundle.
    * ``catalog_path``, ``management_path``: API paths under the host, default
      ``/api/catalog`` and ``/api/management/v1``. Change them only for non-standard gateways.
    * ``timeout``: HTTP timeout in seconds for token and API requests, default ``30``.

Token handling
--------------

For ``internal`` and ``oidc`` the hook runs the OAuth2 client-credentials grant, keeps the token
in memory for the lifetime of the hook (one task), refreshes it 60 seconds before it expires
(from ``expires_in``, else the JWT ``exp`` claim), and retries a call once with a fresh token if
Polaris answers HTTP 401. Tokens are masked in task logs and never written to the database or
XCom. ``token`` connections are used as-is and cannot be refreshed.

Test Connection
---------------

A token alone proves little: Polaris only checks the requested principal roles when the token is
used. **Test Connection** therefore gets a token and then makes one API call:

* with ``default_catalog``, it reads that catalog's configuration;
* otherwise it lists catalogs. An HTTP 403 still counts as success: authentication worked, and
  the principal simply lacks the privilege to list catalogs.

Troubleshooting
---------------

=================================================  ===================================================
Error                                              What to check
=================================================  ===================================================
Token endpoint ``400 invalid_scope``               ``scope``: ``PRINCIPAL_ROLE:<name>`` entries
Token endpoint ``401 unauthorized_client``         Client ID / secret; a credentials *reset* invalidates
                                                   the old secret immediately (a *rotation* keeps it
                                                   valid until the next rotation)
Token endpoint ``400 invalid_client``              Client ID / secret present; ``client_auth_method``
Token endpoint ``501``                             The realm uses external authentication: use ``oidc``
HTTP 404 ``MissingOrInvalidRealm``                 ``realm`` and ``realm_header``
HTTP 401 with a fresh token                        The principal exists in this realm and holds every
                                                   role named in ``scope``
HTTP 403 "must rotate credentials first"           The principal was created with
                                                   ``credentialRotationRequired``; rotate, then update
                                                   the connection
=================================================  ===================================================

Least privilege
---------------

Create one connection per role set rather than one all-powerful connection: for example a
connection with ``scope`` ``PRINCIPAL_ROLE:catalog_admin`` for provisioning DAGs and one with a
read-only role for maintenance DAGs. ``PRINCIPAL_ROLE:ALL`` activates every role the principal
holds.

Using the connection with engines
---------------------------------

* :meth:`~airflow.providers.apache.polaris.hooks.polaris.PolarisCatalogHook.get_iceberg_catalog`
  returns a pyiceberg ``RestCatalog`` (``iceberg`` extra) with the same auth, realm and TLS
  settings.
* :meth:`~airflow.providers.apache.polaris.hooks.polaris.PolarisHook.get_iceberg_rest_properties`
  returns Iceberg REST catalog properties for Spark (``engine="spark"``) or Trino
  (``engine="trino"``). They carry a short-lived token, never the client secret. With
  ``internal`` auth they include the connection's scope, so Spark's Iceberg client keeps the
  token fresh through Polaris token exchange. Trino applies the scope only together with a
  credential, so a Trino catalog configured with these properties works until the token expires;
  with ``oidc`` the job must finish before the token expires.

Examples
--------

Internal authentication, JSON form (recommended, since the host is a full URL):

.. code-block:: bash

    export AIRFLOW_CONN_POLARIS_DEFAULT='{
        "conn_type": "polaris",
        "host": "https://polaris.example.com",
        "login": "etl-svc",
        "password": "<client secret>",
        "extra": {"realm": "PROD", "scope": "PRINCIPAL_ROLE:etl_writer", "default_catalog": "analytics"}
    }'

External identity provider:

.. code-block:: bash

    export AIRFLOW_CONN_POLARIS_DEFAULT='{
        "conn_type": "polaris",
        "host": "https://polaris.example.com",
        "login": "<IdP client id>",
        "password": "<IdP client secret>",
        "extra": {
            "auth_type": "oidc",
            "oauth2_server_uri": "https://keycloak.example.com/realms/polaris/protocol/openid-connect/token",
            "realm": "PROD"
        }
    }'

URI form:

.. code-block:: bash

    export AIRFLOW_CONN_POLARIS_DEFAULT='polaris://etl-svc:<client secret>@polaris.example.com/?realm=PROD&scope=PRINCIPAL_ROLE%3Aetl_writer'
