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
"""Hooks for the Apache Polaris Management API and Polaris-only catalog APIs."""

from __future__ import annotations

import base64
import json
import threading
import time
from dataclasses import dataclass, field
from functools import cached_property
from typing import TYPE_CHECKING, Any, Literal, TypeVar, cast
from urllib.parse import urlsplit, urlunsplit

import requests
from apache_polaris.sdk.catalog import (
    ApiClient as CatalogApiClient,
    Configuration as CatalogConfiguration,
    IcebergCatalogAPI,
    IcebergConfigurationAPI,
)
from apache_polaris.sdk.catalog.api.catalog_api import CatalogAPI
from apache_polaris.sdk.catalog.api.policy_api import PolicyAPI
from apache_polaris.sdk.catalog.exceptions import ApiException as CatalogApiException
from apache_polaris.sdk.catalog.models.attach_policy_request import AttachPolicyRequest
from apache_polaris.sdk.catalog.models.create_policy_request import CreatePolicyRequest
from apache_polaris.sdk.catalog.models.detach_policy_request import DetachPolicyRequest
from apache_polaris.sdk.catalog.models.notification_request import NotificationRequest
from apache_polaris.sdk.catalog.models.policy_attachment_target import PolicyAttachmentTarget
from apache_polaris.sdk.catalog.models.update_policy_request import UpdatePolicyRequest
from apache_polaris.sdk.management import (
    AddGrantRequest,
    ApiClient as ManagementApiClient,
    Catalog,
    CatalogRole,
    Configuration as ManagementConfiguration,
    CreateCatalogRequest,
    CreateCatalogRoleRequest,
    CreatePrincipalRequest,
    CreatePrincipalRoleRequest,
    GrantCatalogRoleRequest,
    GrantPrincipalRoleRequest,
    GrantResource,
    PolarisDefaultApi,
    Principal,
    PrincipalRole,
    RevokeGrantRequest,
    StorageConfigInfo,
    UpdateCatalogRequest,
)
from apache_polaris.sdk.management.exceptions import ApiException as ManagementApiException

from airflow.providers.apache.polaris.exceptions import (
    PolarisApiError,
    PolarisAuthenticationError,
    PolarisConflictError,
    PolarisConnectionError,
    PolarisForbiddenError,
    PolarisNotFoundError,
    is_retryable_status,
)
from airflow.providers.common.compat.sdk import BaseHook, mask_secret

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Sequence

    from apache_polaris.sdk.catalog.models.applicable_policy import ApplicablePolicy
    from apache_polaris.sdk.catalog.models.load_policy_response import LoadPolicyResponse
    from apache_polaris.sdk.catalog.models.policy import Policy
    from apache_polaris.sdk.catalog.models.policy_identifier import PolicyIdentifier
    from apache_polaris.sdk.catalog.models.table_identifier import TableIdentifier
    from apache_polaris.sdk.management import PrincipalWithCredentials
    from pyiceberg.catalog.rest import RestCatalog

    from airflow.providers.common.compat.sdk import Connection

AuthType = Literal["internal", "oidc", "token"]
ClientAuthMethod = Literal["client_secret_basic", "client_secret_post"]
IfExists = Literal["fail", "skip"]
IfMissing = Literal["fail", "skip"]

AUTH_INTERNAL: AuthType = "internal"
AUTH_OIDC: AuthType = "oidc"
AUTH_TOKEN: AuthType = "token"
AUTH_TYPES: tuple[AuthType, ...] = (AUTH_INTERNAL, AUTH_OIDC, AUTH_TOKEN)
CLIENT_AUTH_METHODS: tuple[ClientAuthMethod, ...] = ("client_secret_basic", "client_secret_post")

DEFAULT_REALM_HEADER = "Polaris-Realm"
DEFAULT_SCOPE = "PRINCIPAL_ROLE:ALL"
PRINCIPAL_ROLE_PREFIX = "PRINCIPAL_ROLE:"
DEFAULT_CATALOG_PATH = "/api/catalog"
DEFAULT_MANAGEMENT_PATH = "/api/management/v1"
INTERNAL_TOKEN_PATH = "/v1/oauth/tokens"
DEFAULT_TIMEOUT = 30.0

#: Refresh a cached token this many seconds before it expires.
TOKEN_REFRESH_MARGIN = 60
#: Cache lifetime for a token whose response has neither ``expires_in`` nor a JWT ``exp`` claim.
FALLBACK_TOKEN_TTL = 300

#: Multi-level namespaces travel in URL paths joined with the ASCII unit separator.
NAMESPACE_SEPARATOR = "\x1f"
REALM_ERROR_TYPE = "MissingOrInvalidRealm"

_SDK_API_EXCEPTIONS = (CatalogApiException, ManagementApiException)
_T = TypeVar("_T")
_M = TypeVar("_M")


def _as_bool_or_path(value: Any) -> bool | str:
    """Parse ``verify``: a bool, a ``"true"``/``"false"`` string (URI-form connections), or a CA path."""
    if value is None or value == "":
        return True
    if isinstance(value, bool):
        return value
    lowered = str(value).strip().lower()
    if lowered in ("true", "1", "yes"):
        return True
    if lowered in ("false", "0", "no"):
        return False
    return str(value)


def namespace_parts(namespace: str | Sequence[str]) -> list[str]:
    """Split ``"a.b"`` into ``["a", "b"]``; pass a list to use names that contain dots."""
    parts = namespace.split(".") if isinstance(namespace, str) else list(namespace)
    if not parts or any(not part for part in parts):
        raise ValueError(f"Invalid namespace: {namespace!r}")
    return parts


def encode_namespace(namespace: str | Sequence[str]) -> str:
    """Encode a namespace for a Polaris URL path parameter (levels joined by the unit separator)."""
    return NAMESPACE_SEPARATOR.join(namespace_parts(namespace))


def _jwt_expiry(token: str) -> float | None:
    """
    Return the ``exp`` claim of a JWT as epoch seconds, or ``None``.

    The signature is not verified: the value is only used to schedule a refresh, never to trust
    the token.
    """
    try:
        payload = token.split(".")[1]
        claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
        exp = claims.get("exp")
        return float(exp) if exp is not None else None
    except (IndexError, ValueError, TypeError, AttributeError):
        return None


def _from_dict(model_cls: type[_M], data: dict[str, Any]) -> _M:
    """Build an SDK model from Polaris's JSON shape; the SDK returns ``None`` only for ``None`` input."""
    model = model_cls.from_dict(data)  # type: ignore[attr-defined]
    if model is None:
        raise ValueError(f"Cannot build {model_cls.__name__} from {data!r}")
    return model


def _policy(response: LoadPolicyResponse) -> Policy:
    if response.policy is None:
        raise PolarisApiError(200, "Polaris returned a policy response without a policy")
    return response.policy


def _error_details(body: str | bytes | None) -> tuple[str | None, str | None]:
    """Extract ``(message, type)`` from a Polaris/Iceberg error body or an OAuth error body."""
    if not body:
        return None, None
    try:
        data = json.loads(body)
    except (TypeError, ValueError):
        text = body.decode() if isinstance(body, bytes) else body
        return text[:500], None
    if not isinstance(data, dict):
        return None, None
    error = data.get("error")
    if isinstance(error, dict):  # Iceberg ErrorModel: {"error": {"message", "type", "code"}}
        return error.get("message"), error.get("type")
    if isinstance(error, str):  # OAuth error: {"error": "invalid_scope", "error_description": ...}
        return data.get("error_description") or error, error
    return data.get("message"), data.get("type")


@dataclass(frozen=True)
class PolarisConnectionConfig:
    """
    A validated, normalized view of a ``polaris`` connection.

    The client secret and token are excluded from ``repr`` so the config is safe to log.

    Built by :meth:`from_connection`, which performs every check that needs no network call, so a
    misconfigured connection fails before anything is sent.
    """

    conn_id: str
    base_url: str
    auth_type: AuthType
    client_id: str | None
    client_secret: str | None = field(repr=False)
    token: str | None = field(repr=False)
    realm: str | None
    realm_header: str
    scope: str | None
    token_url: str | None
    audience: str | None
    resource: str | None
    client_auth_method: ClientAuthMethod
    default_catalog: str | None
    verify: bool | str
    catalog_url: str
    management_url: str
    timeout: float

    @staticmethod
    def _base_url(conn: Connection) -> str:
        host = (conn.host or "").strip()
        if not host:
            raise PolarisConnectionError(f"Connection {conn.conn_id!r}: Host (the Polaris URL) is empty.")
        if "://" not in host:
            host = f"https://{host}"
        parts = urlsplit(host)
        netloc = parts.netloc
        if conn.port and parts.port is None:
            netloc = f"{netloc}:{conn.port}"
        return urlunsplit((parts.scheme, netloc, parts.path.rstrip("/"), "", ""))

    @classmethod
    def from_connection(cls, conn: Connection) -> PolarisConnectionConfig:
        extra = conn.extra_dejson or {}

        def opt(key: str) -> str | None:
            value = extra.get(key)
            return str(value).strip() or None if value is not None else None

        conn_id = conn.conn_id
        auth_type = (opt("auth_type") or AUTH_INTERNAL).lower()
        if auth_type not in AUTH_TYPES:
            raise PolarisConnectionError(
                f"Connection {conn_id!r}: unknown auth_type {auth_type!r}; expected one of {AUTH_TYPES}."
            )
        client_auth_method = (opt("client_auth_method") or "client_secret_basic").lower()
        if client_auth_method not in CLIENT_AUTH_METHODS:
            raise PolarisConnectionError(
                f"Connection {conn_id!r}: unknown client_auth_method {client_auth_method!r}; "
                f"expected one of {CLIENT_AUTH_METHODS}."
            )

        base_url = cls._base_url(conn)
        catalog_url = base_url + "/" + (opt("catalog_path") or DEFAULT_CATALOG_PATH).strip("/")
        management_url = base_url + "/" + (opt("management_path") or DEFAULT_MANAGEMENT_PATH).strip("/")
        login, password = conn.login or None, conn.password or None
        scope, token_url = opt("scope"), opt("oauth2_server_uri")

        if auth_type == AUTH_TOKEN:
            if not password:
                raise PolarisConnectionError(
                    f"Connection {conn_id!r}: auth_type 'token' needs the bearer token in Password."
                )
            client_id = client_secret = None
            token, scope, token_url = password, None, None
        else:
            if not (login and password):
                missing = "Client ID (Login)" if not login else "Client Secret (Password)"
                raise PolarisConnectionError(
                    f"Connection {conn_id!r}: auth_type {auth_type!r} needs both Client ID (Login) and "
                    f"Client Secret (Password); {missing} is empty."
                )
            client_id, client_secret, token = login, password, None
            if auth_type == AUTH_INTERNAL:
                scope = scope or DEFAULT_SCOPE
                bad = [
                    s
                    for s in scope.split()
                    if not s.startswith(PRINCIPAL_ROLE_PREFIX) or s == "PRINCIPAL_ROLE:"
                ]
                if bad:
                    raise PolarisConnectionError(
                        f"Connection {conn_id!r}: scope entries must look like 'PRINCIPAL_ROLE:<name>' "
                        f"(or PRINCIPAL_ROLE:ALL), separated by spaces; got {bad}."
                    )
                token_url = token_url or catalog_url + INTERNAL_TOKEN_PATH
            elif not token_url:
                raise PolarisConnectionError(
                    f"Connection {conn_id!r}: auth_type 'oidc' needs oauth2_server_uri, the identity "
                    "provider's token endpoint."
                )

        timeout_value = extra.get("timeout")
        try:
            timeout = float(timeout_value) if timeout_value not in (None, "") else DEFAULT_TIMEOUT
        except (TypeError, ValueError):
            raise PolarisConnectionError(
                f"Connection {conn_id!r}: timeout must be a number of seconds."
            ) from None

        return cls(
            conn_id=conn_id,
            base_url=base_url,
            auth_type=auth_type,
            client_id=client_id,
            client_secret=client_secret,
            token=token,
            realm=opt("realm"),
            realm_header=opt("realm_header") or DEFAULT_REALM_HEADER,
            scope=scope,
            token_url=token_url,
            audience=opt("audience") if auth_type == AUTH_OIDC else None,
            resource=opt("resource") if auth_type == AUTH_OIDC else None,
            client_auth_method=client_auth_method,
            default_catalog=opt("default_catalog"),
            verify=_as_bool_or_path(extra.get("verify")),
            catalog_url=catalog_url,
            management_url=management_url,
            timeout=timeout,
        )

    @property
    def realm_headers(self) -> dict[str, str]:
        """The realm header to send to Polaris, or nothing when no realm is configured."""
        return {self.realm_header: self.realm} if self.realm else {}


class PolarisHook(BaseHook):
    """
    Interact with `Apache Polaris <https://polaris.apache.org/>`__.

    Owns authentication for the ``polaris`` connection: it gets a bearer token (from the Polaris
    token endpoint, an external OIDC identity provider, or the connection itself), caches it per
    hook instance, refreshes it shortly before it expires, and retries a call once with a fresh
    token when Polaris answers 401. Every request carries the realm header when a realm is set.

    API calls go through the clients generated in the official ``apache-polaris`` SDK.
    :class:`PolarisManagementHook` and :class:`PolarisCatalogHook` add typed helpers on top.

    .. seealso::
        :ref:`howto/connection:polaris` for the connection fields and the three auth types.

    :param polaris_conn_id: :ref:`Polaris connection id <howto/connection:polaris>`.
    """

    conn_name_attr = "polaris_conn_id"
    default_conn_name = "polaris_default"
    conn_type = "polaris"
    hook_name = "Apache Polaris"

    def __init__(self, polaris_conn_id: str = default_conn_name, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.polaris_conn_id = polaris_conn_id
        self._token: str | None = None
        self._token_expires_at = 0.0  # time.monotonic() deadline, refresh margin already applied
        self._token_lock = threading.Lock()

    # ---- Connection ---------------------------------------------------------------------------

    @cached_property
    def config(self) -> PolarisConnectionConfig:
        """The validated connection; raises :class:`PolarisConnectionError` if it is misconfigured."""
        conn = self.get_connection(self.polaris_conn_id)
        config = PolarisConnectionConfig.from_connection(conn)
        if config.verify is False:
            self.log.warning(
                "Connection %r disables TLS certificate verification (verify=false).", self.polaris_conn_id
            )
        return config

    def resolve_catalog(self, catalog: str | None) -> str:
        """Return ``catalog``, or the connection's ``default_catalog`` when it is not given."""
        resolved = catalog or self.config.default_catalog
        if not resolved:
            raise PolarisConnectionError(
                "No catalog given, and connection "
                f"{self.polaris_conn_id!r} has no default_catalog in its extras."
            )
        return resolved

    # ---- Tokens -------------------------------------------------------------------------------

    def get_token(self, force_refresh: bool = False) -> str:
        """
        Return a bearer token for Polaris, fetching or refreshing it when needed.

        For ``auth_type=token`` this is the token stored on the connection, which is never
        refreshed. Otherwise the token is cached on this hook instance until shortly before it
        expires. Tokens are masked in task logs and never written anywhere else.

        :param force_refresh: Fetch a new token even if the cached one has not expired.
        """
        config = self.config
        if config.auth_type == AUTH_TOKEN:
            return cast("str", config.token)  # validated by PolarisConnectionConfig
        with self._token_lock:
            if force_refresh or self._token is None or time.monotonic() >= self._token_expires_at:
                self._token, self._token_expires_at = self._fetch_token()
            return self._token

    def _fetch_token(self) -> tuple[str, float]:
        """Run the OAuth2 client-credentials grant; return ``(token, monotonic refresh deadline)``."""
        config = self.config
        # PolarisConnectionConfig guarantees these for auth types other than "token".
        token_url, client_id, client_secret = cast(
            "tuple[str, str, str]", (config.token_url, config.client_id, config.client_secret)
        )
        data: dict[str, str] = {"grant_type": "client_credentials"}
        for key, value in (
            ("scope", config.scope),
            ("audience", config.audience),
            ("resource", config.resource),
        ):
            if value:
                data[key] = value
        auth: tuple[str, str] | None = None
        if config.client_auth_method == "client_secret_basic":
            auth = (client_id, client_secret)
        else:
            data["client_id"], data["client_secret"] = client_id, client_secret
        headers = {"Accept": "application/json"}
        if config.auth_type == AUTH_INTERNAL:
            # Polaris tokens are realm-bound; the identity provider never sees Polaris headers.
            headers.update(config.realm_headers)

        try:
            response = requests.post(
                token_url,
                data=data,
                headers=headers,
                auth=auth,
                timeout=config.timeout,
                verify=config.verify,
            )
        except requests.RequestException as e:
            raise PolarisAuthenticationError(
                f"Token request to {config.token_url} failed: {e}", retryable=True
            ) from e

        if response.status_code != 200:
            raise PolarisAuthenticationError(
                self._token_error_message(response), retryable=is_retryable_status(response.status_code)
            )
        try:
            payload = response.json()
            token = payload["access_token"]
        except (ValueError, KeyError, TypeError):
            raise PolarisAuthenticationError(
                f"Token endpoint {config.token_url} returned HTTP 200 without an access_token."
            ) from None
        mask_secret(token)

        expires_in = payload.get("expires_in")
        if expires_in is not None:
            lifetime = float(expires_in)
        elif (exp := _jwt_expiry(token)) is not None:
            lifetime = exp - time.time()
        else:
            lifetime = FALLBACK_TOKEN_TTL
        margin = min(TOKEN_REFRESH_MARGIN, lifetime / 2)
        return token, time.monotonic() + max(lifetime - margin, 0)

    def _token_error_message(self, response: requests.Response) -> str:
        config = self.config
        message, error_type = _error_details(response.text)
        status = response.status_code
        prefix = f"Token request to {config.token_url} failed with HTTP {status}"
        detail = f" ({error_type}: {message})" if error_type and message != error_type else f" ({message})"
        prefix += detail if message else ""
        if error_type == "invalid_scope":
            hint = (
                "Check the scope extra: space-separated PRINCIPAL_ROLE:<name> entries "
                "(or PRINCIPAL_ROLE:ALL)."
            )
        elif error_type in ("invalid_client", "unauthorized_client"):
            hint = (
                "Check Client ID (Login) and Client Secret (Password); a reset invalidates the old secret "
                "immediately. For an identity provider, also check client_auth_method."
            )
        elif status == 501:
            hint = (
                "This Polaris realm uses external authentication, so its token endpoint is disabled. "
                "Use auth_type 'oidc' with your identity provider's token endpoint."
            )
        elif status == 404 and error_type == REALM_ERROR_TYPE:
            hint = self._realm_hint()
        else:
            hint = ""
        return f"{prefix}. {hint}".strip()

    def _realm_hint(self) -> str:
        realm = self.config.realm
        sent = f"realm {realm!r} in header {self.config.realm_header!r}" if realm else "no realm header"
        return (
            f"Polaris rejected the realm: the connection sent {sent}. Set the realm extra to a realm the "
            "server knows, and realm_header if the server uses a non-default header name."
        )

    # ---- SDK clients --------------------------------------------------------------------------

    def _configure(self, configuration: CatalogConfiguration | ManagementConfiguration) -> None:
        verify = self.config.verify
        configuration.verify_ssl = verify is not False
        if isinstance(verify, str):
            configuration.ssl_ca_cert = verify

    def _realm_client_kwargs(self) -> dict[str, str]:
        if not self.config.realm:
            return {}
        return {"header_name": self.config.realm_header, "header_value": self.config.realm}

    @cached_property
    def _management_client(self) -> ManagementApiClient:
        configuration = ManagementConfiguration(host=self.config.management_url)
        self._configure(configuration)
        return ManagementApiClient(configuration, **self._realm_client_kwargs())

    @cached_property
    def _catalog_client(self) -> CatalogApiClient:
        configuration = CatalogConfiguration(host=self.config.catalog_url)
        self._configure(configuration)
        return CatalogApiClient(configuration, **self._realm_client_kwargs())

    @cached_property
    def management_api(self) -> PolarisDefaultApi:
        """
        The SDK's Management API client. Call it through :meth:`call` to get token handling.

        Typed helpers for common operations live on :class:`PolarisManagementHook`.
        """
        return PolarisDefaultApi(self._management_client)

    @cached_property
    def policy_api(self) -> PolicyAPI:
        """The SDK's Polaris policy API client. Call it through :meth:`call`."""
        return PolicyAPI(self._catalog_client)

    @cached_property
    def iceberg_catalog_api(self) -> IcebergCatalogAPI:
        """The SDK's Iceberg REST catalog client (namespaces, tables). Call it through :meth:`call`."""
        return IcebergCatalogAPI(self._catalog_client)

    @cached_property
    def iceberg_configuration_api(self) -> IcebergConfigurationAPI:
        """The SDK's Iceberg REST config endpoint client. Call it through :meth:`call`."""
        return IcebergConfigurationAPI(self._catalog_client)

    @cached_property
    def polaris_catalog_api(self) -> CatalogAPI:
        """The SDK's Polaris catalog client (adds notifications). Call it through :meth:`call`."""
        return CatalogAPI(self._catalog_client)

    def get_conn(self) -> PolarisDefaultApi:
        """Return the Management API client (same object as :attr:`management_api`)."""
        return self.management_api

    def call(self, method: Callable[..., _T], *args: Any, **kwargs: Any) -> _T:
        """
        Call an SDK API method with a valid token, the connection timeout and error translation.

        Example: ``hook.call(hook.management_api.get_catalog, "analytics")``.

        On HTTP 401 the token is refreshed and the call retried once (except for
        ``auth_type=token``, which has nothing to refresh). SDK errors are translated into
        :class:`~airflow.providers.apache.polaris.exceptions.PolarisError` subclasses.
        """
        kwargs.setdefault("_request_timeout", self.config.timeout)
        refreshed = False
        while True:
            token = self.get_token(force_refresh=refreshed)
            self._management_client.configuration.access_token = token
            self._catalog_client.configuration.access_token = token
            try:
                return method(*args, **kwargs)
            except _SDK_API_EXCEPTIONS as e:
                if e.status == 401 and not refreshed and self.config.auth_type != AUTH_TOKEN:
                    self.log.info("Polaris returned 401; refreshing the token and retrying once.")
                    refreshed = True
                    continue
                raise self._translate(e) from e

    def _translate(self, e: CatalogApiException | ManagementApiException) -> Exception:
        status = e.status or 0
        message, error_type = _error_details(e.body)
        message = message or e.reason or "no error message"
        if status == 401:
            if self.config.auth_type == AUTH_TOKEN:
                hint = (
                    "The bearer token in Password is invalid or has expired; "
                    "auth_type 'token' cannot refresh it."
                )
            else:
                hint = (
                    "A fresh token was rejected. Check that the principal exists in this realm and holds "
                    "every "
                    f"role in scope ({self.config.scope or 'from the identity provider'})."
                )
            return PolarisAuthenticationError(f"Polaris returned HTTP 401: {message}. {hint}")
        if status == 404 and error_type == REALM_ERROR_TYPE:
            return PolarisAuthenticationError(f"Polaris returned HTTP 404: {message}. {self._realm_hint()}")
        if status == 403 and "rotate" in message.lower():
            return PolarisAuthenticationError(
                f"Polaris returned HTTP 403: {message}. This principal was created with "
                "credentialRotationRequired: rotate its credentials, then update the connection's Password."
            )
        error_cls = {403: PolarisForbiddenError, 404: PolarisNotFoundError, 409: PolarisConflictError}.get(
            status, PolarisApiError
        )
        return error_cls(status, message, error_type)

    # ---- Test connection ----------------------------------------------------------------------

    def test_connection(self) -> tuple[bool, str]:
        """
        Check configuration, authentication and role activation with as few calls as possible.

        A token alone proves little: Polaris checks the requested principal roles only when the
        token is used. So after getting a token this makes one API call. With ``default_catalog``
        it reads that catalog's config; otherwise it lists catalogs, where an HTTP 403 still
        counts as success because it means authentication worked.
        """
        try:
            config = self.config
            self.get_token()
            if config.default_catalog:
                self.call(self.iceberg_configuration_api.get_config, warehouse=config.default_catalog)
                return True, f"Authenticated and read the config of catalog {config.default_catalog!r}."
            try:
                self.call(self.management_api.list_catalogs)
            except PolarisForbiddenError:
                return True, (
                    "Authenticated. The principal lacks the privilege to list catalogs (HTTP 403), "
                    "which is fine for catalog-scoped connections; set default_catalog to test catalog "
                    "access."
                )
            return True, "Authenticated and listed catalogs."
        except Exception as e:  # report any failure in the UI instead of raising
            return False, str(e)

    # ---- Engine configuration -----------------------------------------------------------------

    def get_iceberg_rest_properties(
        self, catalog: str | None = None, engine: Literal["spark", "trino"] = "spark"
    ) -> dict[str, str]:
        """
        Iceberg REST catalog properties that point an engine at Polaris with this connection's auth.

        ``engine="spark"`` returns Iceberg Java client properties (``uri``, ``warehouse``,
        ``header.<realm header>``, ...). Prefix each key with ``spark.sql.catalog.<name>.`` and add
        ``type=rest`` / the catalog implementation as your Spark setup requires.

        ``engine="trino"`` returns the same settings under Trino's ``iceberg.rest-catalog.*``
        names, for whoever manages Trino's catalog configuration (Trino does not take them per
        query).

        Authentication: the engine gets a short-lived **token**, never the client secret. With
        ``auth_type=internal`` the Iceberg Java client keeps that token fresh through Polaris token
        exchange, so long jobs keep working. With ``auth_type=oidc`` the token cannot be refreshed
        through Polaris, so jobs must finish before it expires.

        :param catalog: Polaris catalog (the warehouse). Defaults to the connection's
            ``default_catalog``.
        :param engine: ``"spark"`` or ``"trino"``.
        """
        config = self.config
        warehouse = self.resolve_catalog(catalog)
        token = self.get_token()
        if engine == "spark":
            props = {"uri": config.catalog_url, "warehouse": warehouse, "token": token}
            if config.auth_type == AUTH_INTERNAL:
                props["oauth2-server-uri"] = config.token_url or ""
            if config.realm:
                props[f"header.{config.realm_header}"] = config.realm
            return props
        if engine == "trino":
            props = {
                "iceberg.rest-catalog.uri": config.catalog_url,
                "iceberg.rest-catalog.warehouse": warehouse,
                "iceberg.rest-catalog.security": "OAUTH2",
                "iceberg.rest-catalog.oauth2.token": token,
            }
            if config.auth_type == AUTH_INTERNAL:
                props["iceberg.rest-catalog.oauth2.server-uri"] = config.token_url or ""
            if config.realm:
                props["iceberg.rest-catalog.http-headers"] = f"{config.realm_header}: {config.realm}"
            return props
        raise ValueError(f"engine must be 'spark' or 'trino', got {engine!r}")

    @staticmethod
    def _iter_pages(fetch: Callable[[str | None], tuple[list[_T], str | None]]) -> Iterator[_T]:
        page_token: str | None = None
        while True:
            items, page_token = fetch(page_token)
            yield from items
            if not page_token:
                return


class PolarisManagementHook(PolarisHook):
    """
    Typed helpers for the Polaris Management API (``/api/management/v1``).

    Create methods take ``if_exists`` and delete/revoke methods take ``if_missing``
    (``"fail"`` or ``"skip"``), so callers can make steps idempotent and safe to retry.
    Entities may be passed as SDK models or as plain dicts in Polaris's JSON shape.

    :param polaris_conn_id: :ref:`Polaris connection id <howto/connection:polaris>`.
    """

    # ---- Catalogs -----------------------------------------------------------------------------

    def list_catalogs(self) -> list[Catalog]:
        """Return all catalogs visible to the principal."""
        return self.call(self.management_api.list_catalogs).catalogs

    def get_catalog(self, catalog_name: str) -> Catalog:
        """Return one catalog."""
        return self.call(self.management_api.get_catalog, catalog_name)

    def create_catalog(self, catalog: Catalog | dict[str, Any], if_exists: IfExists = "fail") -> Catalog:
        """
        Create a catalog.

        :param catalog: The catalog, e.g. ``{"type": "INTERNAL", "name": "analytics", "properties":
            {"default-base-location": "s3://bucket/analytics"}, "storageConfigInfo": {"storageType":
            "S3", "roleArn": "...", "allowedLocations": ["s3://bucket/"]}}``.
        :param if_exists: ``"skip"`` returns the existing catalog instead of failing. The existing
            catalog is not compared with or updated to ``catalog``.
        """
        model = catalog if isinstance(catalog, Catalog) else _from_dict(Catalog, catalog)
        try:
            return self.call(self.management_api.create_catalog, CreateCatalogRequest(catalog=model))
        except PolarisConflictError:
            if if_exists == "skip":
                self.log.info("Catalog %r already exists; skipping.", model.name)
                return self.get_catalog(model.name)
            raise

    def update_catalog(
        self,
        catalog_name: str,
        properties: dict[str, str] | None = None,
        storage_config_info: StorageConfigInfo | dict[str, Any] | None = None,
        replace_properties: bool = False,
    ) -> Catalog:
        """
        Update a catalog's properties and/or storage configuration.

        Reads the current entity version first, as Polaris requires for optimistic concurrency.

        :param properties: Properties to set. Merged into the existing ones unless
            ``replace_properties`` is true.
        :param storage_config_info: New storage configuration, if it should change.
        :param replace_properties: Replace all properties instead of merging.
        """
        current = self.get_catalog(catalog_name)
        merged: dict[str, str] | None = None
        if properties is not None:
            existing = (
                {} if replace_properties else (current.properties.to_dict() if current.properties else {})
            )
            merged = {**existing, **properties}
        storage = (
            StorageConfigInfo.from_dict(storage_config_info)
            if isinstance(storage_config_info, dict)
            else storage_config_info
        )
        request = UpdateCatalogRequest(
            current_entity_version=current.entity_version, properties=merged, storage_config_info=storage
        )
        return self.call(self.management_api.update_catalog, catalog_name, request)

    def delete_catalog(self, catalog_name: str, if_missing: IfMissing = "fail") -> bool:
        """
        Delete a catalog. Polaris refuses to delete a catalog that still contains entities.

        :return: ``True`` if deleted, ``False`` if it was missing and ``if_missing="skip"``.
        """
        return self._delete(lambda: self.call(self.management_api.delete_catalog, catalog_name), if_missing)

    # ---- Principals ---------------------------------------------------------------------------

    def list_principals(self) -> list[Principal]:
        """Return all principals."""
        return self.call(self.management_api.list_principals).principals

    def get_principal(self, principal_name: str) -> Principal:
        """Return one principal (never includes credentials)."""
        return self.call(self.management_api.get_principal, principal_name)

    def create_principal(
        self,
        principal_name: str,
        properties: dict[str, str] | None = None,
        credential_rotation_required: bool = False,
        if_exists: IfExists = "fail",
    ) -> Principal:
        """
        Create a principal and return it **without** its credentials.

        Polaris returns the new principal's client secret exactly once, in this response. The
        hook discards it: this provider never hands secrets to task code, XCom or logs. Use this
        for principals that authenticate through an external identity provider, or issue
        credentials for it out of band (for example with the Polaris CLI's ``principals reset``).

        :param if_exists: ``"skip"`` returns the existing principal instead of failing.
        """
        request = CreatePrincipalRequest(
            principal=Principal(name=principal_name, properties=properties),
            credential_rotation_required=credential_rotation_required,
        )
        try:
            created: PrincipalWithCredentials = self.call(self.management_api.create_principal, request)
        except PolarisConflictError:
            if if_exists == "skip":
                self.log.info("Principal %r already exists; skipping.", principal_name)
                return self.get_principal(principal_name)
            raise
        if created.credentials is not None and created.credentials.client_secret is not None:
            mask_secret(created.credentials.client_secret.get_secret_value())
        return created.principal

    def delete_principal(self, principal_name: str, if_missing: IfMissing = "fail") -> bool:
        """Delete a principal. Returns ``False`` if it was missing and ``if_missing="skip"``."""
        return self._delete(
            lambda: self.call(self.management_api.delete_principal, principal_name), if_missing
        )

    # ---- Principal roles ----------------------------------------------------------------------

    def list_principal_roles(self) -> list[PrincipalRole]:
        """Return all principal roles."""
        return self.call(self.management_api.list_principal_roles).roles

    def create_principal_role(
        self, role_name: str, properties: dict[str, str] | None = None, if_exists: IfExists = "fail"
    ) -> PrincipalRole:
        """Create a principal role. ``if_exists="skip"`` returns the existing one."""
        request = CreatePrincipalRoleRequest(
            principal_role=PrincipalRole(name=role_name, properties=properties)
        )
        try:
            return self.call(self.management_api.create_principal_role, request)
        except PolarisConflictError:
            if if_exists == "skip":
                self.log.info("Principal role %r already exists; skipping.", role_name)
                return self.call(self.management_api.get_principal_role, role_name)
            raise

    def delete_principal_role(self, role_name: str, if_missing: IfMissing = "fail") -> bool:
        """Delete a principal role. Returns ``False`` if it was missing and ``if_missing="skip"``."""
        return self._delete(
            lambda: self.call(self.management_api.delete_principal_role, role_name), if_missing
        )

    def assign_principal_role(self, principal_name: str, role_name: str) -> None:
        """Assign a principal role to a principal. Assigning an already-assigned role is a no-op."""
        request = GrantPrincipalRoleRequest(principal_role=PrincipalRole(name=role_name))
        self._ignore_conflict(
            lambda: self.call(self.management_api.assign_principal_role, principal_name, request)
        )

    def revoke_principal_role(
        self, principal_name: str, role_name: str, if_missing: IfMissing = "fail"
    ) -> bool:
        """Revoke a principal role from a principal."""
        return self._delete(
            lambda: self.call(self.management_api.revoke_principal_role, principal_name, role_name),
            if_missing,
        )

    # ---- Catalog roles ------------------------------------------------------------------------

    def list_catalog_roles(self, catalog_name: str) -> list[CatalogRole]:
        """Return the catalog roles of a catalog."""
        return self.call(self.management_api.list_catalog_roles, catalog_name).roles

    def create_catalog_role(
        self,
        catalog_name: str,
        role_name: str,
        properties: dict[str, str] | None = None,
        if_exists: IfExists = "fail",
    ) -> CatalogRole:
        """Create a catalog role in a catalog. ``if_exists="skip"`` returns the existing one."""
        request = CreateCatalogRoleRequest(catalog_role=CatalogRole(name=role_name, properties=properties))
        try:
            return self.call(self.management_api.create_catalog_role, catalog_name, request)
        except PolarisConflictError:
            if if_exists == "skip":
                self.log.info(
                    "Catalog role %r in catalog %r already exists; skipping.", role_name, catalog_name
                )
                return self.call(self.management_api.get_catalog_role, catalog_name, role_name)
            raise

    def delete_catalog_role(self, catalog_name: str, role_name: str, if_missing: IfMissing = "fail") -> bool:
        """Delete a catalog role. Returns ``False`` if it was missing and ``if_missing="skip"``."""
        return self._delete(
            lambda: self.call(self.management_api.delete_catalog_role, catalog_name, role_name), if_missing
        )

    def assign_catalog_role(
        self, principal_role_name: str, catalog_name: str, catalog_role_name: str
    ) -> None:
        """Assign a catalog role to a principal role. Assigning an already-assigned role is a no-op."""
        request = GrantCatalogRoleRequest(catalog_role=CatalogRole(name=catalog_role_name))
        self._ignore_conflict(
            lambda: self.call(
                self.management_api.assign_catalog_role_to_principal_role,
                principal_role_name,
                catalog_name,
                request,
            )
        )

    def revoke_catalog_role(
        self,
        principal_role_name: str,
        catalog_name: str,
        catalog_role_name: str,
        if_missing: IfMissing = "fail",
    ) -> bool:
        """Revoke a catalog role from a principal role."""
        return self._delete(
            lambda: self.call(
                self.management_api.revoke_catalog_role_from_principal_role,
                principal_role_name,
                catalog_name,
                catalog_role_name,
            ),
            if_missing,
        )

    # ---- Grants -------------------------------------------------------------------------------

    @staticmethod
    def _grant(grant: GrantResource | dict[str, Any]) -> GrantResource:
        return grant if isinstance(grant, GrantResource) else _from_dict(GrantResource, grant)

    def list_grants(self, catalog_name: str, catalog_role_name: str) -> list[GrantResource]:
        """Return the privileges granted to a catalog role."""
        return self.call(
            self.management_api.list_grants_for_catalog_role, catalog_name, catalog_role_name
        ).grants

    def add_grant(
        self, catalog_name: str, catalog_role_name: str, grant: GrantResource | dict[str, Any]
    ) -> None:
        """
        Grant a privilege to a catalog role. Granting an existing privilege is a no-op in Polaris.

        :param grant: e.g. ``{"type": "catalog", "privilege": "TABLE_READ_DATA"}`` or
            ``{"type": "namespace", "namespace": ["sales"], "privilege": "TABLE_WRITE_DATA"}``.
            Types: ``catalog``, ``namespace``, ``table`` (adds ``tableName``), ``view``
            (``viewName``), ``policy`` (``policyName``).
        """
        request = AddGrantRequest(grant=self._grant(grant))
        self.call(self.management_api.add_grant_to_catalog_role, catalog_name, catalog_role_name, request)

    def revoke_grant(
        self,
        catalog_name: str,
        catalog_role_name: str,
        grant: GrantResource | dict[str, Any],
        cascade: bool = False,
        if_missing: IfMissing = "fail",
    ) -> bool:
        """Revoke a privilege from a catalog role; ``cascade`` also revokes it on sub-resources."""
        request = RevokeGrantRequest(grant=self._grant(grant))
        return self._delete(
            lambda: self.call(
                self.management_api.revoke_grant_from_catalog_role,
                catalog_name,
                catalog_role_name,
                cascade=cascade,
                revoke_grant_request=request,
            ),
            if_missing,
        )

    # ---- Helpers ------------------------------------------------------------------------------

    def _delete(self, action: Callable[[], Any], if_missing: IfMissing) -> bool:
        try:
            action()
        except PolarisNotFoundError:
            if if_missing == "skip":
                self.log.info("Entity not found; nothing to delete or revoke.")
                return False
            raise
        return True

    def _ignore_conflict(self, action: Callable[[], Any]) -> None:
        try:
            action()
        except PolarisConflictError:
            self.log.info("Already assigned; nothing to do.")


class PolarisCatalogHook(PolarisHook):
    """
    Helpers for Polaris-only catalog APIs (policies, notifications), plus engine configuration.

    The Iceberg REST data plane (tables, snapshots, scans) belongs to the Iceberg provider and
    pyiceberg; :meth:`get_iceberg_catalog` returns a pyiceberg catalog configured with this
    connection's auth, realm and TLS settings.

    Namespaces are given as ``"a.b"`` or ``["a", "b"]`` (use the list form for names with dots).

    :param polaris_conn_id: :ref:`Polaris connection id <howto/connection:polaris>`.
    """

    # ---- Namespaces and tables ----------------------------------------------------------------

    def list_namespaces(
        self, catalog: str | None = None, parent: str | Sequence[str] | None = None
    ) -> list[list[str]]:
        """Return the namespaces directly under ``parent`` (or the top level)."""
        prefix = self.resolve_catalog(catalog)
        encoded_parent = encode_namespace(parent) if parent else None

        def fetch(page_token: str | None) -> tuple[list[list[str]], str | None]:
            response = self.call(
                self.iceberg_catalog_api.list_namespaces, prefix, page_token=page_token, parent=encoded_parent
            )
            return list(response.namespaces or []), response.next_page_token

        return list(self._iter_pages(fetch))

    def list_tables(
        self, namespace: str | Sequence[str], catalog: str | None = None
    ) -> list[TableIdentifier]:
        """Return the tables in a namespace (follows pagination)."""
        prefix, encoded = self.resolve_catalog(catalog), encode_namespace(namespace)

        def fetch(page_token: str | None) -> tuple[list[TableIdentifier], str | None]:
            response = self.call(self.iceberg_catalog_api.list_tables, prefix, encoded, page_token=page_token)
            return list(response.identifiers or []), response.next_page_token

        return list(self._iter_pages(fetch))

    def get_table_location(
        self, namespace: str | Sequence[str], table: str, catalog: str | None = None
    ) -> str | None:
        """Return a table's base location, without vending storage credentials."""
        result = self.call(
            self.iceberg_catalog_api.load_table,
            self.resolve_catalog(catalog),
            encode_namespace(namespace),
            table,
            snapshots="refs",
        )
        return result.metadata.location if result.metadata else None

    # ---- Policies -----------------------------------------------------------------------------

    @staticmethod
    def _content(content: str | dict[str, Any] | None) -> str | None:
        return json.dumps(content) if isinstance(content, dict) else content

    def list_policies(
        self, namespace: str | Sequence[str], catalog: str | None = None, policy_type: str | None = None
    ) -> list[PolicyIdentifier]:
        """Return the identifiers of the policies defined in a namespace (follows pagination)."""
        prefix, encoded = self.resolve_catalog(catalog), encode_namespace(namespace)

        def fetch(page_token: str | None) -> tuple[list[PolicyIdentifier], str | None]:
            response = self.call(
                self.policy_api.list_policies, prefix, encoded, page_token=page_token, policy_type=policy_type
            )
            return list(response.identifiers or []), response.next_page_token

        return list(self._iter_pages(fetch))

    def load_policy(
        self, namespace: str | Sequence[str], policy_name: str, catalog: str | None = None
    ) -> Policy:
        """Return one policy."""
        response = self.call(
            self.policy_api.load_policy,
            self.resolve_catalog(catalog),
            encode_namespace(namespace),
            policy_name,
        )
        return _policy(response)

    def create_policy(
        self,
        namespace: str | Sequence[str],
        policy_name: str,
        policy_type: str,
        content: str | dict[str, Any] | None = None,
        description: str | None = None,
        catalog: str | None = None,
        if_exists: Literal["fail", "skip", "update"] = "fail",
    ) -> Policy:
        """
        Create a policy in a namespace.

        :param policy_type: e.g. ``system.snapshot-expiry`` or ``system.data-compaction``.
        :param content: Policy content as a dict or JSON string; Polaris validates it against the
            type's schema.
        :param if_exists: ``"skip"`` returns the existing policy unchanged; ``"update"`` updates
            its content and description when they differ.
        """
        prefix, encoded = self.resolve_catalog(catalog), encode_namespace(namespace)
        request = CreatePolicyRequest(
            name=policy_name, type=policy_type, description=description, content=self._content(content)
        )
        try:
            response = self.call(self.policy_api.create_policy, prefix, encoded, request)
        except PolarisConflictError:
            if if_exists == "fail":
                raise
            existing = self.load_policy(namespace, policy_name, catalog)
            if if_exists == "update":
                return self.update_policy(namespace, policy_name, content, description, catalog, existing)
            self.log.info("Policy %r already exists; skipping.", policy_name)
            return existing
        return _policy(response)

    def update_policy(
        self,
        namespace: str | Sequence[str],
        policy_name: str,
        content: str | dict[str, Any] | None = None,
        description: str | None = None,
        catalog: str | None = None,
        current: Policy | None = None,
    ) -> Policy:
        """Update a policy's content/description; a no-op when nothing changes."""
        current = current or self.load_policy(namespace, policy_name, catalog)
        new_content = self._content(content)
        unchanged_content = new_content is None or (
            current.content is not None and json.loads(current.content) == json.loads(new_content)
        )
        if unchanged_content and (description is None or description == current.description):
            self.log.info("Policy %r is already up to date.", policy_name)
            return current
        request = UpdatePolicyRequest(
            description=description, content=new_content, current_policy_version=current.version
        )
        response = self.call(
            self.policy_api.update_policy,
            self.resolve_catalog(catalog),
            encode_namespace(namespace),
            policy_name,
            request,
        )
        return _policy(response)

    def drop_policy(
        self,
        namespace: str | Sequence[str],
        policy_name: str,
        catalog: str | None = None,
        detach_all: bool = False,
        if_missing: IfMissing = "fail",
    ) -> bool:
        """Drop a policy; ``detach_all`` detaches it from all targets first."""
        try:
            self.call(
                self.policy_api.drop_policy,
                self.resolve_catalog(catalog),
                encode_namespace(namespace),
                policy_name,
                detach_all=detach_all,
            )
        except PolarisNotFoundError:
            if if_missing == "skip":
                return False
            raise
        return True

    @staticmethod
    def _target(target: dict[str, Any] | PolicyAttachmentTarget) -> PolicyAttachmentTarget:
        if isinstance(target, PolicyAttachmentTarget):
            return target
        return PolicyAttachmentTarget(type=target["type"], path=target.get("path"))

    def attach_policy(
        self,
        namespace: str | Sequence[str],
        policy_name: str,
        target: dict[str, Any] | PolicyAttachmentTarget,
        parameters: dict[str, str] | None = None,
        catalog: str | None = None,
    ) -> None:
        """
        Attach a policy to a catalog, namespace or table. Re-attaching is a no-op.

        :param target: ``{"type": "catalog"}``, ``{"type": "namespace", "path": ["sales"]}`` or
            ``{"type": "table-like", "path": ["sales", "orders"]}``.
        """
        request = AttachPolicyRequest(target=self._target(target), parameters=parameters)
        try:
            self.call(
                self.policy_api.attach_policy,
                self.resolve_catalog(catalog),
                encode_namespace(namespace),
                policy_name,
                request,
            )
        except PolarisConflictError:
            self.log.info("Policy %r is already attached to %s.", policy_name, target)

    def detach_policy(
        self,
        namespace: str | Sequence[str],
        policy_name: str,
        target: dict[str, Any] | PolicyAttachmentTarget,
        catalog: str | None = None,
        if_missing: IfMissing = "fail",
    ) -> bool:
        """Detach a policy from a target."""
        request = DetachPolicyRequest(target=self._target(target))
        try:
            self.call(
                self.policy_api.detach_policy,
                self.resolve_catalog(catalog),
                encode_namespace(namespace),
                policy_name,
                request,
            )
        except PolarisNotFoundError:
            if if_missing == "skip":
                return False
            raise
        return True

    def get_applicable_policies(
        self,
        catalog: str | None = None,
        namespace: str | Sequence[str] | None = None,
        table: str | None = None,
        policy_type: str | None = None,
    ) -> list[ApplicablePolicy]:
        """
        Return the policies in effect on a catalog, namespace or table, inheritance resolved.

        :param namespace: Omit for the catalog itself.
        :param table: Table name within ``namespace``; omit for the namespace itself.
        :param policy_type: Only return policies of this type.
        """
        if table and not namespace:
            raise ValueError("table needs a namespace")
        prefix = self.resolve_catalog(catalog)
        encoded = encode_namespace(namespace) if namespace else None

        def fetch(page_token: str | None) -> tuple[list[ApplicablePolicy], str | None]:
            response = self.call(
                self.policy_api.get_applicable_policies,
                prefix,
                page_token=page_token,
                namespace=encoded,
                target_name=table,
                policy_type=policy_type,
            )
            return list(response.applicable_policies or []), response.next_page_token

        return list(self._iter_pages(fetch))

    # ---- Notifications ------------------------------------------------------------------------

    def send_notification(
        self,
        namespace: str | Sequence[str],
        table: str,
        notification: NotificationRequest | dict[str, Any],
        catalog: str | None = None,
    ) -> None:
        """
        Notify Polaris of a change to a table managed outside Polaris (external catalogs).

        :param notification: e.g. ``{"notification-type": "UPDATE", "payload": {"table-name": ...,
            "timestamp": ..., "table-uuid": ..., "metadata-location": ...}}``.
        """
        request = (
            notification
            if isinstance(notification, NotificationRequest)
            else NotificationRequest.from_dict(notification)
        )
        self.call(
            self.polaris_catalog_api.send_notification,
            self.resolve_catalog(catalog),
            encode_namespace(namespace),
            table,
            request,
        )

    # ---- pyiceberg ----------------------------------------------------------------------------

    def get_iceberg_catalog_properties(self, catalog: str | None = None) -> dict[str, Any]:
        """
        Return pyiceberg ``RestCatalog`` properties for this connection (see :meth:`get_iceberg_catalog`).

        The returned dict contains the client secret for ``internal``/``oidc`` connections; pass it
        straight to pyiceberg and do not log or return it from a task.
        """
        config = self.config
        props: dict[str, Any] = {
            "type": "rest",
            "uri": config.catalog_url,
            "warehouse": self.resolve_catalog(catalog),
        }
        if config.realm:
            props[f"header.{config.realm_header}"] = config.realm
        if config.verify is not True:
            props["ssl"] = {"cabundle": config.verify}

        if config.auth_type == AUTH_TOKEN:
            props["token"] = config.token
        elif (
            config.auth_type == AUTH_OIDC
            and config.client_auth_method == "client_secret_basic"
            and not (config.audience or config.resource)
        ):
            # pyiceberg's refreshing OAuth2 manager: Basic client auth only, and it posts without the
            # session headers, which is fine for an identity provider (no realm header wanted there).
            oauth2: dict[str, Any] = {
                "client_id": config.client_id,
                "client_secret": config.client_secret,
                "token_url": config.token_url,
            }
            if config.scope:
                oauth2["scope"] = config.scope
            props["auth"] = {"type": "oauth2", "oauth2": oauth2}
        else:
            # Legacy credential flow: posts through the catalog session, so the realm header reaches
            # Polaris's token endpoint (tokens are realm-bound). Always pass an explicit scope, since
            # pyiceberg's default ("catalog") is rejected by Polaris.
            props["credential"] = f"{config.client_id}:{config.client_secret}"
            props["oauth2-server-uri"] = config.token_url
            # Without a scope pyiceberg sends "catalog", which identity providers may reject; set
            # the scope extra for oidc connections that take this path.
            if config.scope:
                props["scope"] = config.scope
            if config.audience:
                props["audience"] = config.audience
            if config.resource:
                props["resource"] = config.resource
        return props

    def get_iceberg_catalog(self, catalog: str | None = None, **properties: Any) -> RestCatalog:
        """
        Return a pyiceberg ``RestCatalog`` for a Polaris catalog, authenticated like this hook.

        Requires the ``iceberg`` extra (``pip install apache-airflow-providers-apache-polaris[iceberg]``).

        :param catalog: Polaris catalog (the warehouse). Defaults to the connection's
            ``default_catalog``.
        :param properties: Extra pyiceberg catalog properties (e.g. ``s3.region``), applied last.
        """
        try:
            from pyiceberg.catalog.rest import RestCatalog
        except ImportError as e:
            raise ImportError(
                "get_iceberg_catalog() needs pyiceberg: "
                "pip install 'apache-airflow-providers-apache-polaris[iceberg]'"
            ) from e
        props = {**self.get_iceberg_catalog_properties(catalog), **properties}
        return RestCatalog(f"polaris-{self.polaris_conn_id}", **props)
