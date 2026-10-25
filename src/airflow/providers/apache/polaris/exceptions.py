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
"""Exceptions raised by the Apache Polaris provider."""

from __future__ import annotations


class PolarisError(Exception):
    """
    Base class for errors raised by the Apache Polaris provider.

    Not an ``AirflowException`` subclass, matching recent providers: callers catch provider
    errors through this base, and the exceptions carry no Airflow task-state semantics.
    """


class PolarisConnectionError(PolarisError):
    """A ``polaris`` connection is misconfigured; detected locally before any network call."""


class PolarisAuthenticationError(PolarisError):
    """Getting a token failed, or Polaris rejected the token, the realm or the principal's roles."""


class PolarisApiError(PolarisError):
    """
    A Polaris API call failed for a reason other than authentication.

    :param status: HTTP status code returned by Polaris.
    :param message: Error message, from Polaris's error response when it sent one.
    :param error_type: Polaris error ``type`` (for example ``AlreadyExistsException``), if any.
    """

    def __init__(self, status: int, message: str, error_type: str | None = None) -> None:
        super().__init__(f"Polaris API returned HTTP {status}: {message}")
        self.status = status
        self.message = message
        self.error_type = error_type


class PolarisForbiddenError(PolarisApiError):
    """HTTP 403: authenticated, but the principal's active roles lack a required privilege."""


class PolarisNotFoundError(PolarisApiError):
    """HTTP 404: the catalog, principal, role, namespace, table or policy does not exist."""


class PolarisConflictError(PolarisApiError):
    """HTTP 409: the entity already exists, or a concurrent update changed it first."""
