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
"""Shared plumbing for Apache Polaris operators."""

from __future__ import annotations

from functools import cached_property
from typing import Any, ClassVar, Generic, TypeVar

from airflow.providers.apache.polaris.hooks.polaris import PolarisHook
from airflow.providers.common.compat.sdk import BaseOperator

HookT = TypeVar("HookT", bound=PolarisHook)


class PolarisBaseOperator(BaseOperator, Generic[HookT]):
    """
    Base class for Polaris operators: holds the connection id and builds the hook lazily.

    Operators return only JSON-serializable, non-secret values, so their results are safe in XCom.

    :param polaris_conn_id: :ref:`Polaris connection id <howto/connection:polaris>`.
    """

    hook_class: ClassVar[type[PolarisHook]] = PolarisHook

    def __init__(self, *, polaris_conn_id: str = PolarisHook.default_conn_name, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.polaris_conn_id = polaris_conn_id

    @cached_property
    def hook(self) -> HookT:
        """The Polaris hook for this operator's connection."""
        return self.hook_class(polaris_conn_id=self.polaris_conn_id)  # type: ignore[return-value]
