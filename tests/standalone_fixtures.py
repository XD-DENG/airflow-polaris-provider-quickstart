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
Minimal stand-ins for ``tests_common`` fixtures, used only outside the Airflow source tree.

``create_connection_without_db`` mirrors the fixture of the same name in Airflow's
``tests_common.pytest_plugin``: it makes a connection resolvable through
``BaseHook.get_connection`` without touching the metadata database, here by exposing it as an
``AIRFLOW_CONN_<ID>`` environment variable (read by the environment-variables secrets backend).
"""

from __future__ import annotations

import pytest


@pytest.fixture
def create_connection_without_db(monkeypatch):
    def _create(connection):
        monkeypatch.setenv(f"AIRFLOW_CONN_{connection.conn_id.upper()}", connection.as_json())

    return _create
