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
Standalone stand-in for the parts of Airflow's tests_common.pytest_plugin these tests use.

Only on the import path outside the Airflow tree (see pytest.ini). In the Airflow tree the real
plugin, loaded by tests/conftest.py, provides the same fixture and marker behaviour.
"""

from __future__ import annotations

import os

import pytest


def pytest_configure(config):
    config.addinivalue_line("markers", "integration(name): mark test to run with named integration")
    config.addinivalue_line("markers", "system: mark test as a system test (run explicitly by path)")


def pytest_runtest_setup(item):
    # Same rule as Airflow: integration tests run only when INTEGRATION_<NAME>=true, which Breeze
    # sets when the integration is started (breeze --integration <name>).
    for marker in item.iter_markers(name="integration"):
        name = marker.args[0]
        variable = f"INTEGRATION_{name.upper()}"
        if os.environ.get(variable, "false").lower() != "true":
            pytest.skip(f"The test requires {name} integration started and {variable} set to true.")


@pytest.fixture
def create_connection_without_db(monkeypatch):
    """Make a connection resolvable without a metadata database (as ``AIRFLOW_CONN_<ID>``)."""

    def _create_conn(connection, session=None):
        monkeypatch.setenv(f"AIRFLOW_CONN_{connection.conn_id.upper()}", connection.as_json())

    return _create_conn
