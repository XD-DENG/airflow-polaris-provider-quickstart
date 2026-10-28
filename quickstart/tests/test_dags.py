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
"""The quickstart Dags import cleanly (standalone-only: the quickstart is not copied into Airflow)."""

from __future__ import annotations

from pathlib import Path

import pytest

from airflow.models import DagBag

DAGS = Path(__file__).parents[1] / "dags"
SPARK_DAGS = Path(__file__).parents[1] / "spark" / "dags"


def test_quickstart_dags_import():
    dagbag = DagBag(dag_folder=DAGS)
    assert dagbag.import_errors == {}
    assert sorted(dagbag.dag_ids) == [
        "create_catalog_on_request",
        "polaris_quickstart_access",
        "polaris_quickstart_table_maintenance",
        "polaris_quickstart_tables",
        "polaris_quickstart_user_can",
        "polaris_quickstart_user_cannot",
    ]


def test_spark_add_on_dag_imports():
    pytest.importorskip(
        "airflow.providers.apache.spark", reason="the Spark add-on needs Airflow's Spark provider"
    )
    dagbag = DagBag(dag_folder=SPARK_DAGS)
    assert dagbag.import_errors == {}
    assert dagbag.dag_ids == ["polaris_quickstart_spark_maintenance"]
