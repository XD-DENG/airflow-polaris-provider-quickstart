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
Standalone stand-in for ``tests_common.test_utils.system_tests``.

Like Airflow's version, it registers the Dag in the metadata database (bundle ``testing``) and
runs it with ``dag.test()``. Needs an initialised database (``airflow db migrate``).
"""

from __future__ import annotations

import pytest


def get_test_run(dag, **test_kwargs):
    @pytest.mark.system
    def test_run():
        from airflow.models.dag import DagModel
        from airflow.models.dagbundle import DagBundleModel
        from airflow.models.serialized_dag import SerializedDagModel
        from airflow.serialization.serialized_objects import LazyDeserializedDAG
        from airflow.settings import Session
        from airflow.utils.state import DagRunState

        session = Session()
        if session.get(DagBundleModel, "testing") is None:
            session.add(DagBundleModel(name="testing"))
            session.commit()
        session.merge(DagModel(dag_id=dag.dag_id, bundle_name="testing"))
        session.commit()
        SerializedDagModel.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name="testing")
        dag_run = dag.test(**test_kwargs)
        if dag_run.state != DagRunState.SUCCESS:
            raise AssertionError("The system test failed; see the task logs.")

    return test_run
