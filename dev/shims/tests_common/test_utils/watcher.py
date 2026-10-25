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
"""Standalone stand-in for ``tests_common.test_utils.watcher`` (same behaviour as Airflow's)."""

from __future__ import annotations

from airflow.providers.common.compat.sdk import task


@task(trigger_rule="one_failed", retries=0)
def watcher():
    """Fail the Dag run when any upstream task failed, even if teardown tasks succeeded."""
    raise RuntimeError("Failing task because one or more upstream tasks failed.")
