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

# Airflow with apache-airflow-providers-apache-polaris installed from this repository.
# Build context: the repository root (see docker-compose.airflow.yml).
ARG AIRFLOW_VERSION=3.3.2
FROM apache/airflow:${AIRFLOW_VERSION}
ARG AIRFLOW_VERSION
# "true" for the Spark add-on (docker-compose.spark.yml): also install Airflow's Spark provider,
# which brings the Spark Connect client (pyspark-client, no Java needed).
ARG WITH_SPARK=false

COPY --chown=airflow:root pyproject.toml README.rst LICENSE NOTICE provider.yaml /opt/provider/
COPY --chown=airflow:root src /opt/provider/src

# The provider, with its dependencies, resolved against Airflow's own constraints for this version
# so nothing else in the image is up- or downgraded. The one exception: common-compat is lifted
# from the constraints' 1.19.0 to the provider's minimum, 1.22.0 (the usual way to upgrade a
# provider on top of a constrained Airflow install). The iceberg extra adds pyiceberg, at its
# constrained version. With WITH_SPARK=true, Airflow's Spark provider is added the same way.
RUN PYTHON_VERSION="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')" \
    && curl -sSfL -o /tmp/constraints.txt \
        "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" \
    && sed -i '/^apache-airflow-providers-common-compat==/d' /tmp/constraints.txt \
    && pip install --no-cache-dir \
        "apache-airflow==${AIRFLOW_VERSION}" \
        "/opt/provider[iceberg]" \
        $([ "$WITH_SPARK" = "true" ] && echo apache-airflow-providers-apache-spark) \
        --constraint /tmp/constraints.txt \
    && pip check \
    && python -c "import airflow.providers.apache.polaris.hooks.polaris, apache_polaris, pyiceberg"
