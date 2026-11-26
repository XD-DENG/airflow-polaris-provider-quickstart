# Airflow with apache-airflow-providers-apache-polaris and Airflow's Spark provider installed.
ARG AIRFLOW_VERSION=3.3.2
FROM apache/airflow:${AIRFLOW_VERSION}
ARG AIRFLOW_VERSION
# Where the provider comes from. It is not on PyPI yet, so this is the commit of its pull request
# to Apache Airflow (https://github.com/apache/airflow/pull/77188), pinned so every build gets the
# same code. Once it is released, this becomes
# "apache-airflow-providers-apache-polaris[iceberg]==<version>".
ARG PROVIDER_SPEC="apache-airflow-providers-apache-polaris[iceberg] @ git+https://github.com/XD-DENG/airflow.git@e201ab497fdd7c1d47618bb438aa4c51aa334366#subdirectory=providers/apache/polaris"

# The providers, with their dependencies, resolved against Airflow's own constraints for this
# version so nothing else in the image is up- or downgraded. The one exception: common-compat is
# lifted from the constraints' 1.19.0 to the Polaris provider's minimum, 1.22.0 (the usual way to
# upgrade a provider on top of a constrained Airflow install). The iceberg extra adds pyiceberg,
# and the Spark provider brings the Spark Connect client (pyspark-client, no Java needed), both at
# their constrained versions.
RUN PYTHON_VERSION="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')" \
    && curl -sSfL -o /tmp/constraints.txt \
        "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" \
    && sed -i '/^apache-airflow-providers-common-compat==/d' /tmp/constraints.txt \
    && pip install --no-cache-dir \
        "apache-airflow==${AIRFLOW_VERSION}" \
        "${PROVIDER_SPEC}" \
        apache-airflow-providers-apache-spark \
        --constraint /tmp/constraints.txt \
    && pip check \
    && python -c "import airflow.providers.apache.polaris.hooks.polaris, airflow.providers.apache.spark, apache_polaris, pyiceberg"
