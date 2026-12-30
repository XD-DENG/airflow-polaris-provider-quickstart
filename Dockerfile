# Airflow with apache-airflow-providers-apache-polaris and Airflow's Spark provider installed.
ARG AIRFLOW_VERSION=3.4.1
FROM apache/airflow:${AIRFLOW_VERSION}
ARG AIRFLOW_VERSION
# The provider release from PyPI, pinned so every build gets the same code.
ARG PROVIDER_SPEC="apache-airflow-providers-apache-polaris[iceberg]==0.1.0"

# The providers, with their dependencies, resolved against Airflow's own constraints for this
# version so nothing else in the image is up- or downgraded. Polaris's Python client,
# apache-polaris, is not in the constraints, so it is pinned here to the version this quickstart is
# tested with. The iceberg extra adds pyiceberg, and the Spark provider brings the Spark Connect
# client (pyspark-client, no Java needed), both at their constrained versions.
RUN PYTHON_VERSION="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')" \
    && curl -sSfL -o /tmp/constraints.txt \
        "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" \
    && pip install --no-cache-dir \
        "apache-airflow==${AIRFLOW_VERSION}" \
        "${PROVIDER_SPEC}" \
        apache-polaris==1.10.0 \
        apache-airflow-providers-apache-spark \
        --constraint /tmp/constraints.txt \
    && pip check \
    && python -c "import airflow.providers.apache.polaris.hooks.polaris, airflow.providers.apache.spark, apache_polaris, pyiceberg"
