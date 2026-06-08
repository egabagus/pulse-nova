ARG AIRFLOW_IMAGE_NAME=apache/airflow:3.1.8
FROM ${AIRFLOW_IMAGE_NAME}

USER root

# Ensure the mounted config directory exists with expected ownership.
RUN mkdir -p /opt/airflow/config \
    && chown -R airflow:0 /opt/airflow/config
    
USER airflow

    RUN pip install --no-cache-dir clickhouse-connect