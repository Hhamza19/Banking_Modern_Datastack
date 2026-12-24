FROM apache/airflow:2.9.3

ARG AIRFLOW_VERSION=2.9.3
ARG DBT_VERSION=2.0.20

USER root

RUN apt-get update && \
    apt-get install -y --no-install-recommends git && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

USER airflow

RUN PYTHON_VERSION="$(python -c 'import sys; print(".".join(map(str, sys.version_info[:2])))')" && \
    pip install --no-cache-dir \
      "apache-airflow==${AIRFLOW_VERSION}" \
      apache-airflow-providers-amazon \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" && \
    python -m venv /home/airflow/dbt-venv && \
    /home/airflow/dbt-venv/bin/pip install --no-cache-dir \
      "dbt==${DBT_VERSION}" && \
    /home/airflow/dbt-venv/bin/pip check
