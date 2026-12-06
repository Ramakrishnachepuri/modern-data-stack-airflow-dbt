FROM apache/airflow:2.10.5-python3.11

ARG DUCKDB_VERSION=2.0.1
ARG DBT_CORE_VERSION=1.12.8
ARG DBT_DUCKDB_VERSION=1.11.1

# dbt gets its own virtualenv so its pins never fight Airflow's constraints.
USER root
RUN python -m venv /opt/dbt-venv && chown -R airflow: /opt/dbt-venv
USER airflow
RUN /opt/dbt-venv/bin/pip install --no-cache-dir \
        "dbt-core==${DBT_CORE_VERSION}" "dbt-duckdb==${DBT_DUCKDB_VERSION}" "duckdb==${DUCKDB_VERSION}"

# The pipeline package (extract/load/quality) runs inside Airflow's own env.
# Same DuckDB version as dbt so both read/write the same database file format.
RUN pip install --no-cache-dir "duckdb==${DUCKDB_VERSION}" requests

ENV DBT_BIN=/opt/dbt-venv/bin/dbt
