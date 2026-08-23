ARG AIRFLOW_VERSION=3.3.1
ARG PYTHON_VERSION=3.12
FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

ARG AIRFLOW_VERSION
ARG PYTHON_VERSION
ARG DBT_POSTGRES_VERSION=1.11.0

# dbt lives in its own virtualenv, isolated from Airflow's site-packages.
# dbt-core/dbt-postgres share several transitive dependencies (isodate,
# pathspec, jinja2, ...) with Airflow itself but at incompatible version
# ranges -- installing them into the same environment as Airflow is a
# dependency-resolution dead end (confirmed while building this image).
# Running dbt via BashOperator against this venv's `dbt` binary is the
# pattern dbt Labs/Astronomer recommend for exactly this reason.
USER root
RUN python -m venv /opt/dbt_venv \
    && /opt/dbt_venv/bin/pip install --no-cache-dir "dbt-postgres==${DBT_POSTGRES_VERSION}" \
    && chown -R airflow:0 /opt/dbt_venv

USER airflow

COPY requirements.txt /tmp/requirements.txt

# Install against Airflow's own constraints file so these packages don't drag
# in versions that conflict with core Airflow's pinned dependencies.
RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" \
    -r /tmp/requirements.txt

# Our own extraction/loading package, importable as `elt.*` from DAGs.
ENV PYTHONPATH=/opt/airflow/src
# Appended, not prepended: `python`/`pip` must still resolve to Airflow's
# own environment by default. Only `dbt` itself is unique to this venv.
ENV PATH="${PATH}:/opt/dbt_venv/bin"
