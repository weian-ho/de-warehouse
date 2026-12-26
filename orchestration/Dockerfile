# Airflow image with the warehouse package installed (T072).
# Build context is the repo root (see docker-compose.airflow.yml).

# Pinned: Airflow version AND Python version. python3.13 matches the
# project's Python; never `latest`.
FROM apache/airflow:3.4.0-python3.13

# The image's default user is `airflow`; pip refuses to run as root.
# Only what the package needs at runtime is copied in: never .env, data/ or .venv.
COPY --chown=airflow:root pyproject.toml README.md /opt/warehouse/
COPY --chown=airflow:root src/ /opt/warehouse/src/
COPY --chown=airflow:root sql/ /opt/warehouse/sql/
COPY --chown=airflow:root config.yaml /opt/warehouse/config.yaml
COPY --chown=airflow:root quality/ /opt/warehouse/quality/

# apache-airflow is pinned in the same command so pip cannot up- or downgrade
# Airflow while resolving the warehouse package's dependencies.
#
# Editable (-e) is not for live editing here. It keeps the package's __file__
# at /opt/warehouse/src/warehouse/..., so gold.py's
# Path(__file__).parents[2] / "sql" still finds /opt/warehouse/sql. A normal
# install would move the code into site-packages and that path would break.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -e /opt/warehouse