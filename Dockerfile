# Airflow image that can also run the Spark jobs in local mode (no separate Spark cluster:
# saves ~1-2 GB of RAM, which matters on an 8 GB laptop).
FROM apache/airflow:2.10.5-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow
COPY --chown=airflow:root pyproject.toml /opt/project/
COPY --chown=airflow:root src /opt/project/src
RUN pip install --no-cache-dir -e /opt/project \
    "apache-airflow==2.10.5" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt" \
    || pip install --no-cache-dir -e /opt/project
# Pre-fetch Delta + PostgreSQL JDBC jars into the image so tasks do not download them at runtime.
COPY --chown=airflow:root config.yaml /opt/project/config.yaml
RUN python -c "from taxi_lakehouse.config import load_config; from taxi_lakehouse.spark_session import build_spark; \
build_spark(load_config('/opt/project/config.yaml')).stop()"
WORKDIR /opt/project
