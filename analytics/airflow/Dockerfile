# Airflow plus the project's Spark runtime (local mode) and a separate venv for dbt + Great Expectations
FROM apache/airflow:slim-3.3.2-python3.12
USER root
COPY --from=spark /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark /opt/spark
ENV JAVA_HOME=/opt/java/openjdk SPARK_HOME=/opt/spark PATH=/opt/spark/bin:/opt/java/openjdk/bin:$PATH
RUN mkdir -p /opt/tools && chown airflow:0 /opt/tools
USER airflow
RUN pip install --no-cache-dir "apache-airflow[postgres]==${AIRFLOW_VERSION}" apache-airflow-providers-standard apache-airflow-providers-openlineage
COPY requirements-dbt.txt /tmp/
RUN python -m venv /opt/tools/venv && /opt/tools/venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt
