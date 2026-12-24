FROM spark:4.1.3-python3
USER root
RUN pip install --no-cache-dir psycopg2-binary==2.9.11
# Resolve the connectors once at build time so jobs start offline; the cache keeps finished downloads when a try fails
RUN --mount=type=cache,target=/tmp/ivy echo 'print("resolved")' > /tmp/noop.py \
 && for i in 1 2 3; do /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/ivy --packages \
org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0,org.apache.iceberg:iceberg-aws-bundle:1.11.0,\
org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3,org.postgresql:postgresql:42.7.8,\
io.openlineage:openlineage-spark_2.13:1.56.0 /tmp/noop.py && ok=1 && break; done && [ "$ok" ] \
 && cp /tmp/ivy/jars/*.jar /opt/spark/jars/ && rm /tmp/noop.py
COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf
