# Spark + single-node Hadoop + Sqoop, only for benchmark.py. The pipeline itself does not use Hadoop.
FROM apache/hadoop:3.4.3 AS hadoop
FROM spark
USER root
COPY --from=hadoop /opt/hadoop /opt/hadoop
COPY --from=hadoop /opt/java/openjdk /opt/java11
# Sqoop 1.4.7 is retired: it needs Java 11 or older, commons-lang 2, an older commons-cli than Hadoop 3.4 has, and a PostgreSQL driver
ADD https://archive.apache.org/dist/sqoop/1.4.7/sqoop-1.4.7.bin__hadoop-2.6.0.tar.gz /tmp/sqoop.tgz
ADD https://repo1.maven.org/maven2/commons-lang/commons-lang/2.6/commons-lang-2.6.jar /tmp/commons-lang-2.6.jar
ADD https://repo1.maven.org/maven2/commons-cli/commons-cli/1.4/commons-cli-1.4.jar /opt/sqoop-first/commons-cli-1.4.jar
RUN mkdir /opt/sqoop && tar -xzf /tmp/sqoop.tgz -C /opt/sqoop --strip-components=1 && rm /tmp/sqoop.tgz \
 && mv /tmp/commons-lang-2.6.jar /opt/sqoop/lib/ && cp /opt/spark/jars/org.postgresql_postgresql-42.7.8.jar /opt/sqoop/lib/
COPY *.py /opt/benchmark/
ENTRYPOINT ["python3", "/opt/benchmark/benchmark.py"]
