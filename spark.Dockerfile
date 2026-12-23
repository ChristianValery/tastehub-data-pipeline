# Spark and Java come from the official image, which only has Python 3.10.
# They are copied to the Python image used by the other services, so that the
# whole project runs on the same version.
FROM apache/spark:4.2.1-python3 AS spark

FROM python:3.11-slim

COPY --from=spark /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark /opt/spark
ENV JAVA_HOME=/opt/java/openjdk SPARK_HOME=/opt/spark PYSPARK_PYTHON=python3

# Kafka connector of Spark, with the versions it was released with
ARG MAVEN=https://repo1.maven.org/maven2/org/apache
ADD --chmod=644 ${MAVEN}/spark/spark-sql-kafka-0-10_2.13/4.2.1/spark-sql-kafka-0-10_2.13-4.2.1.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/spark/spark-token-provider-kafka-0-10_2.13/4.2.1/spark-token-provider-kafka-0-10_2.13-4.2.1.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/kafka/kafka-clients/3.9.2/kafka-clients-3.9.2.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/commons/commons-pool2/2.13.1/commons-pool2-2.13.1.jar /opt/spark/jars/

WORKDIR /app
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY tastehub ./tastehub

# The checkpoint folder belongs to the user that runs Spark
RUN useradd --create-home tastehub && mkdir /checkpoints && chown tastehub /checkpoints
USER tastehub

CMD ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "1g", "/app/tastehub/streaming.py"]
