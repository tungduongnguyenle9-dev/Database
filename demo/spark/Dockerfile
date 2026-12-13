FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps && \
    rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir pyspark==3.5.3 psycopg2-binary==2.9.9

# Pre-download Kafka & Postgres JARs into PySpark's jars dir so live demo runs 100% offline
RUN JARS_DIR=$(python3 -c "import pyspark, os; print(os.path.join(os.path.dirname(pyspark.__file__), 'jars'))") && \
    curl -fSL -o "${JARS_DIR}/spark-sql-kafka-0-10_2.12-3.5.3.jar" \
      "https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar" && \
    curl -fSL -o "${JARS_DIR}/spark-token-provider-kafka-0-10_2.12-3.5.3.jar" \
      "https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar" && \
    curl -fSL -o "${JARS_DIR}/kafka-clients-3.4.1.jar" \
      "https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar" && \
    curl -fSL -o "${JARS_DIR}/commons-pool2-2.11.1.jar" \
      "https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar" && \
    curl -fSL -o "${JARS_DIR}/postgresql-42.7.4.jar" \
      "https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar"

WORKDIR /app
COPY entrypoint.sh /usr/local/bin/spark-entrypoint.sh
RUN chmod +x /usr/local/bin/spark-entrypoint.sh

ENTRYPOINT ["/usr/local/bin/spark-entrypoint.sh"]
