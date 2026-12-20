# Spark driver image: Python 3.12 + Temurin 21 JRE + pip PySpark, Kafka connector jars baked in.
FROM eclipse-temurin:21-jre-noble AS jre

FROM python:3.12-slim-bookworm
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /usr/local/bin/uv
ENV JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/venv/bin:/opt/java/openjdk/bin:$PATH \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PYTHONUNBUFFERED=1 \
    PYSPARK_PYTHON=/opt/venv/bin/python
RUN apt-get update && apt-get install -y --no-install-recommends curl procps tini \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --extra spark --no-install-project

# Kafka source connector and its non-bundled runtime deps (versions from the connector POM).
ARG MAVEN=https://repo1.maven.org/maven2
RUN set -eux; J=/opt/venv/lib/python3.12/site-packages/pyspark/jars; \
    for p in \
      org/apache/spark/spark-sql-kafka-0-10_2.13/4.3.0/spark-sql-kafka-0-10_2.13-4.3.0.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.3.0/spark-token-provider-kafka-0-10_2.13-4.3.0.jar \
      org/apache/kafka/kafka-clients/3.9.2/kafka-clients-3.9.2.jar \
      org/apache/commons/commons-pool2/2.13.1/commons-pool2-2.13.1.jar; do \
      curl -fsSL -o "$J/$(basename $p)" "$MAVEN/$p"; \
    done

COPY ingest ./ingest
COPY streaming ./streaming
RUN uv sync --frozen --no-dev --extra spark
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["python", "-m", "streaming.job"]
