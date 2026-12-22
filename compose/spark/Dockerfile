# Spark Structured Streaming image: Python 3.12 + JRE 21 + PySpark 4.1.4 (from uv.lock) + the
# connector jars below, pinned by sha256.
#
# Why not the official spark:4.1.4-...-python3 image: it ships Python 3.10 (Ubuntu 22.04) and
# this package needs 3.12 (ADR 0002). PySpark's wheel *is* the Apache Spark distribution
# (all jars included), so Python base + JRE + wheel gives the same Spark with our Python.
FROM python:3.12.16-slim-trixie AS builder
# uv from PyPI, same pinned version as the producer image's ghcr.io/astral-sh/uv:0.14.0.
RUN pip install --no-cache-dir uv==0.14.0
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-default-groups --group spark --no-install-project
# No README.md above: an edit to it would rebuild the whole layer.
# The project itself is NOT installed into the venv: it is copied as a separate small layer at the
# end. With it inside, every code change made a new 1.1 GB venv layer plus 0.24 GB of jars, and
# four rebuilds in an hour filled the disk of the laptop (2026-12-22).

# Connector jars. Versions must match: Spark 4.1.x / Scala 2.13 / Iceberg 1.12.0, and
# kafka-clients + commons-pool2 are the versions spark-sql-kafka 4.1.4 declares in its POM.
# sha256 computed from Maven Central downloads whose .sha1 matched (2026-12-18).
FROM scratch AS jars
ARG MAVEN=https://repo1.maven.org/maven2
ADD --checksum=sha256:3123c3798af642dd537230923548e013ef41cc28b6626e5225808cf5670a0f82 \
    ${MAVEN}/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/iceberg-spark-runtime-4.1_2.13-1.12.0.jar /jars/
ADD --checksum=sha256:dd7e49ffa4ac9b215bed846581991259e3aec9bb2fa08d6cec029c46cd66d957 \
    ${MAVEN}/org/apache/iceberg/iceberg-aws-bundle/1.12.0/iceberg-aws-bundle-1.12.0.jar /jars/
ADD --checksum=sha256:94f9514f64b319aa31c3b2061bf2fb75700f82e14845fda71337a13696855710 \
    ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.13/4.1.4/spark-sql-kafka-0-10_2.13-4.1.4.jar /jars/
ADD --checksum=sha256:b641257bf720279865206a9cd8d69691c8004bc18e653829c6e1aa1d748c6716 \
    ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.1.4/spark-token-provider-kafka-0-10_2.13-4.1.4.jar /jars/
ADD --checksum=sha256:7568b998572d256f0b7bc0afdc1b7a2588b8b08415c62ce314c864a6851ae9d9 \
    ${MAVEN}/org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1.jar /jars/
ADD --checksum=sha256:5273c8bc8c0dca2211175c0d27efbd7228efae99689aac001a8e1ef8e872e9ef \
    ${MAVEN}/org/apache/commons/commons-pool2/2.12.1/commons-pool2-2.12.1.jar /jars/
ADD --checksum=sha256:696c36bed6eee622e411b6889d7a849f12332761685c3d2947ec7bd4f756cf8f \
    ${MAVEN}/org/apache/spark/spark-avro_2.13/4.1.4/spark-avro_2.13-4.1.4.jar /jars/

# Cron for containers, used only by the `batch` service (ADR 0012). sha256 as published in the
# GitHub release and recomputed from the download (2026-12-22).
FROM scratch AS supercronic-arm64
ADD --checksum=sha256:24b5a952bd025cb4d49f900b9c68e3d7c525e155296b08457cb9bc6514be2a1d \
    https://github.com/aptible/supercronic/releases/download/v0.2.52/supercronic-linux-arm64 /supercronic
FROM scratch AS supercronic-amd64
ADD --checksum=sha256:e618162b8c48b42027460defcfebf68349011c99c65e263a9965623a035be48f \
    https://github.com/aptible/supercronic/releases/download/v0.2.52/supercronic-linux-amd64 /supercronic
ARG TARGETARCH
FROM supercronic-${TARGETARCH} AS supercronic

# Everything heavy; changes only with uv.lock or a connector version.
FROM python:3.12.16-slim-trixie AS deps
# procps: Spark's launcher scripts call `ps`. JRE 21 is Debian trixie's packaged OpenJDK.
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-21-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*
RUN useradd --create-home --uid 10001 app
WORKDIR /app
COPY --from=builder /app/.venv /app/.venv
# ADD <url> writes files as root:root 0600; --chmod makes them readable by the `app` user
# without an extra 125 MB chmod layer. 755 (not 644) so the directory stays traversable.
COPY --from=jars --chmod=755 /jars /opt/spark-jars
COPY --from=supercronic --chmod=755 /supercronic /usr/local/bin/supercronic
RUN mkdir -p /data/checkpoints /data/dump-cache && chown -R app /data
ENV PATH="/app/.venv/bin:$PATH" PYTHONPATH=/app/src PYTHONUNBUFFERED=1 \
    SPARK_EXTRA_JARS=/opt/spark-jars SPARK_CHECKPOINT_DIR=/data/checkpoints

FROM deps AS runtime
COPY schemas ./schemas
COPY sql ./sql
COPY orchestration ./orchestration
COPY src ./src
USER app
EXPOSE 4040 8001
CMD ["python", "-m", "csl.streaming.app"]

# Test image: deps + dev tools, used by `make test-spark` and CI (no Java on the host).
FROM deps AS test
COPY --from=builder /usr/local/bin/uv /usr/local/bin/uv
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv \
    UV_PROJECT_ENVIRONMENT=/app/.venv UV_LINK_MODE=copy \
    uv sync --locked --no-default-groups --group spark --group dev --inexact --no-install-project
COPY schemas ./schemas
COPY sql ./sql
COPY src ./src
COPY tests ./tests
# No `chown -R /app`: it would copy the whole ~1.4 GB venv into a new layer. The code stays
# root-owned and read-only; the only file the tests write (coverage data) goes to /tmp.
ENV COVERAGE_FILE=/tmp/.coverage
USER app
CMD ["pytest", "-m", "spark", "-p", "no:cacheprovider"]
