# Flink for Iceberg's own TableMaintenance.
#
# The Fluss branch paid for six jars and one JVM flag. This branch inherits the
# chain without Fluss in it, so each one is re-tested rather than copied. What
# iceberg-flink-runtime-1.20-1.11.0.jar already carries, checked with unzip:
#
#   org/apache/iceberg/aws/s3/S3FileIO      present  -> iceberg-aws NOT needed
#   dev/failsafe                            present  -> failsafe    NOT needed
#   org/apache/avro/LogicalTypes            present  -> avro        conditional
#   software/amazon/awssdk                  ABSENT   -> iceberg-aws-bundle needed
#   org/apache/hadoop/conf/Configuration    ABSENT   -> a hadoop jar needed
#
# The last one is not optional and not obvious: every CatalogLoader factory,
# including CatalogLoader.rest, takes an org.apache.hadoop.conf.Configuration.
# A REST catalog never reads a Hadoop config file, but the type has to load, so
# the reference Flink connector cannot talk to a REST catalog without Hadoop on
# the classpath.
#
# And once flink-shaded-hadoop-2-uber is on the classpath it brings Avro 1.7,
# which shadows the Avro bundled in iceberg-flink-runtime, because Flink builds
# its classpath from a sorted lib/ glob and "flink-shaded" sorts before
# "iceberg-flink". Iceberg calls LogicalTypes.timestampNanos(), added in Avro
# 1.12. A jar starting with "a" sorts ahead of both and wins. That is why avro
# is back despite being bundled — it is a consequence of the hadoop jar, not an
# independent requirement.

FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /build
# dependencies first, so editing the job does not re-resolve the world
COPY pom.xml .
RUN mvn -B -q dependency:go-offline 2>/dev/null || true
COPY src ./src
RUN mvn -B -q package

FROM flink:1.20-java17

ARG ICEBERG_VERSION=1.11.0
# The flink:1.20-java17 tag resolves to a 1.20.5 distribution, but
# flink-metrics-prometheus is not published at 1.20.5 — 1.20.1 is the newest
# release of that artifact on Maven Central. Patch-compatible within 1.20, and
# stated here so the mismatch reads as a decision rather than an oversight.
ARG FLINK_VERSION=1.20.1
ARG HADOOP_UBER_VERSION=2.8.3-10.0
ARG AVRO_VERSION=1.12.0

USER root

# The connector itself. Bundles Iceberg core, the REST catalog, S3FileIO,
# failsafe and Avro.
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-flink-runtime-1.20/${ICEBERG_VERSION}/iceberg-flink-runtime-1.20-${ICEBERG_VERSION}.jar \
    /opt/flink/lib/
# S3FileIO is present above but the AWS SDK v2 it calls is not.
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar \
    /opt/flink/lib/
# Only for org.apache.hadoop.conf.Configuration; see the header.
ADD https://repo1.maven.org/maven2/org/apache/flink/flink-shaded-hadoop-2-uber/${HADOOP_UBER_VERSION}/flink-shaded-hadoop-2-uber-${HADOOP_UBER_VERSION}.jar \
    /opt/flink/lib/
# Sorts ahead of both, undoing the Avro 1.7 the uber jar drags in.
ADD https://repo1.maven.org/maven2/org/apache/avro/avro/${AVRO_VERSION}/avro-${AVRO_VERSION}.jar \
    /opt/flink/lib/
# Commit duration as a metric rather than a log grep — measurement 5 needs it.
ADD https://repo1.maven.org/maven2/org/apache/flink/flink-metrics-prometheus/${FLINK_VERSION}/flink-metrics-prometheus-${FLINK_VERSION}.jar \
    /opt/flink/lib/
# The JDBC lock store. postgres-meta is already in the stand; ZooKeeper is not,
# and this branch is not adding it back for a lock.
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar \
    /opt/flink/lib/

RUN chmod 644 /opt/flink/lib/*.jar

COPY --from=build /build/target/maintenance.jar /opt/jobs/maintenance.jar
COPY submit-maintenance.sh /opt/jobs/submit-maintenance.sh
COPY dv-probe.sql /opt/jobs/dv-probe.sql
RUN chmod 755 /opt/jobs/submit-maintenance.sh

# Docker creates a mount point it has to invent as root:root 0755, and Flink
# runs as `flink`. Without this the job dies at scheduling time with
#   java.io.IOException: Failed to create directory for shared state:
#   file:/flink-checkpoints/<job-id>/shared
# which reads like a checkpointing misconfiguration and is a file mode. The
# Fluss branch hit the identical shape on /tmp/fluss.
RUN mkdir -p /flink-checkpoints && chown flink:flink /flink-checkpoints

USER flink
