# Flink CDC: Postgres -> Iceberg, the reference sink.
#
# The jar set is not copied from the Fluss branch, it is what the
# flink-maintenance branch proved necessary on this same stand. Established
# there by unzipping iceberg-flink-runtime-1.20-1.11.0.jar:
#
#   S3FileIO      bundled  -> iceberg-aws NOT needed  (the Fluss branch carried it)
#   dev/failsafe  bundled  -> failsafe    NOT needed  (the Fluss branch carried it)
#   avro          bundled  -> needed anyway, see below
#   aws sdk v2    ABSENT   -> iceberg-aws-bundle needed
#   hadoop conf   ABSENT   -> a hadoop jar needed
#
# The hadoop requirement is the non-obvious one: every CatalogLoader factory,
# including CatalogLoader.rest, takes an org.apache.hadoop.conf.Configuration.
# A REST catalog never reads a Hadoop config file, but the type has to load.
# And flink-shaded-hadoop-2-uber then drags in Avro 1.7, which shadows the Avro
# inside iceberg-flink-runtime because Flink builds its classpath from a sorted
# lib/ glob and "flink-shaded" sorts before "iceberg-flink". A jar starting with
# "a" sorts ahead of both and wins.
#
# --add-opens=java.base/java.nio=ALL-UNNAMED is NOT here. It existed for Fluss's
# shaded Arrow reflection; without Fluss in the chain the maintenance branch ran
# without it, and so does this.

FROM flink:1.20-java17

ARG ICEBERG_VERSION=1.11.0
ARG FLINK_CDC_VERSION=3.6.0-1.20
# flink-metrics-prometheus is not published at the 1.20.5 the image ships;
# 1.20.1 is the newest release of that artifact.
ARG FLINK_VERSION=1.20.1
ARG HADOOP_UBER_VERSION=2.8.3-10.0
ARG AVRO_VERSION=1.12.0

USER root

# The transport. A shaded fat jar carrying Debezium unrelocated — which is the
# thing the first-hour check verifies on the running TaskManager.
ADD https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-postgres-cdc/${FLINK_CDC_VERSION}/flink-sql-connector-postgres-cdc-${FLINK_CDC_VERSION}.jar \
    /opt/flink/lib/
# The sink: Iceberg's own reference implementation, the point of this branch.
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-flink-runtime-1.20/${ICEBERG_VERSION}/iceberg-flink-runtime-1.20-${ICEBERG_VERSION}.jar \
    /opt/flink/lib/
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar \
    /opt/flink/lib/
ADD https://repo1.maven.org/maven2/org/apache/flink/flink-shaded-hadoop-2-uber/${HADOOP_UBER_VERSION}/flink-shaded-hadoop-2-uber-${HADOOP_UBER_VERSION}.jar \
    /opt/flink/lib/
ADD https://repo1.maven.org/maven2/org/apache/avro/avro/${AVRO_VERSION}/avro-${AVRO_VERSION}.jar \
    /opt/flink/lib/
# Measurement 7 is checkpoint cost; it should be a metric, not a log grep.
ADD https://repo1.maven.org/maven2/org/apache/flink/flink-metrics-prometheus/${FLINK_VERSION}/flink-metrics-prometheus-${FLINK_VERSION}.jar \
    /opt/flink/lib/

RUN chmod 644 /opt/flink/lib/*.jar

COPY job.sql /opt/jobs/job.sql
COPY submit-job.sh /opt/jobs/submit-job.sh
RUN chmod 755 /opt/jobs/submit-job.sh

# Docker invents an unmounted volume path as root:root while Flink runs as
# `flink`; without this the job dies at scheduling time with "Failed to create
# directory for shared state", which reads like a checkpointing misconfiguration
# and is a file mode. Found on the flink-maintenance branch, repeated here.
RUN mkdir -p /flink-checkpoints /flink-savepoints \
 && chown flink:flink /flink-checkpoints /flink-savepoints

USER flink
