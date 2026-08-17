-- The smallest V3 table that carries a deletion vector.
--
-- First-hour check #2 asks whether PyIceberg 0.11.1 can read a deletion vector.
-- The brief says not to assume either answer and to build the table by whatever
-- means the stand allows. This is that means: Iceberg 1.11.0 is the only
-- released line carrying org.apache.iceberg.DeletionVector, and its Flink sink
-- writes position deletes as Puffin deletion vectors when the table is V3.
--
-- The shape is chosen to force them. `id` ranges over twenty values while two
-- thousand rows arrive, so every key is rewritten roughly a hundred times and
-- most of those collisions land inside one checkpoint — which is exactly the
-- case an upsert writer resolves with position deletes rather than equality
-- deletes.
--
-- Deliberately its own namespace. Nothing else in the warehouse should acquire
-- a V3 table as a side effect of a probe.

CREATE CATALOG lake WITH (
  'type' = 'iceberg',
  'catalog-impl' = 'org.apache.iceberg.rest.RESTCatalog',
  'uri' = 'http://lakekeeper:8181/catalog',
  'warehouse' = 'lakehouse',
  'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
  's3.endpoint' = 'http://minio:9000',
  's3.path-style-access' = 'true',
  's3.access-key-id' = 'minio',
  's3.secret-access-key' = 'minio12345',
  'client.region' = 'local-01'
);

SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '10s';
-- one shot: the job must finish so the reader check has something final to read
SET 'parallelism.default' = '1';

CREATE DATABASE IF NOT EXISTS lake.dvprobe;

DROP TABLE IF EXISTS lake.dvprobe.dv;

CREATE TABLE lake.dvprobe.dv (
  id INT,
  v STRING,
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'format-version' = '3',
  'write.upsert.enabled' = 'true'
);

CREATE TEMPORARY TABLE gen (
  id INT,
  v STRING
) WITH (
  'connector' = 'datagen',
  'rows-per-second' = '200',
  'number-of-rows' = '2000',
  'fields.id.min' = '1',
  'fields.id.max' = '20',
  'fields.v.length' = '8'
);

INSERT INTO lake.dvprobe.dv SELECT id, v FROM gen;
