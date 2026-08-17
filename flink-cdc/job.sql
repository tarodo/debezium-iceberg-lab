-- Postgres -> Iceberg through Flink CDC and Iceberg's own Flink sink.
--
-- The whole job definition. Its length is part of the price list, the same way
-- ingestr's single command was and RisingWave's three statements were: four
-- source tables, four sink tables, one STATEMENT SET.
--
-- One job, not four, on purpose. Measurement 2 kills a TaskManager and then a
-- JobManager and asks what recovered; four independent jobs would make that
-- four different answers averaged together.

SET 'execution.runtime-mode' = 'streaming';
-- 30s to line up with lab 1's MaxBatchSizeWait=30000, Fluss's
-- table.datalake.freshness=30s and RisingWave's commit_checkpoint_interval=30.
-- This is the knob measurement 1 asks whether to believe.
SET 'execution.checkpointing.interval' = '30s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
-- keep checkpoints on cancellation so measurement 2 can resume from one
SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';
SET 'parallelism.default' = '1';
SET 'pipeline.name' = 'flink-cdc-inventory';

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

CREATE DATABASE IF NOT EXISTS lake.flinkcdc;

-- ---------------------------------------------------------------- sources ---
-- One replication slot per source table: this is Flink CDC's shape, not a
-- choice made here, and measurement 6 counts the result.

CREATE TEMPORARY TABLE src_customers (
  id INT,
  first_name STRING,
  last_name STRING,
  email STRING,
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector' = 'postgres-cdc',
  'hostname' = 'postgres-source',
  'port' = '5432',
  'username' = 'postgres',
  'password' = 'postgres',
  'database-name' = 'postgres',
  'schema-name' = 'inventory',
  'table-name' = 'customers',
  'slot.name' = 'flinkcdc_customers',
  'decoding.plugin.name' = 'pgoutput',
  -- all four sources share one pre-created publication; letting each create
  -- its own races on pg_publication_pubname_index and wedges the job in
  -- RESTARTING. See flink-cdc/setup-source.sql.
  'debezium.publication.name' = 'flinkcdc_pub',
  'debezium.publication.autocreate.mode' = 'disabled'
);

CREATE TEMPORARY TABLE src_products (
  id INT,
  name STRING,
  description STRING,
  weight DOUBLE,
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector' = 'postgres-cdc',
  'hostname' = 'postgres-source', 'port' = '5432',
  'username' = 'postgres', 'password' = 'postgres',
  'database-name' = 'postgres', 'schema-name' = 'inventory',
  'table-name' = 'products',
  'slot.name' = 'flinkcdc_products',
  'decoding.plugin.name' = 'pgoutput',
  -- all four sources share one pre-created publication; letting each create
  -- its own races on pg_publication_pubname_index and wedges the job in
  -- RESTARTING. See flink-cdc/setup-source.sql.
  'debezium.publication.name' = 'flinkcdc_pub',
  'debezium.publication.autocreate.mode' = 'disabled'
);

-- the one table whose key is not `id`
CREATE TEMPORARY TABLE src_products_on_hand (
  product_id INT,
  quantity INT,
  PRIMARY KEY (product_id) NOT ENFORCED
) WITH (
  'connector' = 'postgres-cdc',
  'hostname' = 'postgres-source', 'port' = '5432',
  'username' = 'postgres', 'password' = 'postgres',
  'database-name' = 'postgres', 'schema-name' = 'inventory',
  'table-name' = 'products_on_hand',
  'slot.name' = 'flinkcdc_products_on_hand',
  'decoding.plugin.name' = 'pgoutput',
  -- all four sources share one pre-created publication; letting each create
  -- its own races on pg_publication_pubname_index and wedges the job in
  -- RESTARTING. See flink-cdc/setup-source.sql.
  'debezium.publication.name' = 'flinkcdc_pub',
  'debezium.publication.autocreate.mode' = 'disabled'
);

CREATE TEMPORARY TABLE src_orders (
  id INT,
  order_date DATE,
  purchaser INT,
  quantity INT,
  product_id INT,
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector' = 'postgres-cdc',
  'hostname' = 'postgres-source', 'port' = '5432',
  'username' = 'postgres', 'password' = 'postgres',
  'database-name' = 'postgres', 'schema-name' = 'inventory',
  'table-name' = 'orders',
  'slot.name' = 'flinkcdc_orders',
  'decoding.plugin.name' = 'pgoutput',
  -- all four sources share one pre-created publication; letting each create
  -- its own races on pg_publication_pubname_index and wedges the job in
  -- RESTARTING. See flink-cdc/setup-source.sql.
  'debezium.publication.name' = 'flinkcdc_pub',
  'debezium.publication.autocreate.mode' = 'disabled'
);

-- ------------------------------------------------------------------ sinks ---
-- write.upsert.enabled with a primary key is what produces delete files at all,
-- and is what lab 1 used. Without it this measures appends and nothing else.

CREATE TABLE IF NOT EXISTS lake.flinkcdc.customers (
  id INT,
  first_name STRING,
  last_name STRING,
  email STRING,
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'format-version' = '2',
  'write.upsert.enabled' = 'true'
);

CREATE TABLE IF NOT EXISTS lake.flinkcdc.products (
  id INT,
  name STRING,
  description STRING,
  weight DOUBLE,
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'format-version' = '2',
  'write.upsert.enabled' = 'true'
);

CREATE TABLE IF NOT EXISTS lake.flinkcdc.products_on_hand (
  product_id INT,
  quantity INT,
  PRIMARY KEY (product_id) NOT ENFORCED
) WITH (
  'format-version' = '2',
  'write.upsert.enabled' = 'true'
);

-- the only insert-only table in the generator: gen.py weights are
-- insert_customer 4, update_customer 3, delete_customer 1, insert_order 1,
-- update_stock 1, update_product 1 — nothing updates an order. Measurement 4
-- turns on whether that shows up in its delete files.
CREATE TABLE IF NOT EXISTS lake.flinkcdc.orders (
  id INT,
  order_date DATE,
  purchaser INT,
  quantity INT,
  product_id INT,
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'format-version' = '2',
  'write.upsert.enabled' = 'true'
);

-- ------------------------------------------------------------------- job ----

EXECUTE STATEMENT SET
BEGIN
  INSERT INTO lake.flinkcdc.customers        SELECT * FROM src_customers;
  INSERT INTO lake.flinkcdc.products         SELECT * FROM src_products;
  INSERT INTO lake.flinkcdc.products_on_hand SELECT * FROM src_products_on_hand;
  INSERT INTO lake.flinkcdc.orders           SELECT * FROM src_orders;
END;
