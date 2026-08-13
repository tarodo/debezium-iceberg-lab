-- Fluss tables for the Debezium sink, created before the sink starts.
--
-- The column list is not invented: it is what `table.auto.create=true` produced
-- when the sink was pointed at a throwaway database, read back with DESCRIBE.
-- The six `__` columns come from the unwrap transform's add.fields, exactly as
-- in lab 1.
--
-- Two things the sink cannot do for itself, and both decide the experiment:
--   * PRIMARY KEY. Auto-created tables come out with no key at all, which makes
--     `primary.key.mode=auto` resolve to append — no upsert, no deletes, and a
--     comparison against lab 1's upsert table that would mean nothing.
--   * table.datalake.enabled. Without it a table never tiers into Iceberg.
--
-- Placeholders are substituted by create-tables.sh.

CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss',
    'bootstrap.servers' = '@BOOTSTRAP@'
);

USE CATALOG fluss_catalog;

CREATE DATABASE IF NOT EXISTS `@DATABASE@`;
USE `@DATABASE@`;

CREATE TABLE IF NOT EXISTS dbz_inventory_customers (
    id INT NOT NULL,
    first_name STRING,
    last_name STRING,
    email STRING,
    __deleted STRING,
    __op STRING,
    __table STRING,
    __source_ts_ms BIGINT,
    __source_ts_ns BIGINT,
    __db STRING,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'table.datalake.enabled' = 'true',
    'table.datalake.freshness' = '@FRESHNESS@',
    'table.datalake.auto-compaction' = '@AUTOCOMPACTION@'
);

CREATE TABLE IF NOT EXISTS dbz_inventory_products (
    id INT NOT NULL,
    name STRING,
    description STRING,
    weight DOUBLE,
    __deleted STRING,
    __op STRING,
    __table STRING,
    __source_ts_ms BIGINT,
    __source_ts_ns BIGINT,
    __db STRING,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'table.datalake.enabled' = 'true',
    'table.datalake.freshness' = '@FRESHNESS@',
    'table.datalake.auto-compaction' = '@AUTOCOMPACTION@'
);

-- the one table whose key is not `id` (matches DQ_PK_OVERRIDES in dq/runner.py)
CREATE TABLE IF NOT EXISTS dbz_inventory_products_on_hand (
    product_id INT NOT NULL,
    quantity INT,
    __deleted STRING,
    __op STRING,
    __table STRING,
    __source_ts_ms BIGINT,
    __source_ts_ns BIGINT,
    __db STRING,
    PRIMARY KEY (product_id) NOT ENFORCED
) WITH (
    'table.datalake.enabled' = 'true',
    'table.datalake.freshness' = '@FRESHNESS@',
    'table.datalake.auto-compaction' = '@AUTOCOMPACTION@'
);

CREATE TABLE IF NOT EXISTS dbz_inventory_orders (
    id INT NOT NULL,
    order_date DATE,
    purchaser INT,
    quantity INT,
    product_id INT,
    __deleted STRING,
    __op STRING,
    __table STRING,
    __source_ts_ms BIGINT,
    __source_ts_ns BIGINT,
    __db STRING,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'table.datalake.enabled' = 'true',
    'table.datalake.freshness' = '@FRESHNESS@',
    'table.datalake.auto-compaction' = '@AUTOCOMPACTION@'
);

SHOW TABLES;
