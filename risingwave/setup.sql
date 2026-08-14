-- The whole RisingWave stand: one CDC source, four CDC tables, four Iceberg
-- sinks. Applied with `make rw-sql` against the Postgres wire protocol on 4566,
-- which is the only interface this lab needs.
--
-- publication.create.enable lets RisingWave create rw_pub itself; it also
-- creates and holds rw_slot, and keeps a walsender open for the lifetime of the
-- stand. Both are visible in pg_replication_slots and pg_stat_activity.

CREATE SOURCE IF NOT EXISTS pg_source WITH (
  connector = 'postgres-cdc',
  hostname = 'postgres-source',
  port = '5432',
  username = 'postgres',
  password = 'postgres',
  database.name = 'postgres',
  slot.name = 'rw_slot',
  publication.name = 'rw_pub',
  publication.create.enable = 'true'
);

-- The four tables of the lab, unchanged from lab 1. products_on_hand is the one
-- whose key is not `id`.
CREATE TABLE IF NOT EXISTS rw_customers (
  id INT PRIMARY KEY, first_name VARCHAR, last_name VARCHAR, email VARCHAR
) FROM pg_source TABLE 'inventory.customers';

CREATE TABLE IF NOT EXISTS rw_products (
  id INT PRIMARY KEY, name VARCHAR, description VARCHAR, weight DOUBLE PRECISION
) FROM pg_source TABLE 'inventory.products';

CREATE TABLE IF NOT EXISTS rw_products_on_hand (
  product_id INT PRIMARY KEY, quantity INT
) FROM pg_source TABLE 'inventory.products_on_hand';

CREATE TABLE IF NOT EXISTS rw_orders (
  id INT PRIMARY KEY, order_date DATE, purchaser INT, quantity INT, product_id INT
) FROM pg_source TABLE 'inventory.orders';

-- type='upsert' with a primary key is what produces delete files at all, and is
-- what lab 1 used. commit_checkpoint_interval is this chain's equivalent of
-- lab 1's MaxBatchSizeWait=30000 ms; measured freshness lands on it.
--
-- s3.endpoint is not in the REST-catalog documentation but is accepted, which
-- is what makes MinIO reachable at all.

CREATE SINK IF NOT EXISTS s_customers FROM rw_customers WITH (
  connector = 'iceberg', type = 'upsert', primary_key = 'id',
  catalog.type = 'rest',
  catalog.uri = 'http://lakekeeper:8181/catalog',
  catalog.name = 'lakekeeper',
  warehouse.path = 'lakehouse',
  database.name = 'risingwave', table.name = 'customers',
  s3.endpoint = 'http://minio:9000',
  s3.access.key = 'minio', s3.secret.key = 'minio12345',
  s3.region = 'local-01', s3.path.style.access = 'true',
  create_table_if_not_exists = 'true',
  commit_checkpoint_interval = '30'
);

CREATE SINK IF NOT EXISTS s_products FROM rw_products WITH (
  connector = 'iceberg', type = 'upsert', primary_key = 'id',
  catalog.type = 'rest',
  catalog.uri = 'http://lakekeeper:8181/catalog',
  catalog.name = 'lakekeeper',
  warehouse.path = 'lakehouse',
  database.name = 'risingwave', table.name = 'products',
  s3.endpoint = 'http://minio:9000',
  s3.access.key = 'minio', s3.secret.key = 'minio12345',
  s3.region = 'local-01', s3.path.style.access = 'true',
  create_table_if_not_exists = 'true',
  commit_checkpoint_interval = '30'
);

CREATE SINK IF NOT EXISTS s_products_on_hand FROM rw_products_on_hand WITH (
  connector = 'iceberg', type = 'upsert', primary_key = 'product_id',
  catalog.type = 'rest',
  catalog.uri = 'http://lakekeeper:8181/catalog',
  catalog.name = 'lakekeeper',
  warehouse.path = 'lakehouse',
  database.name = 'risingwave', table.name = 'products_on_hand',
  s3.endpoint = 'http://minio:9000',
  s3.access.key = 'minio', s3.secret.key = 'minio12345',
  s3.region = 'local-01', s3.path.style.access = 'true',
  create_table_if_not_exists = 'true',
  commit_checkpoint_interval = '30'
);

CREATE SINK IF NOT EXISTS s_orders FROM rw_orders WITH (
  connector = 'iceberg', type = 'upsert', primary_key = 'id',
  catalog.type = 'rest',
  catalog.uri = 'http://lakekeeper:8181/catalog',
  catalog.name = 'lakekeeper',
  warehouse.path = 'lakehouse',
  database.name = 'risingwave', table.name = 'orders',
  s3.endpoint = 'http://minio:9000',
  s3.access.key = 'minio', s3.secret.key = 'minio12345',
  s3.region = 'local-01', s3.path.style.access = 'true',
  create_table_if_not_exists = 'true',
  commit_checkpoint_interval = '30'
);
