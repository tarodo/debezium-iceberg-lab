-- RisingWave with its two Iceberg-sink defaults actually set.
--
-- Identical to setup.sql in every other respect: same source, same four tables,
-- same catalog, same commit_checkpoint_interval. Only the sink parameters below
-- differ, because a comparison against the 2026-08-14 run is void if anything
-- else moves.
--
-- Parameters set here, with their defaults:
--
--   enable_compaction        = true                 default: false
--   compaction_interval_sec  = 120                  default: 3600
--   compaction.type          = files-with-delete    default: full
--   is_exactly_once          = (not set)            default: true  <- on all along
--
-- `files-with-delete` targets data files carrying delete files, which is the
-- entire problem in this series. `full` rewrites everything and answers a
-- different question.
--
-- enable_compaction is a LICENSED feature. On a host with more than 4 CPU cores
-- the built-in license key is not effective and this DDL fails validation with
-- "feature IcebergCompaction is not available due to license error". The compose
-- file pins the container with cpuset for that reason.

CREATE SOURCE IF NOT EXISTS pg_source WITH (
  connector = 'postgres-cdc',
  hostname = 'postgres-source', port = '5432',
  username = 'postgres', password = 'postgres',
  database.name = 'postgres',
  slot.name = 'rw_slot', publication.name = 'rw_pub',
  publication.create.enable = 'true'
);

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

CREATE SINK IF NOT EXISTS s_customers FROM rw_customers WITH (
  connector = 'iceberg', type = 'upsert', primary_key = 'id',
  catalog.type = 'rest', catalog.uri = 'http://lakekeeper:8181/catalog',
  catalog.name = 'lakekeeper', warehouse.path = 'lakehouse',
  database.name = 'risingwave', table.name = 'customers',
  s3.endpoint = 'http://minio:9000',
  s3.access.key = 'minio', s3.secret.key = 'minio12345',
  s3.region = 'local-01', s3.path.style.access = 'true',
  create_table_if_not_exists = 'true',
  commit_checkpoint_interval = '30',
  enable_compaction = 'true',
  compaction_interval_sec = '120',
  compaction.type = 'files-with-delete'
);

CREATE SINK IF NOT EXISTS s_products FROM rw_products WITH (
  connector = 'iceberg', type = 'upsert', primary_key = 'id',
  catalog.type = 'rest', catalog.uri = 'http://lakekeeper:8181/catalog',
  catalog.name = 'lakekeeper', warehouse.path = 'lakehouse',
  database.name = 'risingwave', table.name = 'products',
  s3.endpoint = 'http://minio:9000',
  s3.access.key = 'minio', s3.secret.key = 'minio12345',
  s3.region = 'local-01', s3.path.style.access = 'true',
  create_table_if_not_exists = 'true',
  commit_checkpoint_interval = '30',
  enable_compaction = 'true',
  compaction_interval_sec = '120',
  compaction.type = 'files-with-delete'
);

CREATE SINK IF NOT EXISTS s_products_on_hand FROM rw_products_on_hand WITH (
  connector = 'iceberg', type = 'upsert', primary_key = 'product_id',
  catalog.type = 'rest', catalog.uri = 'http://lakekeeper:8181/catalog',
  catalog.name = 'lakekeeper', warehouse.path = 'lakehouse',
  database.name = 'risingwave', table.name = 'products_on_hand',
  s3.endpoint = 'http://minio:9000',
  s3.access.key = 'minio', s3.secret.key = 'minio12345',
  s3.region = 'local-01', s3.path.style.access = 'true',
  create_table_if_not_exists = 'true',
  commit_checkpoint_interval = '30',
  enable_compaction = 'true',
  compaction_interval_sec = '120',
  compaction.type = 'files-with-delete'
);

CREATE SINK IF NOT EXISTS s_orders FROM rw_orders WITH (
  connector = 'iceberg', type = 'upsert', primary_key = 'id',
  catalog.type = 'rest', catalog.uri = 'http://lakekeeper:8181/catalog',
  catalog.name = 'lakekeeper', warehouse.path = 'lakehouse',
  database.name = 'risingwave', table.name = 'orders',
  s3.endpoint = 'http://minio:9000',
  s3.access.key = 'minio', s3.secret.key = 'minio12345',
  s3.region = 'local-01', s3.path.style.access = 'true',
  create_table_if_not_exists = 'true',
  commit_checkpoint_interval = '30',
  enable_compaction = 'true',
  compaction_interval_sec = '120',
  compaction.type = 'files-with-delete'
);
