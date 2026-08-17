-- Drop RisingWave's CDC objects so setup.sql can rebuild them from a fresh
-- snapshot. The Iceberg tables are NOT dropped: DROP SINK removes the sink, not
-- the table it wrote, and this branch needs those tables with their accumulated
-- delete files intact — they are the thing under measurement.
--
-- Why this file exists at all. RisingWave persists the Debezium offset in its
-- own state. When the stand is brought back up days later, that offset points
-- into WAL Postgres has long recycled, and RisingWave resumes with
-- snapshot.mode=no_data, so it cannot fall back to a re-snapshot:
--
--   io.debezium.DebeziumException: The connector is trying to read change
--   stream starting at ... lsn=LSN{0/AC30F58} ... but this is no longer
--   available on the server. Reconfigure the connector to use a snapshot mode
--   when needed.
--
-- With errors.max.retries = -1 it retries that forever rather than failing, so
-- the symptom is a writer that looks healthy and never advances.

DROP SINK IF EXISTS s_customers;
DROP SINK IF EXISTS s_products;
DROP SINK IF EXISTS s_products_on_hand;
DROP SINK IF EXISTS s_orders;

DROP TABLE IF EXISTS rw_customers;
DROP TABLE IF EXISTS rw_products;
DROP TABLE IF EXISTS rw_products_on_hand;
DROP TABLE IF EXISTS rw_orders;

DROP SOURCE IF EXISTS pg_source;
