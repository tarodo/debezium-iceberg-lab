-- One publication for all four tables, created before the job starts.
--
-- Without this, every postgres-cdc source in the STATEMENT SET tries to create
-- the publication itself, under the same default name, at the same moment:
--
--   io.debezium.jdbc.JdbcConnectionException: ERROR: duplicate key value
--   violates unique constraint "pg_publication_pubname_index"
--
-- and the job sits in RESTARTING forever. Four sources in one job is the normal
-- shape for this connector, so the race is not exotic — it is what you get by
-- following the obvious path. Pre-creating the publication and disabling
-- autocreate is also what RisingWave does with rw_pub, so this keeps the two
-- stands comparable rather than papering over a difference.
--
-- Replication slots are NOT created here. Flink CDC creates one per source
-- table itself, and what it does with them across a stop/start cycle is
-- measurement 6.

DROP PUBLICATION IF EXISTS flinkcdc_pub;

CREATE PUBLICATION flinkcdc_pub FOR TABLE
  inventory.customers,
  inventory.products,
  inventory.products_on_hand,
  inventory.orders;

SELECT pubname, puballtables FROM pg_publication WHERE pubname = 'flinkcdc_pub';
SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = 'flinkcdc_pub' ORDER BY tablename;
