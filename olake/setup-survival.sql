-- setup-source.sql's publication and slot, aimed at postgres-survival instead.
-- Measurement 3 is the one branch of this series allowed to destroy a slot,
-- and it runs on postgres-survival (5435), never postgres-source (5433).
--
-- Same guard as setup-source.sql: `discover` validates
-- update_method.replication_slot up front and dies with
--   FATAL failed to validate cdc configuration for slot olake_slot: no record found
-- if the slot doesn't already exist, so it is created here first. The guard
-- also makes this script safe to re-run after the slot has been dropped and
-- recreated during the recovery step.
DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_replication_slots WHERE slot_name = 'olake_slot'
  ) THEN
    PERFORM pg_create_logical_replication_slot('olake_slot', 'pgoutput');
  END IF;
END
$$;

DROP PUBLICATION IF EXISTS olake_pub;

CREATE PUBLICATION olake_pub FOR TABLE
  inventory.customers,
  inventory.products,
  inventory.products_on_hand,
  inventory.orders;

SELECT pubname, puballtables FROM pg_publication WHERE pubname = 'olake_pub';
SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = 'olake_pub' ORDER BY tablename;

SELECT slot_name, plugin, slot_type, active, wal_status, invalidation_reason,
       restart_lsn, confirmed_flush_lsn, age(catalog_xmin) AS catalog_xmin_age
FROM pg_replication_slots ORDER BY slot_name;
