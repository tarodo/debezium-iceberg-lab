-- One publication for the four inventory tables, created before the first sync.
--
-- OLake's docs: "Do not reuse the same replication slot and publication across
-- multiple OLake Go jobs. Sharing them will result in data loss and
-- inconsistencies." So this branch owns exactly one of each, named for itself,
-- and never touches flinkcdc_pub or rw_pub.
--
-- The replication slot is NOT created here. OLake creates olake_slot itself on
-- the first sync, and how many slots it ends up with is a first-hour check.

DROP PUBLICATION IF EXISTS olake_pub;

CREATE PUBLICATION olake_pub FOR TABLE
  inventory.customers,
  inventory.products,
  inventory.products_on_hand,
  inventory.orders;

SELECT pubname, puballtables FROM pg_publication WHERE pubname = 'olake_pub';
SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = 'olake_pub' ORDER BY tablename;

-- The listing this task needs three times: before the first run, after it, and
-- between runs. Every other branch in this series has exactly one slot.
SELECT slot_name, plugin, slot_type, active, wal_status, invalidation_reason,
       restart_lsn, confirmed_flush_lsn, age(catalog_xmin) AS catalog_xmin_age
FROM pg_replication_slots ORDER BY slot_name;
