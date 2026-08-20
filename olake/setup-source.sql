-- One publication and one replication slot for the four inventory tables,
-- created before the first sync.
--
-- OLake's docs: "Do not reuse the same replication slot and publication across
-- multiple OLake Go jobs. Sharing them will result in data loss and
-- inconsistencies." So this branch owns exactly one of each, named for itself,
-- and never touches flinkcdc_pub or rw_pub.
--
-- olake_slot IS created here, ahead of everything else. Desk research (and an
-- earlier version of this comment) assumed OLake creates it on the first sync;
-- running it disproved that. OLake v0.9.3's `discover` validates
-- update_method.replication_slot up front and dies immediately if it doesn't
-- already exist:
--   FATAL failed to validate cdc configuration for slot olake_slot: no record found
-- `discover` always runs before `sync` (it produces streams.json), so in
-- practice the slot must exist before either command works. Guarded on
-- pg_replication_slots so this script stays safe to re-run against a stand
-- that already has the slot (needed for the survival-instance measurements,
-- which run this same script against postgres-survival).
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

-- The listing this task needs three times: before the first run, after it, and
-- between runs. Every other branch in this series has exactly one slot.
SELECT slot_name, plugin, slot_type, active, wal_status, invalidation_reason,
       restart_lsn, confirmed_flush_lsn, age(catalog_xmin) AS catalog_xmin_age
FROM pg_replication_slots ORDER BY slot_name;
