-- Synthetic XID burn.
--
-- The generator runs one operation every two seconds, so it burns ~43 200
-- transactions a day. The thresholds on this instance are lowered 2000x, but
-- even 800 000 XIDs would take nineteen days at that rate. A server-side
-- procedure with COMMIT inside the loop burns them in seconds.
--
-- Every number produced with this is labelled "synthetic burn" in the note. It
-- is a proof that the chain exists, not a rate anyone would observe.

CREATE OR REPLACE PROCEDURE burn_xids(n bigint) LANGUAGE plpgsql AS $$
DECLARE i bigint := 0;
BEGIN
  WHILE i < n LOOP
    PERFORM txid_current();   -- assigns a real XID, not a virtual one
    COMMIT;
    i := i + 1;
  END LOOP;
END $$;
