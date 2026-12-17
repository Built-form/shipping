-- Withdrawing clearance instructions sent by mistake (docs/clearance-instructions.md,
-- "Withdrawing a sheet"). The user, 2026-12-17, after a version 1 went to the
-- forwarder by accident: a sheet already sent can be withdrawn, so the forwarder's
-- portal page no longer lists or serves it.
--
-- withdrawn_at        when it was withdrawn (UTC); NULL = still given.
-- withdrawn_by_email  who withdrew it.
--
-- The row is kept: it is the record of what was emailed. Its version number is
-- kept too, so the next sheet is never numbered like one already sent.
-- The email cannot be called back; withdrawing only takes the file off the portal.
--
-- portal_forwarder_clearance_v of 2026-11-24_21, word for word, with withdrawn
-- sheets left out. No string literal is added (README, "Views and the proxy's
-- collation"): the new condition is IS NULL on a timestamp.
--
-- Additive and nullable. Rollback (once no deployed code reads the columns):
-- re-run the view of 2026-11-24_21, then DROP COLUMN withdrawn_by_email,
-- DROP COLUMN withdrawn_at.

ALTER TABLE shipment_clearance_instructions ADD COLUMN withdrawn_at TIMESTAMP NULL DEFAULT NULL;

ALTER TABLE shipment_clearance_instructions ADD COLUMN withdrawn_by_email VARCHAR(255) NULL;

CREATE OR REPLACE SQL SECURITY DEFINER VIEW portal_forwarder_clearance_v AS
SELECT c.id,
       c.shipment_id,
       c.forwarder_id,
       c.version,
       c.filename,
       c.csv,
       n.sent_at
  FROM shipment_clearance_instructions c
  JOIN freight_container_notices n ON n.id = c.notice_id
 WHERE n.status = 'sent'
   AND c.withdrawn_at IS NULL;
