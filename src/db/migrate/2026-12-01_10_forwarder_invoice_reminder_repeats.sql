-- Forwarder invoice reminders are repeated every other day (the user,
-- 2026-12-01; docs/forwarder-invoice-reminders.md). Until now a forwarder was
-- asked for a container's invoice once.
--
-- forwarder_invoice_reminder_claims: the pace, one row per forwarder (and per
-- `held`: copies to the hold inbox are paced apart from real sends, so lifting
-- the hold emails each forwarder on the next run).
--   last_sent_at  when that forwarder's latest email went, UTC. Also the claim
--                 that stops a second email inside two days: a run takes the
--                 forwarder by moving it forward, under a minimum gap
--                 (MIN_GAP_HOURS in src/lib/forwarder-invoice-reminders.js)
--   send_count    emails sent to it so far
-- Seeded from the emails already sent, so a forwarder emailed on 2026-12-01 is
-- next emailed two days later, not on the first run after this.
--
-- forwarder_invoice_reminder_containers: a container is now listed in every
-- email that asks about it, so "once per container and forwarder" is no longer
-- a key. The plain index is added before the unique one is dropped. This drop
-- is the one step here that is not additive: the code live before it (which
-- runs only from the 01:30 UTC schedule) relies on the key to ask once, so
-- this is deployed with the code, not ahead of it.
--
-- Written by shipping only. No foreign keys, no ENUMs, UTC timestamps.

CREATE TABLE IF NOT EXISTS forwarder_invoice_reminder_claims (
    forwarder_id INT       NOT NULL,                 -- forwarders.id
    held         TINYINT   NOT NULL DEFAULT 0,
    last_sent_at DATETIME  NOT NULL,
    send_count   INT       NOT NULL DEFAULT 0,
    updated_at   TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (forwarder_id, held)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

INSERT IGNORE INTO forwarder_invoice_reminder_claims (forwarder_id, held, last_sent_at, send_count)
SELECT m.forwarder_id, m.held, MAX(m.sent_at), COUNT(*)
  FROM forwarder_invoice_reminders m
 WHERE m.sent_at IS NOT NULL
 GROUP BY m.forwarder_id, m.held;

ALTER TABLE forwarder_invoice_reminder_containers ADD INDEX idx_forwarder_invoice_reminder_pair (shipment_id, forwarder_id, held);

ALTER TABLE forwarder_invoice_reminder_containers DROP INDEX uq_forwarder_invoice_reminder_once;
