-- Forwarder invoice reminders (docs/forwarder-invoice-reminders.md).
--
-- Two weeks before a container's ETA, each forwarder attached to it (freight,
-- delivery or customs) that has not sent its invoice on the supplier portal is
-- emailed a link to the container's page, ONCE
-- (src/services/forwarder-invoice-reminders.js, Lambda
-- sendForwarderInvoiceReminders). One email per FORWARDER per run covers all of
-- its containers that became due, so a forwarder with three containers on one
-- vessel gets one email, not three.
--
-- forwarder_invoice_reminders: one row per email.
--   claimed_at   when the run took these containers, UTC, before the email went
--   sent_at      when the email went, UTC. NULL = a claim: the run is sending,
--                or it stopped before it could. A claim older than 30 minutes
--                is removed by the next run, and its containers are asked again
--   held         1 = the email went to the hold inbox instead of the forwarder
--                (HOLD_INBOX in src/lib/forwarder-invoice-reminders.js: on
--                until further notice, the user, 2026-11-30). sent_to is then
--                that inbox and held_for the contacts it would have gone to
-- forwarder_invoice_reminder_containers: the containers an email asked about.
--   UNIQUE (shipment_id, forwarder_id, held): a forwarder is asked for a
--   container's invoice once, whatever happens to the ETA afterwards, and two
--   runs at the same moment cannot both ask. `held` is in the key so that a
--   held copy does not use up the forwarder's one email: the hold inbox gets
--   each container once, and once the hold is lifted the forwarder is still
--   asked about whatever is due then.
--   eta          the ETA the container had when it was asked about
--
-- The emails that went to a forwarder are listed on ShipLine's Email Receipts
-- page: email_receipts, email_type 'forwarder_invoice_reminder', send_table
-- 'forwarder_invoice_reminders', send_id = the email's id here. A held copy is
-- not: no forwarder was emailed.
--
-- Written by shipping only. No foreign keys, no ENUMs, UTC timestamps, as the
-- other tables.

CREATE TABLE IF NOT EXISTS forwarder_invoice_reminders (
    id                INT          NOT NULL AUTO_INCREMENT,
    forwarder_id      INT          NOT NULL,                 -- forwarders.id
    forwarder_name    VARCHAR(255) NULL,
    held              TINYINT      NOT NULL DEFAULT 0,
    sent_to           JSON         NULL,
    held_for          JSON         NULL,
    subject           VARCHAR(500) NULL,
    front_message_uid VARCHAR(128) NULL,
    claimed_at        DATETIME     NOT NULL,
    sent_at           DATETIME     NULL,
    created_at        TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    KEY idx_forwarder_invoice_reminders_forwarder (forwarder_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS forwarder_invoice_reminder_containers (
    id                 INT          NOT NULL AUTO_INCREMENT,
    reminder_id        INT          NOT NULL,                -- forwarder_invoice_reminders.id
    shipment_id        INT          NOT NULL,                -- shipments.id
    forwarder_id       INT          NOT NULL,                -- forwarders.id
    held               TINYINT      NOT NULL DEFAULT 0,      -- its email's `held`
    shipment_reference VARCHAR(255) NULL,
    eta                DATE         NULL,
    created_at         TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uq_forwarder_invoice_reminder_once (shipment_id, forwarder_id, held),
    KEY idx_forwarder_invoice_reminder_containers_reminder (reminder_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
