-- Per-forwarder switch for the automatic invoice reminders
-- (src/services/forwarder-invoice-reminders.js, docs/forwarder-invoice-reminders.md).
--
-- send_invoice_reminders   1 = the daily sweep may email this forwarder for
--                          its invoices; 0 = it never does. Ticked on the
--                          forwarder's form in ShipLine (Freight > Forwarders).
--
-- Defaults to 1, so every forwarder already on the list keeps being reminded
-- as before until someone unticks it.
ALTER TABLE forwarders ADD COLUMN send_invoice_reminders TINYINT(1) NOT NULL DEFAULT 1;
