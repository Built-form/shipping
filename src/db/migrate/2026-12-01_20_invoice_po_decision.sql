-- Approve or reject a commercial invoice that does not match the PO (user,
-- 2026-12-01; docs/invoice-po-match.md). What was found is in extract_json
-- (poMatch); this is what was decided about it, the current decision only
-- (the audit log has every one):
--   { id, decision: 'approved' | 'rejected', note, by, at, issueKeys,
--     email: { sendId, status: 'sending' | 'sent' | 'failed' | 'unknown', to, at, messageId, error } }
-- Written only by src/services/invoice-decision-routes.js, and cleared by a
-- refile. Reading the invoice again never touches it.
--
-- Additive and nullable: NULL is "nobody has decided".

ALTER TABLE shipment_payment_documents ADD COLUMN po_decision_json JSON NULL;
