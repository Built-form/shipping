-- The customs papers our team added for a forwarder, as that forwarder is told
-- of them on the supplier portal (the user, 2026-12-01;
-- docs/forwarder-containers.md "The customs entry, in two steps"): a draft or
-- the submitted entry they emailed us instead of uploading, which our team
-- filed and then answer like an upload. The container's page shows it in the
-- step it belongs to, with our answer, so it stops asking for a file we
-- already hold.
--
-- One row per paper that IS a step (review_status is not NULL: 2026-12-01_31)
-- and is still kept. Never a paper accepted from the portal (the forwarder's
-- own upload says that), never a bill of lading or another paper.
--
-- UNLIKE portal_forwarder_documents_v THIS VIEW HAS A FORWARDER, and the paper
-- is that company's alone, as its own customs uploads are: the portal gives a
-- row only to a contact of forwarder_id, on a container that company still
-- works on (its own join on portal_forwarder_containers_v).
--
-- No storage key and no address: the forwarder sent the file, and the page
-- names it without offering it. Nothing says who of our team added or
-- answered it.
--
-- `kind` and `review_status` are wrapped in CONVERT(… USING utf8mb4)
-- (src/lib/view-collations.js): a caller compares them with a literal, under
-- either session collation.
--
-- SQL SECURITY DEFINER and CREATE OR REPLACE, as 2026-11-26_10: the portal's
-- login reads the view and gains no right on the table under it. No grant
-- until 2026-12-01_33.
--
-- Rollback, once no deployed portal reads it: DROP VIEW
-- portal_forwarder_customs_papers_v. Nothing else refers to it.

CREATE OR REPLACE SQL SECURITY DEFINER VIEW portal_forwarder_customs_papers_v AS
SELECT
  d.id                                       AS paper_id,
  d.shipment_id                              AS shipment_id,
  d.forwarder_id                             AS forwarder_id,
  CONVERT(d.kind USING utf8mb4)              AS kind,
  d.filename                                 AS filename,
  d.file_size                                AS file_size,
  d.reference                                AS reference,
  CONVERT(d.review_status USING utf8mb4)     AS review_status,
  d.decided_note                             AS decided_note,
  d.decided_at                               AS decided_at,
  d.created_at                               AS added_at
FROM shipment_forwarder_documents d
WHERE d.deleted_at IS NULL
  AND d.forwarder_upload_id IS NULL
  AND d.kind IN ('customs_draft', 'customs_entry')
  AND d.review_status IS NOT NULL;
