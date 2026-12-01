-- A customs paper our team add by hand goes through the entry's two steps
-- (the user, 2026-12-01; docs/forwarder-containers.md "The customs entry, in
-- two steps"): a draft or the submitted entry that a forwarder emailed us
-- instead of uploading is checked, then approved or sent back with a reason,
-- exactly as one uploaded on the portal. An upload keeps our answer on its own
-- row (jportal.forwarder_uploads); a paper added here has no upload, so its
-- answer is kept on the document:
--
--   review_status     NULL      not a step: every row from before this, every
--                               bill of lading and other paper, and a customs
--                               paper accepted from the portal (its answer is
--                               on its upload)
--                     open      added by our team, waiting for our answer
--                     approved  approved
--                     returned  a draft declined, or changes asked to the entry:
--                               decided_note says why, in words the forwarder reads
--   decided_note      our words: the reason, or a note beside an approval
--   decided_by_email  who of our team answered
--   decided_at        when (UTC)
--
-- Written only by src/services/forwarder-upload-routes.js. Additive and
-- nullable: nothing that reads the table today is changed, and no existing row
-- becomes a step.

ALTER TABLE shipment_forwarder_documents
    ADD COLUMN review_status VARCHAR(16) NULL,
    ADD COLUMN decided_note VARCHAR(500) NULL,
    ADD COLUMN decided_by_email VARCHAR(255) NULL,
    ADD COLUMN decided_at DATETIME NULL;
