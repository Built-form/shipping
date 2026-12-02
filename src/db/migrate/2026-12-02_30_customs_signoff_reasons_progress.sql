-- Customs sign-off, second pass (src/services/customs-signoff-routes.js).
--
-- issues_note   why it was fine to sign while an AI check still showed
--               ISSUES or CHECK (required then; NULL otherwise).
-- snapshot      what was on file and what the AI checks said at sign-off,
--               as the pop-up saw it: { files: { <item key>: [<source:id>…] },
--               names: { <source:id>: filename }, ai: { <check>: tone } }.
--               The pop-up compares it with now to say what changed since.
--
-- `items` rows gain { state: 'checked' | 'not_needed', reason }: a document
-- that is not on file can only be marked "not needed", with a reason. An old
-- row has neither field and reads as checked.
--
-- Additive and nullable.
ALTER TABLE container_customs_signoffs ADD COLUMN issues_note VARCHAR(2000) NULL;

ALTER TABLE container_customs_signoffs ADD COLUMN snapshot JSON NULL;

-- Ticks saved before signing, so a check can be done over several visits:
-- one live row per booked container, { <item key>: { state, reason } },
-- removed when the container is signed off. Shaped like the other papers
-- kept under a container number, so a rename moves it (shipment-rename.js).
CREATE TABLE IF NOT EXISTS container_customs_signoff_progress (
    id INT NOT NULL AUTO_INCREMENT,
    container_kind VARCHAR(16) NOT NULL DEFAULT 'booked',
    container_number VARCHAR(100) NOT NULL,
    draft_container_id INT NULL,
    items JSON NOT NULL,
    updated_by_email VARCHAR(255) NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NULL DEFAULT NULL ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    KEY idx_container (container_number),
    KEY idx_draft_container (draft_container_id)
);
