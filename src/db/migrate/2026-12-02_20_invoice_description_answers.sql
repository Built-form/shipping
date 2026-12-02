-- The AI's answers on invoice descriptions against the PO (docs/invoice-po-match.md),
-- one row per pair of words, shared by every Lambda (src/services/invoice-description-answers.js).
--
-- Why it is in the database: the HTTP API stops waiting at 30 s, but the Lambda goes on
-- and the model's answer still arrives. The portal's review answers "still comparing"
-- (202) instead of timing out, and asks again; the next request, on whichever Lambda,
-- finds the answer here, or sees that one is on its way (pending) and waits for it
-- rather than asking the model again (the user, 2026-12-02).
--
--   pair_key      sha256 of [the judge's version (prompt, models, thinking), PO words,
--                 invoice words]: changing the model or the prompt asks again
--   status        pending (a Lambda is asking the model; claim says which) | done
--   verdict       same | different | unsure, when done
--   started_at    when the pending ask started: one older than 5 minutes is taken over
--
-- New and additive: nothing reads it but that module. Rows are never updated by hand;
-- deleting any of them only means the model is asked again.

CREATE TABLE IF NOT EXISTS invoice_description_answers (
    pair_key CHAR(64) NOT NULL,
    status VARCHAR(12) NOT NULL,
    claim CHAR(32) NULL,
    po_text VARCHAR(1000) NULL,
    invoice_text VARCHAR(2000) NULL,
    verdict VARCHAR(12) NULL,
    reason VARCHAR(300) NULL,
    model VARCHAR(64) NULL,
    started_at DATETIME(3) NOT NULL,
    answered_at DATETIME(3) NULL,
    PRIMARY KEY (pair_key),
    KEY idx_status_started (status, started_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
