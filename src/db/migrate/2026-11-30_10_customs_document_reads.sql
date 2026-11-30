-- Customs-entry check (docs/customs-entry-check.md): what the model read off a
-- document the check holds a customs entry against, kept so that a document is
-- read once. Today: a bill of lading (a supplier's telex release, or one a
-- forwarder sent), for its packages and gross weight.
--
--   s3_key        the file, in our document bucket: one reading per file
--   kind          'bill_of_lading'
--   extract_json  the reading, as the model gave it
--
-- The check runs without this table (it then reads the document every time).
-- No FKs, UTC. CREATE TABLE IF NOT EXISTS: safe to run twice.
--
-- Rollback (once no deployed code reads it): DROP TABLE customs_document_reads.

CREATE TABLE IF NOT EXISTS customs_document_reads (
    id INT NOT NULL AUTO_INCREMENT,
    s3_key VARCHAR(500) NOT NULL,
    kind VARCHAR(32) NOT NULL,
    extract_json JSON NULL,
    model VARCHAR(64) NULL,
    read_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uq_customs_document_read (s3_key)
);
