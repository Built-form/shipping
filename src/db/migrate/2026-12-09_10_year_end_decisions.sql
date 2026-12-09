-- The year-end cut-off page (docs/year-end.md; src/lib/year-end.js): a
-- person's decision on a consignment the dates could not sort. Read and
-- written only by src/services/year-end-routes.js.
--
-- The page sorts every consignment by the carrier's own dates and the
-- warehouse's receipts. One with no carrier date (road, a courier, tracking
-- that never started) lands on its "to check" list, and somebody reads the
-- bill of lading or the proof of collection and says whether it was already
-- on its way on the cut-off date. That answer is kept here, so next year's
-- auditor sees who decided, when and why.
--
-- year_end_decisions: at most one row per cut-off date and consignment.
--   cut_off           the year-end date the decision is for. The same
--                     consignment can be decided again for another date.
--   consignment_key   the page's key for it: 'shipment:<shipments.id>' when
--                     its lines are on a shipment, else 'ref:<our number>|
--                     <carrier number>'. NOT a foreign key: a decision
--                     outlives a shipment that is merged or removed.
--   reference         our number for it, as it was when decided. For a person
--   carrier_number    reading the table; the page never matches on these.
--   decision          'include' (count it as in transit on the cut-off date)
--                     or 'exclude'.
--   note              why. Never empty: the routes refuse a decision without it.
--   decided_by_email  who decided last.
--   decided_at        when, UTC.
--
-- Taking a decision back deletes its row. What it was, and every change, is
-- in audit_log under entity_type 'year_end_decision'.
--
-- No FKs, no soft delete.

CREATE TABLE IF NOT EXISTS year_end_decisions (
    id INT NOT NULL AUTO_INCREMENT,
    cut_off DATE NOT NULL,
    consignment_key VARCHAR(190) NOT NULL,
    reference VARCHAR(100) NULL,
    carrier_number VARCHAR(255) NULL,
    decision VARCHAR(10) NOT NULL,
    note VARCHAR(500) NOT NULL,
    decided_by_email VARCHAR(255) NOT NULL,
    decided_at DATETIME NOT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uniq_year_end_decision (cut_off, consignment_key)
);
