-- Customs sign-off (src/services/customs-signoff-routes.js): someone ticks
-- every document on a fixed checklist for one booked container and types
-- their name to say they have checked everything. Until a live row exists
-- for the container, ShipLine shows a customs-officer icon on its card.
--
-- Kept under the container number as TEXT, like container_photos, so a
-- rename moves it (shipment-rename.js PAPER_TABLES); container_kind and
-- draft_container_id are there only so it fits that list (always 'booked'
-- and NULL here).
--
-- `items` is the checklist as it was ticked: [{ key, label }], a copy of the
-- labels, so changing the list later never rewrites an old sign-off.
-- Reopening soft-deletes the row (deleted_at); the icon comes back.
CREATE TABLE IF NOT EXISTS container_customs_signoffs (
    id INT NOT NULL AUTO_INCREMENT,
    container_kind VARCHAR(16) NOT NULL DEFAULT 'booked',
    container_number VARCHAR(100) NOT NULL,
    draft_container_id INT NULL,
    items JSON NOT NULL,
    checked_by_name VARCHAR(100) NOT NULL,
    checked_by_email VARCHAR(255) NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    deleted_at DATETIME NULL,
    deleted_by_email VARCHAR(255) NULL,
    PRIMARY KEY (id),
    KEY idx_container (container_number),
    KEY idx_draft_container (draft_container_id)
);
