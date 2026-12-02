-- The Notion archive (docs/notion-archive.md; src/lib/notion-archive.js): the
-- containers and papers our team kept in the Notion database "Import
-- (Container)" before ShipLine held them. Filled ONCE by
-- tools/import-notion-archive.js, and read only by
-- src/services/notion-archive-routes.js for the Files page.
--
-- Its OWN two tables, deliberately not rows in the live document tables: a
-- bill of lading in shipment_forwarder_documents is on the forwarder portal at
-- once and needs a forwarder; a proof of payment in shipment_payment_documents
-- counts as an unused proof; and most of these containers were never in
-- ShipLine at all. Nothing else reads these tables and nothing writes to them
-- after the import.
--
-- notion_archive_containers: one row per Notion page that has a number of ours.
--   notion_page_id     the Notion page. Unique: a second run adds nothing twice.
--   internal_number    our container number, as ShipLine's reference is. NOT a
--                      link to shipments: an archive container is not a
--                      shipment, even when ShipLine has one of that number.
--   container_number   the carrier's number as typed in Notion (some lack a
--                      digit; one row is "LCL Shipments").
--   entity             'JFA', 'HW' or 'HW, JFA'.
--   notes              free text typed in the page, one line each.
--   properties_json    the page's other Notion columns as they were (ticks,
--                      check dates, who checked), kept so nothing is lost.
--                      Not sent to the page.
--
-- notion_archive_files: one row per file block of those pages.
--   notion_block_id    the Notion block. Unique: a second run adds nothing twice.
--   type               what the Files page calls it (FILE_TYPES in the lib).
--   section_label      the Notion heading it was under, as typed.
--   s3_key             the PO bucket, notion-archive/<number>/<block>/<name>.
--   mrn                read off a CDS report's own text by the import (not AI),
--                      when exactly one is in it.
--   position           its place in the page.
--   notion_created_at  when it was added in Notion (UTC).
--
-- No soft delete, no FKs.

CREATE TABLE IF NOT EXISTS notion_archive_containers (
    id INT NOT NULL AUTO_INCREMENT,
    notion_page_id VARCHAR(64) NOT NULL,
    internal_number INT NOT NULL,
    container_number VARCHAR(100) NULL,
    entity VARCHAR(32) NULL,
    port_date DATE NULL,
    notes TEXT NULL,
    properties_json JSON NULL,
    notion_created_at DATETIME NULL,
    imported_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uniq_notion_page (notion_page_id),
    KEY idx_internal_number (internal_number)
);

CREATE TABLE IF NOT EXISTS notion_archive_files (
    id INT NOT NULL AUTO_INCREMENT,
    container_id INT NOT NULL,
    notion_block_id VARCHAR(64) NOT NULL,
    type VARCHAR(32) NOT NULL,
    section_label VARCHAR(255) NULL,
    filename VARCHAR(255) NOT NULL,
    s3_key VARCHAR(512) NOT NULL,
    content_type VARCHAR(100) NULL,
    file_size INT NULL,
    mrn VARCHAR(32) NULL,
    position INT NOT NULL DEFAULT 0,
    notion_created_at DATETIME NULL,
    imported_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uniq_notion_block (notion_block_id),
    KEY idx_container (container_id, position)
);
