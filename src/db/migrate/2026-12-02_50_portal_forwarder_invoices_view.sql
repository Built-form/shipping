-- portal_forwarder_documents_v of 2026-11-26_10, with forwarders' invoices
-- added (the user, 2026-12-02): a forwarder on a container may download the
-- invoice ANOTHER forwarder sent for it (a customs broker needs the freight
-- invoice). The first five kinds are as they were, word for word; each gains a
-- `forwarder_id` that is NULL.
--
--   forwarder_invoice   a balance invoice on the shipment that is a
--                       forwarder's, with that forwarder's id in
--                       `forwarder_id`. Whose it is, in this order:
--                         1. the id it was filed with (accepted from the
--                            portal, or filed by id in ShipLine);
--                         2. else a live payment on that container to a
--                            forwarder (payment_extras.forwarder_id) under
--                            the same name: ShipLine files an invoice under
--                            the name the forwarder is PAID under there;
--                         3. else a live forwarder of that name on the
--                            Forwarders list.
--                       Names are compared trimmed, under the columns' own
--                       collation (all four are utf8mb4_0900_ai_ci). An
--                       invoice whose name is none of these is not in it: on
--                       TEST on 2026-12-02 those were all suppliers' invoices
--                       under a misspelt name. One filed by NAME under a
--                       supplier with goods on board is that supplier's
--                       (commercial_invoice, unchanged), never in both lists.
--
-- `forwarder_id` is there so the portal can leave out the caller's OWN
-- company's invoices (they see what they sent on their upload cards); it is
-- never shown. Who may read a row is still the portal's join on
-- portal_forwarder_containers_v (a company attached to the container in full),
-- as for every other kind: the user chose on 2026-12-02 that every attached
-- forwarder sees another forwarder's invoice, its prices included.
--
-- The portal's login keeps its SELECT on the view: CREATE OR REPLACE keeps a
-- view's grants (2026-11-26_11). No new grant, and its role already reads the
-- `shipment-payments/` folder of the bucket.
--
-- A portal build from before this reads named columns and leaves out a kind it
-- does not know, so this goes FIRST. A portal build that reads forwarder_id
-- needs it: shipping migrates before jportal deploys.
--
-- Every `kind` is wrapped in CONVERT(… USING utf8mb4), in every branch
-- (src/lib/view-collations.js). SQL SECURITY DEFINER, as 2026-11-26_10.
--
-- Rollback, once no deployed portal reads forwarder_id: re-run the statement of
-- 2026-11-26_10 (CREATE OR REPLACE, the grant is kept).

CREATE OR REPLACE SQL SECURITY DEFINER VIEW portal_forwarder_documents_v AS
SELECT
  d.shipment_id                              AS shipment_id,
  CONVERT('bill_of_lading' USING utf8mb4)    AS kind,
  d.id                                       AS document_id,
  NULL                                       AS supplier_name,
  d.filename                                 AS filename,
  d.s3_key                                   AS s3_key,
  d.content_type                             AS content_type,
  d.file_size                                AS file_size,
  d.created_at                               AS filed_at,
  NULL                                       AS forwarder_id
FROM shipment_forwarder_documents d
WHERE d.deleted_at IS NULL
  AND d.kind = 'bill_of_lading'

UNION ALL

SELECT
  t.shipment_id,
  CONVERT('telex_release' USING utf8mb4),
  t.id,
  t.supplier_name,
  t.filename,
  t.s3_key,
  t.content_type,
  t.file_size,
  t.created_at,
  NULL
FROM shipment_telex_releases t
WHERE t.deleted_at IS NULL

UNION ALL

SELECT
  s.id,
  CONVERT('packing_list' USING utf8mb4),
  pl.id,
  pl.supplier_name,
  pl.filename,
  pl.s3_key,
  pl.content_type,
  pl.file_size,
  pl.created_at,
  NULL
FROM shipments s
JOIN packing_lists pl ON pl.container_kind = 'booked' AND pl.container_number = s.reference
WHERE s.deleted_at IS NULL AND s.merged_into_id IS NULL
  AND NULLIF(TRIM(s.reference), '') IS NOT NULL
  AND pl.deleted_at IS NULL AND pl.superseded_by_id IS NULL

UNION ALL

SELECT
  s.id,
  CONVERT('packing_list' USING utf8mb4),
  pl.id,
  pl.supplier_name,
  pl.filename,
  pl.s3_key,
  pl.content_type,
  pl.file_size,
  pl.created_at,
  NULL
FROM shipments s
JOIN draft_containers dc ON dc.closed_reason = 'converted' AND dc.container_number = s.reference
JOIN packing_lists pl ON pl.container_kind = 'draft' AND pl.draft_container_id = dc.id
WHERE s.deleted_at IS NULL AND s.merged_into_id IS NULL
  AND NULLIF(TRIM(s.reference), '') IS NOT NULL
  AND pl.deleted_at IS NULL AND pl.superseded_by_id IS NULL

UNION ALL

SELECT
  i.shipment_id,
  CONVERT('commercial_invoice' USING utf8mb4),
  i.id,
  i.supplier_name,
  i.filename,
  i.s3_key,
  i.content_type,
  i.file_size,
  i.created_at,
  NULL
FROM shipment_payment_documents i
WHERE i.deleted_at IS NULL
  AND i.doc_kind = 'balance_invoice'
  AND i.shipment_id IS NOT NULL
  AND i.forwarder_id IS NULL
  AND EXISTS (
        SELECT 1
          FROM orders o
         WHERE o.deleted_at IS NULL
           AND (o.shipment_id = i.shipment_id
                OR o.id IN (SELECT sl.order_id FROM shipment_lines sl WHERE sl.shipment_id = i.shipment_id))
           AND TRIM(o.supplier) = TRIM(i.supplier_name))

UNION ALL

SELECT
  v.shipment_id,
  CONVERT('forwarder_invoice' USING utf8mb4),
  v.id,
  v.supplier_name,
  v.filename,
  v.s3_key,
  v.content_type,
  v.file_size,
  v.created_at,
  v.forwarder_id
FROM (
  SELECT i.shipment_id, i.id, i.supplier_name, i.filename, i.s3_key, i.content_type, i.file_size, i.created_at,
         i.forwarder_id IS NOT NULL AS filed_with_id,
         COALESCE(i.forwarder_id,
                  (SELECT MIN(x.forwarder_id)
                     FROM payment_extras x
                    WHERE x.deleted_at IS NULL
                      AND x.shipment_id = i.shipment_id
                      AND x.forwarder_id IS NOT NULL
                      AND TRIM(x.supplier_name) = TRIM(i.supplier_name)),
                  (SELECT MIN(f.id)
                     FROM forwarders f
                    WHERE f.deleted_at IS NULL
                      AND TRIM(f.name) = TRIM(i.supplier_name))) AS forwarder_id
    FROM shipment_payment_documents i
   WHERE i.deleted_at IS NULL
     AND i.doc_kind = 'balance_invoice'
     AND i.shipment_id IS NOT NULL
) v
WHERE v.forwarder_id IS NOT NULL
  AND (v.filed_with_id = 1 OR NOT EXISTS (
        SELECT 1
          FROM orders o
         WHERE o.deleted_at IS NULL
           AND (o.shipment_id = v.shipment_id
                OR o.id IN (SELECT sl.order_id FROM shipment_lines sl WHERE sl.shipment_id = v.shipment_id))
           AND TRIM(o.supplier) = TRIM(v.supplier_name)));
