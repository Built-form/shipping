# The Files page

Every document ShipLine and the two portals (suppliers, forwarders) hold, in one searchable list, by container, PO, payment, supplier, forwarder or type. It can be searched by the MRN of a customs entry.

Built 2026-11-30. Two read-only routes. No migration, no new permission and no new environment variable.

- Rules and every query: `src/lib/files.js`. Routes: `src/services/file-routes.js`.
- Tests: `tools/test-files-lib.js` and `tools/test-files-routes.js` (both in `npm run test:unit`).
- Check against the TEST database: `node tools/check-files.js` (below).
- The page itself: ShipLine, `src/components/files/`. The server says what a file is and where it directly belongs. The page adds the rest (a PO's containers, a container's POs), joins supplier spellings, searches and groups.

## Who sees what

Any signed-in user, as with every other read of these documents. The user decided (2026-11-30) that portal uploads we have **not** accepted are listed too, labelled, for **everyone** who can open the page. That includes accountants, who do not have the Supplier Portal tab, and files a **forwarder took back**, which no other screen shows.

Two things are older than this page, and it changes neither:

- **The documents bucket is readable by anyone who has a file's address**, except under `qc-visits/`. The list never sends an address, and a link to open a file lasts five minutes. That does **not** make the file private: the link shows the file's path, and the path works without the rest of the link, for as long as the file exists.
- **No route here checks a role.** Hiding a screen in ShipLine does not stop its data being read.

## `GET /api/v1/files`

```json
{
  "generatedAt": "…Z",
  "files": [{
    "source": "payment-doc", "id": 12, "type": "supplier_invoice", "name": "INV-1.pdf",
    "contentType": "application/pdf", "size": 1234, "csv": null,
    "at": "…Z", "by": "…", "from": "staff", "version": null, "current": true,
    "state": "filed", "mayHaveExpired": false,
    "refs": [{ "kind": "invoice", "value": "INV-1", "read": true }],
    "caption": null, "widen": true,
    "links": { "containers": [[61, null]], "pos": [], "payments": [], "suppliers": [["Acme", null]], "forwarders": [] }
  }],
  "containers": [{ "id": 61, "reference": "333", "name": "…", "mode": "SEA", "stage": "BOOKED", "tracking": ["…"], "bl": [], "booking": [], "vessel": null, "cancelled": false }],
  "purchaseOrders": [{ "id": 1, "number": "PO_1", "supplier": "Acme", "kind": "stock" }],
  "payments": [{ "id": 5, "supplier": "Acme", "amount": 100, "currency": "USD", "paidOn": "2026-11-02", "bankRef": null,
                 "containers": [61], "pos": [], "forwarders": [], "paidFiles": [["payment-doc:12", "matched"]] }],
  "forwarders": [{ "id": 7, "name": "…" }],
  "onBoard": [[61, 1]],
  "unavailable": []
}
```

`source` and `id` together name a file (`payment-doc:12`) and never change. An older version keeps its own.

| Field | |
|---|---|
| `state` | `filed`; for a portal upload `waiting`, `rejected` (sent back) or `withdrawn` (taken back); for a clearance sheet `unconfirmed` (the mail service never answered, so it may or may not have gone) |
| `current` | `false` for an older version. The **newest row** of its family is current, not the highest version number: when two containers are merged, each brings versions of its own |
| `csv` | `{ size }` when the file also has a CSV. It is one file, with two parts |
| `mayHaveExpired` | an unaccepted PI, packing list or invoice over 180 days old. The portal deletes those files at 180 days, and some at 30, but age alone proves nothing. Only a `410` from the link route does |
| `caption` | a photo's preset and description. **No other note is sent** |
| `widen` | `false`: the links come from order lines and are exact, so the page must not add to them. A QC report on one line of a split PO is not a report on the PO's other containers |
| `refs[].read` | `true`: read off the document by AI. `false`: typed or recorded |

**Links** are `[id, how]` (a supplier's is its name as written). `how` is `null` when the link is recorded. Otherwise it is a **guess**, and always shown as one:

- `read`: the document says so, and nothing recorded does: a PO number read off an invoice that has no container or PO, or the supplier read off a QC report that has no order line. The PO number must match a live PO exactly.
- `suggested`: the portal's guess at an upload's container, only while the upload waits and nothing is confirmed.
- `matched` (in `paidFiles` only): see Payments.

A guess never leads to another link. The page shows it and stops there.

**Records.** Every live container, PO, payment and forwarder is sent, even with no files, so a search can say there are none. A cancelled, removed or merged container is sent only when something is on it, with `cancelled: true`. A link to a merged container leads to the one that replaced it. A container's `tracking` holds every ECN and AWB on its orders, and its own. The same physical box can make more than one voyage, so one number can find several containers.

`onBoard` pairs each container with the POs on it. It uses booked lines by `orders.shipment_id`, and the planned lines of draft and planned containers. It leaves out `DESTROYED` lines.

### The sources

| `source` | Table | Left out |
|---|---|---|
| `po-pdf`, `pi`, `signed-pi`, `po-payment` | `purchase_order_documents`, `_invoices`, `_signed_pis`, `_payments` | those of a removed PO: removing a PO does not remove its PIs, signed PIs and payment files |
| `draft-doc` | `draft_container_documents` | |
| `qa-doc` | `quality_assurance_documents` | |
| `packing-list` | `packing_lists` | |
| `photo` | `container_photos` | |
| `payment-doc` | `shipment_payment_documents`: supplier and forwarder invoices, proofs of payment, other paper | |
| `telex` | `shipment_telex_releases` | |
| `forwarder-doc` | `shipment_forwarder_documents`: bills of lading, customs drafts and entries, other papers. Accepted from the portal, or added by our team (`forwarder_upload_id` NULL, so `from` is `staff`) | |
| `clearance` | `shipment_clearance_instructions`, kept as text in the table | one whose email was refused (`failed`) |
| `customs-file` | `customs_entry_checks`: a customs file our team added has no other row | every reading of it after the first, which all share its `s3_key` |
| `qc-report` | `qc_reports` | `awaiting_upload` |
| `visit-file` | `qc_visit_attachments` | |
| `pi-sub`, `pl-sub`, `ci-sub` | `jportal.*_submissions` | accepted (our copy is listed), drafts, discarded |
| `fwd-upload` | `jportal.forwarder_uploads` | accepted, never sent |
| `telex-sub` | `jportal.telex_submissions` with its file | accepted, voided |
| `transfer` | `jportal.file_transfers` | drafts and discarded ones; one listed as `telex-sub`; one whose release is filed |

Removed rows (`deleted_at`) are left out wherever the table has that column.

**An accepted upload is listed once, as the copy we filed.** If that copy is later removed, the upload does not come back, unless its own status changes. Undoing a packing list does change it: the portal's row goes back to `submitted`, so it is listed as waiting. Removing a telex release voids the portal's row, so the supplier's file is listed as a plain supplier file again.

**The Notion archive is not a source of this list.** The old containers' papers copied from Notion have their own tables, their own request (`GET /api/v1/files/archive`) and their own link route, and the page puts the two together (`docs/notion-archive.md`). This list is built and weighed without them.

Not here: JFPRO and Workflows documents, and three kinds of portal file this server may not read: help attachments, quote-request uploads and QC notice PDFs. TEST also has two tables that no code has ever used (`qc_product_kit_files`, `qc_visit_briefs`).

### The MRN, and what else a file can be found by

- **Typed** (confirmed by a person): `shipment_forwarder_documents.reference`, the MRN confirmed when a customs draft or entry was approved (2026-12-02: nobody types it with the file; the approval confirms what the check read), or the note of a waiting, sent-back or taken-back customs entry when that note is an MRN (one sent while the portal still asked for it).
- **Read by AI:** `customs_entry_checks.mrn`, matched to the file by its upload, its filed document, or, for a staff file, its `s3_key`. The newest successful reading **that has an MRN** gives it, so a later reading that failed or found none hides nothing. An MRN of an unusual shape is kept.
- If the typed and read MRNs **differ, both are sent**. The difference is worth seeing, and the file must be found by either.

The same readings give a customs entry's LRN, container numbers and invoice numbers. Other references: the invoice, B/L, container and PO numbers read off invoices; packing lists' invoice and container numbers; QC sheet numbers; QC visits' refs and names; and QC reports' JF codes and lots.

`customs_entry_checks` is therefore read **twice**: as the `customs-file` source (staff files only), and by `CHECKS_SQL` (readings of every customs document, whoever sent it).

### Payments

A payment here is a **recorded transfer** (`supplier_payments`), not an amount still due.

> **Two columns look alike and are not.** `shipment_payment_documents.supplier_payment_id` is the transfer. `shipment_payment_documents.payment_id` is a **balance record** (`shipment_payments.id`). The two tables' numbers overlap, so reading one as the other puts an invoice under somebody else's payment. `payment_id` reaches a transfer only when one of that transfer's `balance` lines pays that balance record. A telex upload's `supplier_payment_id` is the transfer.

`paidFiles` lists the files a transfer paid, worked out line by line:

| Line | Files |
|---|---|
| `balance` | Those whose `payment_id` is the line's balance record. If no supplier or forwarder invoice is among them, every such invoice with no `payment_id`, the same container and the same `supplier_key`, as `matched`: likely, not recorded. Where several fit, all are shown. Most invoices on TEST have no `payment_id` |
| `pi` | its PI. The containers named in `paid_with_json` are linked to the payment |
| `extra` | the invoice the charge was taken from (`source_kind = 'shipment_document'`) |
| `po_deposit`, `qc`, `repackaged` | none: nothing links them to a file |

### One snapshot, one connection

Everything is read in `START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY`, ended by `ROLLBACK`. An upload accepted while the list is read is therefore seen before or after, never both or neither. That statement gives a snapshot only at `REPEATABLE-READ`. The level is **checked, not set** (`SET TRANSACTION` would pin the RDS Proxy session), and any other level is refused (`500 NO_SNAPSHOT`).

Nothing in the loader may ask the pool for a second connection. The pool has one, so the request would wait for itself. A connection that cannot be rolled back is destroyed, not reused.

**Each source is its own query, joined in JavaScript.** Never compare text between these tables, or text out of stored JSON, in SQL. A trial join of JSON text to a PO number failed on TEST with `Illegal mix of collations`, and production's sessions have another collation again (README, "Views and the proxy's collation").

### When something cannot be read

| Error | What happens |
|---|---|
| 1049, 1146 (no such database or table) | that source is in `unavailable` as `NOT_SET_UP` |
| 1142, 1143 (no permission) | `NO_ACCESS`, and logged |
| any other SQL error in one source | `FAILED`, and logged |
| a lost connection; an error that may have ended the snapshot (1053, 1205, 1213, 1317, 1412, 2006, 2013, 3024, 4031); anything that is not an SQL error | `500 INTERNAL` |
| any error reading the records or payments | `500 INTERNAL`: without them links would be wrong and look right |

`unavailable` can also name `customs-checks` (what was read off customs documents; the files are still listed) and `photo-forwarders` (who sent the photos we accepted). A source that needs two queries is left out whole if either fails. Logs of an unavailable source give its name, the reason and the error code, never the message, which can quote data.

### Size

Lambda sends at most 6,291,456 bytes. `serverless-http` sends JSON as base64, **gzipped or not**, which adds a third. The list is refused above 4,300,000 bytes (`503 INDEX_TOO_LARGE`), which is 5,733,336 once encoded. The route sets `Content-Type: application/json` itself: plain text would otherwise be sent as HTML, which is not base64 unless gzipped.

Each request logs `[GET /files] { bytes, ms, files, sources, unavailable }` **before** it answers, because a response over the limit fails after our code and leaves nothing to look at. **Watch `bytes`.** On TEST on 2026-11-30 it was 833,790 bytes (62,838 gzipped) for 1,534 files, about 540 bytes each, so the limit is near 8,000 files. TEST gains 150 to 350 files in most months. Past 3 MB, plan another design, such as one request per view.

## `GET /api/v1/files/:source/:id/link[?part=csv][&disposition=inline|attachment][&purpose=bundle]`

`{ "url", "filename", "contentType", "expiresAt", "changed" }`, a link for five minutes. A clearance sheet answers `{ "text", "filename", "contentType" }` instead, because it is kept as text.

**Not for `qc-report`, `packing-list` or `transfer`** (`400 BAD_SOURCE`): opening those is recorded, and their own routes do it. A QC report view is audited, and the QC sign-off looks for it. A packing list download is audited. Opening a supplier's file tells the supplier that our team opened it (`POST /file-transfers/:id/open`, admin and standard only; read-only users use `GET /file-transfers/:id`, which records nothing).

`purpose=bundle` is for a ZIP of a record's files ("Download all", below). It is always a download, whatever `disposition` says, and it also gives a **QC report**. That is recorded in the audit log as `qc_report_bulk_downloaded`, with the person's email. It is **not** `qc_report_downloaded`, the row the QC sign-off looks for (an exact match): a report among fifty files in a ZIP has not been looked at, and one press must not unlock every sign-off. The row is written after the file is found and before the link is made. If it cannot be written, there is no link: the route uses `recordAuditStrict`, because `recordAudit` only logs its errors and the link would go out with nothing recorded. Packing lists keep their own route in a ZIP too, because nothing goes by that audit row. Suppliers' files are never given.

The route reads the row through the **same** query as the list plus the id, so a file the list hides is `404 NOT_FOUND`. A portal file's key must also match the pattern of its kind.

| Answer | When |
|---|---|
| `400` `BAD_SOURCE`, `BAD_ID`, `BAD_PART`, `BAD_DISPOSITION`, `BAD_PURPOSE` | a malformed request, or `part=csv` for a file with no CSV |
| `404 NOT_FOUND` | no such file, or one the list does not show |
| `409` `SCAN_PENDING`, `SCAN_BLOCKED`, `SCAN_REFUSED` | a portal file its virus scan has not cleared (`src/lib/portal-scan.js`) |
| `410 GONE` | the file is no longer stored |
| `502 STORAGE_ERROR` | the store could not say. No link is given to a file that was not just found |
| `503 SOURCE_UNAVAILABLE` | the table is not there, or may not be read |
| `500 NOT_CONFIGURED` | a bucket is not configured on this server |

Every refusal has `error` and `code`. ShipLine takes a 404 without `error` for a route that is not deployed.

`changed: true` means a portal file is not the one that was submitted, and the page says so. It is never set for a forwarder's upload, whose stored ETag is its **staging** copy's.

**What opens in the browser is decided here, never by the uploader.** PDF, JPEG, PNG, GIF, WebP and MP4 are shown, and the link **replaces** the stored type with that type, so a web page uploaded as a PNG is served as a PNG. Anything else, or no type, is downloaded as `application/octet-stream`, whatever its name ends in (`src/lib/qc-file-types.js`). The QC report and packing list routes do send the stored type, so the page asks them to show a file only if its type is one of these.

## Download all (a ZIP of one record's files)

On the Files page, a container, PO, payment, supplier or forwarder has a button that saves what is listed for it, as filtered, in one ZIP (2026-11-30). ShipLine's `fileBundle.ts` decides the layout and `downloadBundle.ts` builds it **in the browser**. A ZIP made on the server would have to be kept somewhere, and the documents bucket is readable by anyone with an address. Our bucket allows browsers to read it (CORS `GET` from any origin).

- **Layout** (the user, 2026-11-30): category, then type. A category with only one type has no type folder. PO papers go by PO number. Outside ShipLine a file has lost its labels, so a guess (`_Unconfirmed match`), an older version (`_Older versions`) and anything not `filed`, such as a clearance sheet that may not have been sent (`_Not confirmed`), each have their own folder.
- **`Contents.csv`** lists every file, where it is and why, and **everything left out, with the reason**. It has no email addresses, because a ZIP gets passed on.
- **Left out** (the user, 2026-11-30): files that are only in a portal, meaning uploads we have not accepted and files to or from suppliers. The portal's bucket lets browsers upload but not read. Reading them would need its CORS rule changed (`jportal/serverless.yml`) and a decision about what suppliers are told. Both the page and `Contents.csv` say what was left out.
- A file that cannot be fetched does not stop the rest. It is named on the page and in `Contents.csv`. One from which nothing arrives for 60 seconds counts as not fetched (`readBytes.ts`).
- **Sizes:** the page asks first from 500 MB and refuses above 2 GB. Bytes are also counted as they arrive, and too many end the download, because a recorded size can be missing or wrong. Staff customs files have no size (4 MB at most each), nor do clearance sheets.
- **Lengths:** Windows cannot unpack a path of 260 characters or more, and "Extract All" adds a folder named after the ZIP. So a path in the ZIP has at most 120 characters (`PATH_MAX`) and the ZIP's name at most 50 (`NAME_MAX`), which leaves about 85 for the folder it is unpacked in. A longer name is cut before its extension. `Contents.csv` has the whole name. Windows' own extractor was checked on 2026-11-30: a longest path of 259 unpacks, and 260 fails.

## Checking it

`node tools/check-files.js` runs the route's own loader on TEST in a read-only session, and writes nothing. It runs under both collations: a direct connection's (TEST) and the one production has behind the proxy. For each source it compares the **ids** listed with those from a second, separately written query, and fails on any that is missing, extra or listed twice. Matching totals are not enough. It also fails if a source is unavailable, or if the two collations give different lists. It prints counts only.

When you add a source, add it to `SOURCES` in `src/lib/files.js`, give it a sample row in `tools/test-files-lib.js` and, unless it keeps its own route, in `tools/test-files-routes.js`, and add its second query to this tool. All three fail until it is there. Also add its label, and how it opens, on the page.

## Going live

The API goes first, then ShipLine. With no API, the page says "Not available yet". The routes change no data, so they can stay if ShipLine is rolled back. TEST has no RDS Proxy, so these need checking **on production**, after the API is live and before ShipLine:

- every table the page reads is InnoDB;
- whether the two unused QC tables hold real files;
- the logged `bytes` and `ms` of one request: no more than 3 MB and 3 seconds;
- five requests at once: their times, and the proxy's connection borrow latency and connections in use.
