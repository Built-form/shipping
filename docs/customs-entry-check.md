# Customs-entry check

An AI report on a customs document of a container (a forwarder's draft entry, the entry as customs accepted it, or a file our team add): does it match what we have on file for that container, or at least come to the same end result? Built 2026-11-27. The broker groups and orders the goods its own way, so nothing is compared by position.

## How a report is made

| Step | Who | What |
|---|---|---|
| 1. Read | Gemini, shown nothing of ours | the document into JSON: the header, every goods item, the taxes (`readEntry`) |
| 2. Sums | code (`src/lib/customs-entry-compare.js`) | their items against our rows: per commodity code (the end result), and in groups tied by the product codes an item's description prints |
| 3. Judge | Gemini, shown the reading, our rows and the sums | which item is which of our rows, the likely reason for each difference, a verdict and a summary in plain words (`judgeEntry`) |

The report's verdict is the **more serious** of the model's and the sums'. The model can raise what the sums cannot see (a wrong importer, a typo it recognises); it cannot pass figures that do not agree. Every figure in the report, the pound effect of a difference included, is computed in code.

| Verdict | Meaning |
|---|---|
| `match` | every item is one of our rows and every figure agrees |
| `same_result` | grouped, ordered or described differently, same commodity codes, cartons, weights, value and duty |
| `records_differ` | the entry agrees with the documents; only our own container record differs |
| `incomplete` | nothing disagrees, but a commodity code, duty rate, carton count, gross weight or value could not be compared |
| `differences` | a code, duty rate, origin or figure that is not ours; goods of ours not declared; declared goods that are not ours; the wrong container |
| `no_basis` | nothing on file for the container |
| `unreadable` | no goods items could be read |

Tolerances: cartons and duty rates exact; weights 0.5 kg or 0.5%; value $1 or 0.1%.

**Goods under another code** (2026-11-30, after the first live reports): goods the product codes pair, declared under a different commodity code than ours, or with no code on one side, are ONE finding (`byCodeLeftOut`, `why: 'code_differs' | 'no_code'`) and are left out of the by-code sums. Left in, their cartons showed as missing under our code and extra under the entry's, though every carton was accounted for. A code we do not hold makes the verdict `incomplete`, not `differences`. The invoice check passes when every invoice we hold is cited: the entry citing more is not a difference.

## The other papers (2026-11-30; `src/lib/customs-entry-evidence.js`, `loadEvidence`)

The entry is also held against the container's documents, each the authority for one thing. They are the report's `documentChecks`, in this order:

| Check | Authority for | From |
|---|---|---|
| `codes` | commodity codes and duty | JFPRO, or the clearance instructions sent |
| `bol` | cartons and gross weight | the suppliers' telex releases (`shipment_telex_releases`) and any bill of lading a forwarder sent, read by Gemini once and kept in `customs_document_reads` (migration `2026-11-30_10`; without the table they are read every time). Per supplier; a whole-container line when every supplier has one. **Each bill of lading counts once, by its number**: the same one is often on file as both the supplier's telex release and the forwarder's copy. The copy used prints a gross weight, else is the telex release, else is the newest; copies that disagree are said on the line, which is then never ticked |
| `invoices` | value of the goods | the commercial invoices as the INVOICES tab read them (`shipment_payment_documents.extract_json`): goods + other charges, less factory QC sample lines (`_FQC`), against the entry's items that cite the invoice's number (else that supplier's items) |
| `freight` | shipping cost | the freight invoice (a read invoice with a `freight` charge and no lines), else the freight on the Payments page: the entry's addition in that currency must be the ocean freight or the whole invoice |

Each has a `status` (`ok`, `differs`, `partial`: only part could be checked, `none`: nothing on file) and `lines` of `figures` (`entry` beside `theirs`).

**Who is right.** Our own rows price goods at units × our order price and count cartons from our records. Where the entry agrees with the invoice (or the difference is exactly a charge on it) or with the bill of lading, the difference is listed in `ourRecords`, not `reasons`: it is our record that wants correcting. With nothing in `reasons` the verdict is then `records_differ`.

## What "on file" is (`loadBasis`)

1. **`sheet`**: the newest clearance instructions sent from ShipLine for the container (`shipment_clearance_instructions`, `docs/clearance-instructions.md`), with its freight cost.
2. **`live`**, when no sheet was sent: the same rows built now, by ShipLine's own rules (`clearanceInstructions.ts`): the container's lines (not `_FQC`, not `SCHEDULED` / `PO_SENT` / `DESTROYED` / `REPACKAGED`), JFPRO's commodity code, category and net carton weight, the supplier's country, JFPRO's Import (UK) duty for that code and country, and the supplier's packing list for cartons and weights where one was read. Values are units × our order price. Freight is not compared.
3. **`none`**: the container has no lines.

## When a report starts (2026-11-30; `src/services/customs-entry-runs.js`)

| Started by | When |
|---|---|
| **The upload itself** | a forwarder's `customs_draft` or `customs_entry` passes the portal's virus scan: the Lambda `jportal-customs-check-<env>` (below). Nobody has to open anything |
| The FORWARDER tab | it opens, or a customs paper comes, is decided or is kept (`{ missing: true }`): what the first missed, and our team's own papers |
| An accept | the accepted upload still wants a report |
| A person | "Check", "Check again" or "Check a PDF" |

**A document wants a report** when it never had one, or its newest failed `FILE_REFUSED` (the virus scan had not cleared the file). No other failure is tried again by itself.

**Never two.** Every start is one transaction: the shipment's row is locked first, the documents and reports are read again, then the `processing` row and its audit row are inserted. A second start waits, then finds the first's row. It is a row lock, not `GET_LOCK`, which would pin the RDS Proxy's connection. The bucket is never asked, and the AI never runs, under the lock.

**The virus scan** (`src/lib/portal-scan.js`):

- A start nobody clicked waits until the portal's file can be read: its tag is not a refusal **and** the bucket allows the read. Until then no row is made, and `missing` counts the file in `waitingForScan`. Where the portal's gate is off, a file with no result yet is given 10 minutes; an older one was never scanned, and is read.
- **A file the scan blocked is never read**, whoever asks and whether or not the gate is on. Its report is `failed`, `FILE_SCAN_FAILED`, with why. A later clean result starts a new one.
- With the gate **off**, a person's click can still read a file before its scan has a result, as View can.

**The Lambda** (`src/handlers/customs-upload-check.js`, `src/services/customs-entry-upload.js`; `customsUploadCheck` in `serverless.yml`) runs on GuardDuty's result for anything under `files/fwd/` in the portal's bucket. It reads the upload the key names and leaves it alone unless it is a customs draft or entry, not withdrawn, and that key is its file. The result can come just before the portal marks the row sent, so a row not sent yet is read 8 times, 3 seconds apart; one still not sent is left to the tab. A database fault is thrown and Lambda runs the event once more. 840 s (under the 15 minutes after which a run is shown as cut short), concurrency 2, alarm `jportal-customs-check-<env>-errors`. It never loads `orders.js`. It needs no portal change, migration or new permission.

**A report is a picture of its moment.** One made at upload can be older than a bill of lading or invoice that came since. ShipLine shows when it was made, with "Check again".

## In ShipLine

- **FORWARDER tab**: beside View, Send back and Approve / Accept on each customs upload, the verdict (or CHECKING…, CHECK FAILED, NOT CHECKED), when it was made, Report and Check again. The Customs check block below shows the same reading for every customs document (`CustomsChecks.tsx` `useCustomsChecks`; rules in `customsCheckRules.ts`). While a report is being made it is read every 5 s; while one has yet to start, every 15 s, asking again each minute, 10 times at most.
- **Freight > FROM FORWARDERS**: the verdict on each customs draft or entry.
- **A report never stops a decision**: Approve and Send back work whatever it says, while it runs and when it fails. Its findings are never put in the send-back note (they can hold our prices and our own record's faults). Forwarders see none of it.

## Routes (staff sign-in; `src/services/customs-entry-routes.js`)

| Route | Answer |
|---|---|
| `GET /api/v1/shipments/:id/customs-checks` | `{ shipmentId, documents: [{ key, source: 'upload' \| 'document' \| 'staff', uploadId, documentId, kind, filename, reference, forwarderName, state: 'waiting' \| 'filed' \| 'sent_back' \| 'ours', at, runs, check }], unchecked }`. `check` is the document's newest report in short, or null; `unchecked` is how many documents want a report (above) |
| `POST /api/v1/shipments/:id/customs-checks` | body `{ uploadId }`, `{ documentId }`, `{ checkId }` (run again), `{ missing: true }` (every document that wants a report and can be read, at most 4 a call) or `{ filename, dataBase64, kind? }` (a file of our own, 4 MB). `202 { started: [check], alreadyRunning: [check], waitingForScan }` |
| `GET /api/v1/customs-checks/:id` | `{ check }` with `report` |
| `GET /api/v1/forwarder-submissions` | a `customs_draft` or `customs_entry` row has `check`, its newest report in short, or null (`docs/forwarder-containers.md`) |

A check in short: `{ id, shipmentId, source, uploadId, documentId, kind, filename, status: 'processing' | 'succeeded' | 'failed', verdict, headline, summary, mrn, basisKind, findingCount, error: { code, message } | null, requestedByEmail, createdAt, analyzedAt }`. A run left `processing` for 15 minutes is shown `failed` with `INTERRUPTED` and may be run again.

The report: `{ verdict, verdicts: { numbers, ai }, headline, summary, findings: [{ severity: 'critical' | 'warning' | 'info', field, itemNo, entry, ours, explanation, effect }], reasons, notCompared, checks, byCode, groups, selfCheck, basis, container, document, items, rows, models }`.

Refusals: `404 NO_SUCH_SHIPMENT` · `404 NO_SUCH_DOCUMENT` · `400 BAD_FIELD` · `400 FILE_NOT_ITS_TYPE` · `413 FILE_TOO_LARGE` · `503 NOT_MIGRATED`.

## What is kept

`customs_entry_checks` (migration `2026-11-27_40`): one row per run on one file, with what the model read (`extract_json`) and the report as shown (`report_json`). Running again makes a new row.

## From the command line

```
node tools/check-customs-entry.js <entry.pdf> [--container 313 | --shipment 68] [--json] [--out report.json]
```

Finds the container from the number the entry prints, reads the database `.env` names and writes nothing.

## Not done

- The start at upload (2026-11-30) has not been run on AWS: its rules are tested against a database and a bucket in memory (`tools/test-customs-entry-runs.js`). To check on TEST: the scan's result for a `files/fwd/` file reaches the Lambda, the locks hold on a real database, and one report is made.
- A draft in a broker's own layout has not been tried: only a CDS print.
- JFPRO's duty rates are what our team typed. Nothing here looks a code up in the UK tariff.
- Freight is compared only when a clearance sheet holds the container's cost, and only against an addition of the same amount in dollars.
