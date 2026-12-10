# The year-end cut-off

For one year-end date, which consignments were received in the year, which were already on their way on its last day (goods in transit, which the accounts count as ours), and which a person has to decide. With the value of each, in ShipLine, and an Excel file for the accountant.

Built 2026-12-09, after the audit of the year ended 30 June 2026 was done by hand. Two routes, one new table.

- The rule and every query: `src/lib/year-end.js` (pure). Routes: `src/services/year-end-routes.js`.
- Tests: `tools/test-year-end-lib.js` and `tools/test-year-end-routes.js` (both in `npm run test:unit`).
- Migration: `src/db/migrate/2026-12-09_10_year_end_decisions.sql`. The read works without it. Saving a decision does not.
- The page: ShipLine, `src/components/yearEnd/` (`/year-end`, in the menu). The server sorts the consignments. The page prices them from JFPRO and builds the Excel file.

## Who may use it

`admin` and `accountant` users, for both routes. Everyone else gets `403 NOT_ALLOWED`. The check is on the server; ShipLine hides the menu entry from other users only for tidiness.

## The rule

A consignment is the order lines that share our container number and the carrier's number. Each lands on **one** list, or on none:

| List | When |
| --- | --- |
| `received` | The warehouse first booked it in from the first day of the year to the cut-off. |
| `inTransit` | The carrier's own **actual** loading date (departure, for air) is on or before the cut-off, and the first receipt is after it or has not happened. |
| `near` | That date is 1 to 14 days after the cut-off (`NEAR_DAYS`). Not counted; shown so nobody has to ask. Also a typed departure date in that window, said to be unconfirmed. |
| `toCheck` | Shipped, with **no** actual date from the carrier (road, a courier, tracking that never started), and a typed departure, a planned departure or a ready date on or before the cut-off, or no date at all. A person decides. |

Details that matter:

- **Only actual carrier dates count.** Sea: the first `LOAD` milestone with `is_actual`, else the first actual `DEPA`, else `containers.departure_date` when `departure_is_actual`. Air: `air_shipments.departure_date` when `departure_is_actual`. An estimate never puts anything in transit.
- **Received means a receipt of type `received`.** Quarantined units count. Units booked as `not_received` are reported and never counted. A receipt's date is its London calendar date.
- **Typed dates are hints.** `shipments.departed_at` and an order's shipped date can send a consignment to `near` or `toCheck`. They never send it to `inTransit`.
- A consignment first received more than 90 days after the cut-off (`CHECK_DAYS`) with no carrier date is left off `toCheck`: it was not on its way.
- The year starts the day after last year's cut-off. A month-end stays a month-end (a year ending 29 February follows one ending 28 February).

Flags on a consignment: `receivedNearCutOff` (first received in the last 7 days of the year), `receivedAcrossCutOff`, `noBl` (in transit or to check with no bill of lading number, file, archive file or tick), and the line flags `short`, `over`, `notReceived`, `noReceiptRows`, `noSupplier`.

Bill of lading evidence, any one of which is enough: `shipments.bl_number`, files of kind `bill_of_lading` in `shipment_forwarder_documents`, files and the "BOLs Attached" tick in the Notion archive.

## `GET /api/v1/year-end?cutOff=YYYY-MM-DD`

Reads only. The cut-off must be a real date, not in the future.

```json
{
  "generatedAt": "…Z", "cutOff": "2026-06-30", "yearStart": "2025-07-01", "nearDays": 14,
  "counts": { "received": 29, "inTransit": 11, "toCheck": 2, "near": 3 },
  "consignments": [{
    "key": "shipment:41", "ref": "284", "carrierNumber": "MRSU3099070", "mode": "sea", "shipmentId": 41,
    "list": "inTransit", "reason": "Loaded on the vessel 2026-05-26, received 2026-07-09.", "flags": [],
    "carrier": "…", "vessel": "…", "voyage": "…", "pol": "…", "pod": "…",
    "loadedOn": "2026-05-26", "loadedSource": "carrier",
    "departedHint": { "on": "2026-05-26", "source": "shipment" }, "plannedDepartureOn": null, "readyOn": null,
    "arrivedPortOn": "2026-07-02", "gateOutOn": "2026-07-06",
    "firstReceivedOn": "2026-07-09", "lastReceivedOn": "2026-07-09", "notReceivedOn": null,
    "bl": { "number": null, "forwarderFiles": 0, "archiveFiles": 1, "ticked": true },
    "suppliers": ["…"], "units": { "ordered": 57312, "received": 57312, "quarantined": 0, "notReceived": 0 },
    "decision": null,
    "lines": [{ "orderId": 1, "jfCode": "JF0001", "asin": null, "productName": "…", "po": "…", "supplier": "…", "status": "MINTSOFT",
                "ordered": 100, "received": 100, "quarantined": 0, "notReceived": 0, "unitPrice": null, "flags": [] }]
  }],
  "unavailable": [],
  "canDecide": true, "decisionsReady": true
}
```

`key` is `shipment:<shipments.id>` when the lines are on a shipment, else `ref:<our number>|<carrier number>`.

Four sources are optional: air tracking, forwarders' bill of lading files, the Notion archive, and the decisions table. One that cannot be read is named in `unavailable` (`{ source, reason }`, reason `NOT_SET_UP` or `NO_ACCESS`) and read as empty. Before the migration is applied the lists still come, with `decisionsReady: false`.

About 120 KB for the year ended 30 June 2026 (45 consignments).

## `PUT /api/v1/year-end/decision`

Body `{ cutOff, key, decision, note }`. `decision` is `include` or `exclude`, with a note of up to 500 characters saying why; `null` takes the decision back (the row is deleted). Answers `{ key, decision }`.

The lists are rebuilt inside the same transaction, and only a consignment on `toCheck` takes a decision. Every change writes `audit_log` under entity type `year_end_decision`, in the same transaction.

| Status | `code` | When |
| --- | --- | --- |
| 400 | `BAD_CUT_OFF`, `CUT_OFF_IN_FUTURE`, `BAD_KEY`, `BAD_DECISION` | The request is wrong. `BAD_DECISION` also covers a missing or too-long note. |
| 403 | `NOT_ALLOWED` | Not an admin or accountant. |
| 404 | `UNKNOWN_CONSIGNMENT` | The key is not on the lists for this cut-off. |
| 409 | `NOT_TO_CHECK` (+ `list`) | The consignment is sorted by its dates now. The page reloads. |
| 503 | `NOT_SET_UP` | The `year_end_decisions` table has not been created. |

## The value, and the Excel file (ShipLine)

The server sends no money. ShipLine reads JFPRO's landed costs (`GET /api/landed-costs`, the same sign-in) and values each line as

    units the warehouse received  x  JFPRO's landed price per unit, for that product on that container

- Units are ShipLine's. Where nothing is booked yet (still at sea) the ordered quantity is used. Units booked as not received are valued at nothing.
- JFPRO often files a consignment under another number: the airway bill where ShipLine has none, a container number typed short, the sister container. A line not found under the consignment's own number is priced from the JFPRO line with the same product, PO and quantity (ordered or received; two order lines of one product and PO may share the line holding their total), if that container arrived within 120 days of the goods. A JFPRO line is used once, by the nearest date. The line says which number it was found under, and the consignment's notes (the Exceptions sheet) list it so that the number can be put right.
- A line JFPRO has nowhere is valued at the product's latest sea or road landed cost and marked `ESTIMATE`.
- A line with no price anywhere is left out of the totals and counted as unpriced. It is never valued at zero.
- If JFPRO cannot be read, the lists still show and the file is written with no values, saying so on its Method sheet.

The file (`Year-end cut-off 30 Jun 2026.xlsx`) has ten sheets: In transit (what is counted: the carrier-proved ones and the ones a person included), To check (with each decision, who, when and why), Received in year, Near cut-off, In transit by supplier, In transit lines, Received by supplier, Received lines, Exceptions, Method. The "by supplier" sheets have one row for each supplier on each consignment; the "lines" sheets have every line behind them. Each pair adds up to its list's total.

## Known limits

- **"Received in year" is only as old as the receipts.** `order_receipts` starts in May 2026, so for the year ended 30 June 2026 that list is incomplete. From the year ending 30 June 2027 it is whole.
- **Tracking stops refreshing once every order on a container is settled**, and rows are never deleted, so an old cut-off can be asked again and gives the same carrier dates.
- **The landed price includes UK freight and duty**, some of it not yet incurred on the cut-off date. The file shows the supplier cost in USD and the value before duty beside it, for lines priced from their own container.
- A container that is in ShipLine and not in JFPRO under any number is valued by estimate throughout, and says so. For an air consignment that understates the air freight.
- The match under another number is exact: a PO typed differently in JFPRO (`TAM-223` for `TAM-123`) or a quantity that differs (1,700 for 1,718) stays an estimate.
- The mode comes from the shipment. A road consignment opened as SEA shows as sea unless its name says "road".

## Checked against production (read-only, 2026-12-09)

Run with the library's own queries under the RDS Proxy's collation (`SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci`): 29 received, 11 in transit, 2 to check, 3 near. The 11 in transit are the 11 containers of the hand-made audit. Priced by ShipLine's rule against JFPRO's 3,400 landed-cost lines they come to £422,923.55; the audit workbook says £422,872.33. The £51.22 between them is containers 290 and 291, whose contents were paired by hand in the audit; the page prices each line from its own container and lists the mismatch under Exceptions.
