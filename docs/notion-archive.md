# The Notion archive

Before ShipLine held them, our team kept each import container's papers in a Notion database, "Import (Container)": one page per container, the files under headings. This is a **one-off copy** of that database, shown on ShipLine's Files page under **List by → Notion archive**, so the old papers can be found and opened without Notion.

Built 2026-12-02. One migration, two read-only routes, one import tool. No new permission and no new environment variable.

- Rules: `src/lib/notion-archive.js`. Routes: `src/services/notion-archive-routes.js`.
- Tests: `tools/test-notion-archive-lib.js` and `tools/test-notion-archive-routes.js` (both in `npm run test:unit`).
- The import: `tools/import-notion-archive.js`.
- The page: ShipLine, `src/components/files/fileArchive.ts` and the `archive` kind in `fileLinks.ts`.

## It is apart from everything else, on purpose

The user asked (2026-12-02) that this change nothing about how ShipLine works now or later. So:

- **Its own two tables**, `notion_archive_containers` and `notion_archive_files`. The import is the only thing that writes them. The two routes below are the only thing that reads them. No order, container, payment, portal or JFlow query touches them.
- **No row goes into a live document table.** That was the other way to do it, and it was turned down: a bill of lading in `shipment_forwarder_documents` is on the forwarder portal at once and needs a forwarder; a proof of payment in `shipment_payment_documents` counts as an unused proof; and 117 of the 167 containers were never in ShipLine (TEST, 2026-12-02).
- **An archive container is not a shipment**, even when ShipLine has a container of the same number. `internal_number` is our container number as Notion has it and links to nothing. The Files page lists archive containers in their own list, and an archive file is never under a live container, PO, payment, supplier or forwarder, nor under "Not linked".
- **Its own request.** `GET /api/v1/files` is built and weighed without the archive, so the archive cannot push the live list over Lambda's limit (`MAX_INDEX_BYTES`), slow it or fail it. If the archive cannot be loaded the page says so and shows everything else.

Two things are **not** apart, and are as they were for every other file (docs/files.md, "Who sees what"): the files are in the documents bucket, which is readable by anyone who has a file's address, and no route here checks a role.

## What was in Notion (read 2026-12-02)

184 rows; 167 have a number of ours (136 to 329) and are imported. The other 17 are left out: 15 are empty placeholder rows called "CONTAINER". Pages were made from July 2025 on; port dates go back to September 2024.

Files are blocks in the page's body, under headings. People spelled the headings several ways; `sectionType` knows them all:

| Notion heading | `type` | Files (dry run, 2026-12-02) |
|---|---|---|
| Commercial Invoice & Packing List | `invoice_packing` | 842 |
| a line "QC Carton Invoice", "QC Invoice", "QC Cartons", "QC Units" typed under it | `qc_invoice` | 71 |
| Proof of Payment(s) | `payment_proof` | 536 |
| BOL(s) | `bill_of_lading` | 469 |
| Clearance Instructions, and the file in its "Template" sub-page | `clearance_sheet` | 262 |
| CDS Documents | `customs_entry` with an MRN, else `customs_file` | 173 |
| Forwarder Invoice (three spellings) | `forwarder_invoice` | 46 |
| any other heading, or none | `archive_paper` | 0 |

2,399 files, about 0.4 GB, mostly PDF with some Excel and Word.

- A **line of text that names a kind of paper** is a heading for the files under it, until the next real heading. Any other text is a note, kept on the container (`notes`) and shown under its name. There were three.
- **Not copied:** two blocks that hold no file (an empty embed), and the "Commodity Codes" databases inside 20 pages.
- The page's other columns (ticks, check dates, who checked) are kept in `properties_json` and are not shown.
- **Five carrier numbers differ from ShipLine's** (TEST, 2026-12-02): 282, 283 and 288 lack their last digit in Notion; 303 and 304 carry each other's number. They are copied as Notion has them.

### The MRN

A CDS report's MRN is read off the report's **own text** with `pdftotext`, by the import. No AI. An MRN is 18 characters: the year, `GB`, 13 letters or digits and a check digit. Reports print it run together or in groups of four (`MRN:26GB CHOL 0Q3N 3QZA R0`), and the text of some loses a space between two groups, so a space is allowed between groups of four and nowhere else.

On the 173 real files: 169 gave exactly one MRN, none gave two. The four without: one scan, two Turkish declarations and one forwarder's letter. Those stay `customs_file` with no MRN. A report with two different MRNs would too: nobody is there to say which is right.

The page sends it as a reference with `read: true`, so it is searched as any MRN is, and shown as read, not typed.

## Routes

Both are for any signed-in user, as every read of these documents is.

### `GET /api/v1/files/archive`

```json
{
  "generatedAt": "…Z",
  "archive": [{ "id": 1, "number": 312, "container": "CSGU2205870", "entity": "JFA", "portDate": "2026-11-01", "notes": null }],
  "files": [{
    "source": "notion", "id": 5, "type": "bill_of_lading", "name": "BL.pdf", "contentType": "application/pdf", "size": 1005,
    "csv": null, "at": "…Z", "by": null, "from": "archive", "version": null, "current": true, "state": "filed",
    "mayHaveExpired": false, "refs": [], "caption": null, "widen": false,
    "links": { "containers": [], "pos": [], "payments": [], "suppliers": [], "forwarders": [], "archive": [[1, null]] }
  }],
  "unavailable": []
}
```

A file has the shape of a file of `GET /api/v1/files`, so the page lists both the same way. `links.archive` is its one link. `at` is when the file was added in Notion. `caption` is the Notion heading where it says more than the type (`qc_invoice`, `archive_paper`). Where a file is kept is never sent.

Before the migration has run, the answer is `200` and empty, with `unavailable: [{ "source": "notion", "reason": "NOT_SET_UP" }]`, and the page shows no archive. A table the server may not read gives `NO_ACCESS`, and is logged. Over `MAX_INDEX_BYTES` it is `503 INDEX_TOO_LARGE`.

### `GET /api/v1/files/notion/:id/link[?disposition=inline|attachment][&purpose=bundle]`

A five-minute link, with the same address and answer as the Files routes' link, so the page opens, previews and zips an archive file as any other. Only a key under `notion-archive/` is ever opened.

> **This route must be registered before `registerFileRoutes`** (`orders.js`). The Files routes' `/api/v1/files/:source/:id/link` would otherwise take `notion` for a source it does not know and answer `400 BAD_SOURCE`. A test reads `orders.js` for the order.

## The import

```
NOTION_TOKEN=… node tools/import-notion-archive.js --stage test                         # dry run: counts only
NOTION_TOKEN=… node tools/import-notion-archive.js --stage test --only 312,304 --apply  # two containers
NOTION_TOKEN=… node tools/import-notion-archive.js --stage dev --apply                  # everything, PRODUCTION
```

- `--stage` picks the database and the bucket as `tools/migrate.js` does: `dev` is **production**. It needs the AWS CLI's credentials (the secret, and `s3:PutObject` on the PO bucket).
- The token is a Notion integration token that the database is shared with. It is read from `NOTION_TOKEN` only, and never printed or stored. It only needs to read.
- Run the migration first: `--apply` refuses when the tables are not there.
- `pdftotext` must be on the PATH (Git for Windows has it), or `--apply` refuses unless `--no-mrn` is given.
- **Safe to run again.** A container is known by its Notion page and a file by its Notion block (both unique in the tables), each file has one fixed key (`notion-archive/<number>/<block>/<name>`), and a row that exists is never changed. A run that stopped half way is finished by running it again. It never reads or writes any other table.
- A Notion file link lasts an hour, so each is asked for just before it is used.
- It ends with what could not be copied, and exit code 1 if anything could not.

It is a one-off. Nothing runs it again by itself, and a paper added in Notion later is not copied unless someone runs it again.

## Release order

Deploys, migrations and the import are run by a person, never by themselves.

1. shipping: migrate, then deploy. (Deployed before the migration, the archive route answers empty and nothing else changes.)
2. Import. A handful of containers on TEST is enough to see it work; all of them on production.
3. ShipLine. (An older ShipLine ignores the archive: it never asks for it.)

To take it back: redeploy ShipLine without it. The tables and files can stay; nothing else reads them.
