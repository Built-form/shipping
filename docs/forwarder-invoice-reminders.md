# Forwarder invoice reminders: an email every other day from two weeks before a container's ETA

From two weeks before a container is due to arrive, each forwarder on it whose invoice we do not have is emailed a link to the container's page on the supplier portal, **and again every other day until the invoice is in**. It stops when the forwarder uploads the invoice on the portal, or our team file it on the container. Nothing is sent from a dialog: the `sendForwarderInvoiceReminders` Lambda does it.

> **On hold until further notice (the user, 2026-11-30).** Every email goes to the hold inbox (`HOLD_INBOX` in `src/lib/forwarder-invoice-reminders.js`), not to the forwarder. See "The hold" below. To lift it, set `HOLD_INBOX` to `null` and deploy.

Code: `src/lib/forwarder-invoice-reminders.js` (pure rules), `src/services/forwarder-invoice-reminders.js` (the sweep), `src/handlers/send-forwarder-invoice-reminders.js` (the Lambda and a local runner), tested by `tools/test-forwarder-invoice-reminders.js` in `npm run test:unit`. Tables `forwarder_invoice_reminders` and `forwarder_invoice_reminder_containers` (`2026-11-30_20`), `forwarder_invoice_reminder_claims` (`2026-12-01_10`), template `forwarder_invoice_reminder` (`2026-11-30_21`, description reworded by `2026-12-01_11`). The container page and the uploads themselves: `docs/forwarder-containers.md`.

History: built 2026-11-30 as one email per container and forwarder, never repeated; repeated every other day since 2026-12-01 (the user).

## Which containers, which forwarders

A container is **due** for one forwarder while all of this holds (`dueSql`, then `filedByUs`). It is read afresh on every run, so each condition also **stops** the reminders for that container the moment it no longer holds:

- **The forwarder's "Send invoice reminders" box is ticked** (`forwarders.send_invoice_reminders`, on its form in ShipLine's Freight > Forwarders; the user, 2026-12-02). Ticked by default, for new forwarders and every one already listed. Unticked, it is never emailed, whatever its containers.
- **The forwarder is attached to it**: it holds its freight, delivery or customs, so it has a full row of `portal_forwarder_containers_v` (the container is real, and on that forwarder's portal page). Each company bills its own part, so each is asked for its own invoice. A forwarder that sees the container for a payment only cannot upload, and is never asked.
- **Its ETA is today or later, and at most 14 days away** (`DAYS_BEFORE_ETA`). The ETA is the one the container page shows: the member orders' first, else the container's own. A container with no ETA is never due. So the reminders for a container run from 14 days before its ETA to its ETA, and end there whether or not the invoice came.
- **It has not arrived.**
- **That forwarder has no invoice for it on the portal** (`invoiceSentSql`): a `forwarder_uploads` row of kind `invoice` whose file arrived, not taken back, and not sent back by our team. One still waiting for our team to accept counts: the forwarder has done its part.
- **Our team have not filed that forwarder's invoice on the container themselves** (`invoiceHeld`, read by the sweep's `filedByUs`). An invoice that came by email is uploaded by staff in the container's INVOICES tab as a balance invoice filed under the forwarder's **name** (an upload by hand carries no forwarder id). It counts as that forwarder's when the name it is filed under is one the forwarder goes by there: its name on the Forwarders list, the payee name of one of its payments on the container, or the name typed on the container when it is its own. Names are matched as ShipLine's INVOICES tab matches them (`sameCompany`: the same name ignoring case and spacing, or every distinctive word of the shorter in the longer, so "DCG" is "DCG Logistics Ltd"). A name that is a supplier's with goods on board is that supplier's paper, never the forwarder's. Only **that** forwarder is left out: another company on the same container is still asked for its own. The run's result counts these as `skipped.filedByUs`.

"Today" is the date in Europe/London.

## One email per forwarder, every other day

All of a forwarder's containers that are due go in **one** email (`groupByForwarder`), so three containers on one vessel are one email.

**The pace is per forwarder, not per container** (`REPEAT_DAYS` = 2, `MIN_GAP_HOURS` = 44). A forwarder is emailed at most once in two days, and each email lists everything it owes that day: what it was asked for before and still owes, and what became due since. So a forwarder with containers that became due on different days gets one email every other day, not one a day; a container that becomes due on a forwarder's off day is in its next email, a day later.

**Recipients**: the forwarder's live contacts on Freight > Forwarders (`forwarder_contacts`), the people who can sign in to the portal for it. They are pre-approved on the portal first, as for the container email, so registering needs no approval. A forwarder with no contact is skipped and logged (`noContacts`).

**The email**: template `forwarder_invoice_reminder` (name "Forwarder invoice reminder", category `Supplier portal`, the automatic emails, so the Freight email dialog does not offer it; tokens `{forwarder}` `{containers}` `{count}`). Under the body the sender appends a fixed bilingual block (`reminderBlockHtml`): each container with its number, vessel and ETA and a link to its page (`<portal>/freight-containers/<id>`), then the button (that page for one container, `<portal>/freight-containers` for several), how to upload, how to register, and that it is sent every other working day until we have the invoice. From the second email about any of its containers it shows "Reminder #n".

## When

- The schedule ticks Monday to Friday at 01:30 UTC (09:30 in China). Never at a weekend: the schedule has no weekend tick and the code refuses one (`aborted: 'weekend'`). The tick is daily; the two days are held by the code.
- With no weekend runs, "every other day" is: Monday, Wednesday, Friday, Monday; or Tuesday, Thursday, Monday.
- A container's reminders end at its ETA (above), so one forwarder gets at most about seven emails for it.
- Public holidays are not known to it.

## The hold

While `HOLD_INBOX` is set, every email of this sweep goes to that one address and to nobody else:

- the subject starts `[for <the contacts it would have gone to>]`, and the email opens with a line saying it is a held copy and who it was for; the rest is the email as the forwarder would have had it;
- nobody of the forwarder's is pre-approved on the portal;
- it is not on the Email Receipts page (no forwarder was emailed);
- it is recorded and paced with `held = 1` (and the contacts in `held_for`), **apart** from real sends. The hold inbox gets the same emails at the same pace the forwarders would. Once the hold is lifted, each forwarder is emailed on the next run about whatever is due then, as a first email (no "Reminder #n").

A forwarder with no contact is still skipped on hold: nothing would have gone.

## The pace, the record and the Email Receipts page

`forwarder_invoice_reminder_claims` holds one row per forwarder (and per `held`): `last_sent_at` and `send_count`. A run **claims** the forwarder (moves `last_sent_at` forward, only when the last email is at least 44 hours old) before its email goes, so a manual run and the scheduled one, or two at once, cannot both email it. A failed send gives the claim back. If a run stops between the claim and the send, that forwarder misses one turn and is emailed two days later.

`forwarder_invoice_reminders` holds one row per email that went; `forwarder_invoice_reminder_containers` the containers it asked about (a container is in every email that asked about it).

On ShipLine's Email Receipts page (`email_type = 'forwarder_invoice_reminder'`, `confirm_via = 'portal'`, `send_table = 'forwarder_invoice_reminders'`) the first email to a forwarder is **one row**, and each later one a reminder under it (`email_receipt_reminders`, "Reminded n×", marked Auto). The row turns **Confirmed** when none of the containers its first email asked about is due any more: the invoices are on the portal (`forwarder_invoices_sent` in `syncPortalReceipts`, so the page is right between sweeps), or, at the next sweep, our team filed them, the containers arrived or their ETA passed (`closeFinishedReceipts`). The next email to that forwarder then starts a new row. The row has no `action_url`, so the 48 hour receipt sweep leaves it alone and it has no "Send reminder" button.

## Running it by hand

```
node src/handlers/send-forwarder-invoice-reminders.js --dry-run   # who would be emailed about what; sends and writes nothing
node src/handlers/send-forwarder-invoice-reminders.js --confirm-host <DB_HOST> --confirm-portal <SUPPLIER_PORTAL_URL>   # SENDS
```

A dry run works before a migration has run (`notMigrated: true`: nobody was emailed before, as far as it knows). Without `--dry-run` the local runner refuses to start unless both flags repeat the database host and the portal address it is about to use, as the ready-date runner does (`docs/ready-date-reminders.md`): `.env` can pair the live database with the test portal's address.

The Lambda takes `{ "dryRun": true }`, `{ "force": true }` (run at a weekend) and `{ "today": "YYYY-MM-DD" }`. The result gives the `window` of ETAs, `heldTo` (the hold inbox, or `null`), the `containers` and `forwarders` still owed, `sent`, `failed`, `unrecorded`, and what was skipped (`filedByUs`, `noContacts`, `emailedRecently`: the forwarders whose turn it is not). A dry run's emails carry `emailNumber`, and on hold `to` (the inbox) and `heldFor` (the forwarder's contacts).

## Known gaps

- **An invoice filed by hand is known by its name.** One filed under a name the forwarder does not go by on that container (a trading name not on the list or on a payment) is not seen, and that forwarder goes on being asked.
- **The reminders end at the ETA**, invoice or not. A forwarder that has still not sent it by then is not chased by this sweep any more.
- If a send succeeds and its record cannot be written afterwards (the database went away in that moment), the email is missing from `forwarder_invoice_reminders` and from Email Receipts; the pace still holds.
- ShipLine shows the row's type from its own list (`EMAIL_TYPE_LABEL`); without that entry it shows `forwarder_invoice_reminder` as typed.
