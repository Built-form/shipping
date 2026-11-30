# Forwarder invoice reminders: an email two weeks before a container's ETA

Two weeks before a container is due to arrive, each forwarder on it that has **not uploaded its invoice on the supplier portal** is emailed a link to the container's page. Nothing is sent from a dialog: the `sendForwarderInvoiceReminders` Lambda does it.

> **On hold until further notice (the user, 2026-11-30).** Every email goes to the hold inbox (`HOLD_INBOX` in `src/lib/forwarder-invoice-reminders.js`), not to the forwarder. See "The hold" below. To lift it, set `HOLD_INBOX` to `null` and deploy.

Code: `src/lib/forwarder-invoice-reminders.js` (pure rules), `src/services/forwarder-invoice-reminders.js` (the sweep), `src/handlers/send-forwarder-invoice-reminders.js` (the Lambda and a local runner), tested by `tools/test-forwarder-invoice-reminders.js` in `npm run test:unit`. Tables `forwarder_invoice_reminders` and `forwarder_invoice_reminder_containers` (`2026-11-30_20`), template `forwarder_invoice_reminder` (`2026-11-30_21`). The container page and the uploads themselves: `docs/forwarder-containers.md`.

## Which containers, which forwarders

A container is **due** for one forwarder when all of this holds (`dueSql`):

- **The forwarder is attached to it**: it holds its freight, delivery or customs, so it has a full row of `portal_forwarder_containers_v` (the container is real, and on that forwarder's portal page). Each company bills its own part, so each is asked for its own invoice. A forwarder that sees the container for a payment only cannot upload, and is never asked.
- **Its ETA is today or later, and at most 14 days away** (`DAYS_BEFORE_ETA`). The ETA is the one the container page shows: the member orders' first, else the container's own. A container with no ETA is never due.
- **It has not arrived.**
- **That forwarder has no invoice for it on the portal** (`invoiceSentSql`): a `forwarder_uploads` row of kind `invoice` whose file arrived, not taken back, and not sent back by our team. One still waiting for our team to accept counts: the forwarder has done its part.
- **Our team have not filed that forwarder's invoice on the container themselves** (`invoiceHeld`, read by the sweep's `filedByUs`). An invoice that came by email is uploaded by staff in the container's INVOICES tab as a balance invoice filed under the forwarder's **name** (an upload by hand carries no forwarder id). It counts as that forwarder's when the name it is filed under is one the forwarder goes by there: its name on the Forwarders list, the payee name of one of its payments on the container, or the name typed on the container when it is its own. Names are matched as ShipLine's INVOICES tab matches them (`sameCompany`: the same name ignoring case and spacing, or every distinctive word of the shorter in the longer, so "DCG" is "DCG Logistics Ltd"). A name that is a supplier's with goods on board is that supplier's paper, never the forwarder's. Only **that** forwarder is left out: another company on the same container is still asked for its own. The run's result counts these as `skipped.filedByUs`.
- **That forwarder was not asked for it before.** The email goes **once** per container and forwarder.

"Today" is the date in Europe/London.

So a container already inside the two weeks when this is first switched on, or one whose ETA is brought forward into them, or one given a forwarder late, is asked about on the next run. One whose ETA has passed is not.

## One email per forwarder, once

All of a forwarder's containers that became due go in **one** email per run (`groupByForwarder`), so three containers on one vessel are one email.

**Recipients**: the forwarder's live contacts on Freight > Forwarders (`forwarder_contacts`), the people who can sign in to the portal for it. They are pre-approved on the portal first, as for the container email, so registering needs no approval. A forwarder with no contact is skipped and logged (`noContacts`), and asked on a later run once it has one, while the container is still due.

**The email**: template `forwarder_invoice_reminder` (name "Forwarder invoice reminder", category `Supplier portal`, the automatic emails, so the Freight email dialog does not offer it; tokens `{forwarder}` `{containers}` `{count}`). Under the body the sender appends a fixed bilingual block (`reminderBlockHtml`): each container with its number, vessel and ETA and a link to its page (`<portal>/freight-containers/<id>`), then the button (that page for one container, `<portal>/freight-containers` for several), how to upload, and how to register.

## When

- Monday to Friday at 01:30 UTC (09:30 in China). Never at a weekend: the schedule has no weekend tick and the code refuses one (`aborted: 'weekend'`). A container that became due on a Saturday is asked about on the Monday, 12 days before its ETA.
- **It is not repeated.** A forwarder that does not answer is not emailed again about that container. Staff can still send the container email from the FORWARDER tab, which asks for the invoice too.
- Public holidays are not known to it.

## The hold

While `HOLD_INBOX` is set, every email of this sweep goes to that one address and to nobody else:

- the subject starts `[for <the contacts it would have gone to>]`, and the email opens with a line saying it is a held copy and who it was for; the rest is the email as the forwarder would have had it;
- nobody of the forwarder's is pre-approved on the portal;
- it is not on the Email Receipts page (no forwarder was emailed);
- it is recorded with `held = 1` (and the contacts in `held_for`), **apart** from real sends: the hold inbox gets each container once, and the forwarder's one email is not used up. Once the hold is lifted, each forwarder is asked about whatever is still due then (ETA within the two weeks, no invoice), one email per forwarder.

A forwarder with no contact is still skipped on hold: nothing would have gone.

## The ledger and the Email Receipts page

`forwarder_invoice_reminders` holds one row per email; `forwarder_invoice_reminder_containers` the containers it asked about, unique on `(shipment_id, forwarder_id, held)`. A run **claims** its containers (inserts those rows and commits) before the email goes, so a manual run and the scheduled one, or two at once, cannot both ask. A failed send gives the claim back. A claim with no `sent_at` after 30 minutes never became an email (the run stopped in between): the next run removes it and those containers are asked about again.

On ShipLine's Email Receipts page each email is one row (`email_type = 'forwarder_invoice_reminder'`, `confirm_via = 'portal'`, `send_table = 'forwarder_invoice_reminders'`). It turns **Confirmed** once the forwarder has an invoice on the portal for **every** container the email asked about (`forwarder_invoices_sent` in `syncPortalReceipts`). The row has no `action_url`, so the 48 hour receipt sweep leaves it alone and it has no "Send reminder" button.

## Running it by hand

```
node src/handlers/send-forwarder-invoice-reminders.js --dry-run   # who would be emailed about what; sends and writes nothing
node src/handlers/send-forwarder-invoice-reminders.js --confirm-host <DB_HOST> --confirm-portal <SUPPLIER_PORTAL_URL>   # SENDS
```

A dry run works before the migration has run (`notMigrated: true`: nobody has been asked before). Without `--dry-run` the local runner refuses to start unless both flags repeat the database host and the portal address it is about to use, as the ready-date runner does (`docs/ready-date-reminders.md`): `.env` can pair the live database with the test portal's address.

The Lambda takes `{ "dryRun": true }`, `{ "force": true }` (run at a weekend) and `{ "today": "YYYY-MM-DD" }`. The result gives the `window` of ETAs, `heldTo` (the hold inbox, or `null`), the `containers` and `forwarders` left to ask, `sent`, `failed`, `unrecorded`, and what was skipped (`filedByUs`, `noContacts`, `alreadyAsked`). On hold, a dry run's emails show `to` (the inbox) and `heldFor` (the forwarder's contacts).

## Known gaps

- **An invoice filed by hand is known by its name.** One filed under a name the forwarder does not go by on that container (a trading name not on the list or on a payment) is not seen, and that forwarder is still asked once. One filed by hand **after** the email went does not turn the Email Receipts row Confirmed: only a portal upload does.
- **The first run after release asks about every container already inside the two weeks**, one email per forwarder. Run it with `--dry-run` first.
- If a send succeeds and its row cannot be written afterwards (the database went away in that moment), the claim goes stale and that forwarder is asked a second time.
- An ETA that moves later after the email went does not bring a second email.
- ShipLine shows the row's type from its own list (`EMAIL_TYPE_LABEL`); without that entry it shows `forwarder_invoice_reminder` as typed.
