# A commercial invoice must match the PO

Rules: `src/lib/invoice-po-match.js` · descriptions (Gemini): `src/services/invoice-description-judge.js` ·
routes and the sign-off hold: `src/services/invoice-decision-routes.js` · run by
`shipment-payment-extract.js` (`matchInvoiceToPo`) · tests: `tools/test-invoice-po-match-lib.js` ·
ShipLine: `src/components/payments/InvoicePoMatchBlock.tsx`, `invoicePoMatch.ts`.

The user's rule (2026-12-01): a commercial invoice must match the PO on the **description of the
goods** and the **quantity**. One that does not is flagged on the invoice, and staff **approve** or
**reject** it. Until it is approved, or replaced by one that matches, the supplier's balance for that
container cannot be signed off. Rejecting it also emails the supplier.

## Which uploads

A balance invoice filed on a shipment, for a supplier with goods in it: uploaded by staff, or imported
from the supplier portal. Not a QC invoice, a forwarder's invoice, an invoice for combined /
repackaged goods, or a proof of payment. An invoice that could not be read at all (`extractStatus:
failed`) has no result, so it holds nothing.

**Reads made before this existed have no result: they ask nothing and hold nothing** until the
invoice is read again ("Read it again").

## What is compared

`compareInvoiceToContainer` ties the invoice's lines to the PO's lines; this judges what it found.

- **Quantity** (in code): against the PO's quantity **in this container**. The container's order rows
  are the PO's own lines, split when a PO ships in several containers, so a part shipment is not a
  difference. A product on several invoice lines is added up.
- **Description** (Gemini, a second, text-only call): does each description mean the product on the PO
  line it bills? Other wording, languages, abbreviations or detail are fine. Another product, or a
  stated size, material, colour, sterility, strength, ply or pack count that conflicts, is not.
  Identical text is not sent. The model answers only `same`, `different` or `unsure`.
  The PO side (`poDescription`) is the item name **the PO PDF prints**: the product master's name
  (`jfpro_products`, as it is now), else the order's own. Not the order's `product_name`, which can
  be an internal name the supplier copies: that passed container 316's Owentek invoice
  (`MH-SILVNOTCH-50`; the PO says "Silver Notched Wire Hangers - Pack of 50").
  An invoice that prints **only an item code** where the PO has words is a `description` difference,
  decided in code without the model.
- What could not be compared is an issue too, never a pass.

| `kind` | Meaning |
| --- | --- |
| `description` | the invoice describes different goods, or prints only an item code |
| `quantity` | another quantity (QC units billed beside the goods: against the PO) |
| `po_number` | billed under another PO |
| `not_on_invoice` | on a PO this invoice bills or names and in the container, but not on the invoice. Another PO's goods may be on another invoice, so they do not count |
| `not_on_po` | on the invoice, not among the PO lines in this container. Charges do not count |
| `description_unsure`, `descriptions_unchecked`, `quantity_unread`, `no_lines` | could not be compared |

`verdict`: `match` (no issues), `unverified` (only the last row's kinds), else `inconsistent`.
Prices and totals are not part of it: the invoice's `check` still shows those.

## Before import: the portal's review

`GET /api/v1/ci-submissions/:id/po-match?shipmentId=…` runs the same check (`checkInvoice`) on an
invoice still waiting in the supplier portal's review, against the shipment picked there. ShipLine
shows the result under "Does it match the PO" (`CiSubmissionsView.tsx`), warns in Import and starts
the Reject note with the differences. It saves nothing, holds nothing and is not a decision: Import
stays allowed, and the invoice is **read and checked again** after it. That read can differ: this one
was made without the PO's lines.

**The AI is never cut short** (the user, 2026-12-02). The HTTP API stops waiting at 30 s, but the Lambda
carries on, so every answer is kept in `invoice_description_answers` (migration `2026-12-02_20`,
`src/services/invoice-description-answers.js`), one row per pair of words, shared by every Lambda.
After 25 s the review answers `202 { pending: true }` and ShipLine asks again every 3 s (for at most
5 minutes); the next request reads the answer, or waits for the one on its way instead of asking the
model again. A pair is claimed before the model is asked; a claim older than 5 minutes is taken over,
and a failed ask removes its claims. The check after import reads and writes the same answers, so it
says what the review said for the same words; changing the prompt, the models or the thinking level
asks again. One model: Gemini 3.8 Flash at low thinking, at the
priority tier, with no fallback (chosen 2026-12-02 on 298 pairs: Flash low caught every difference, Pro missed JF0235;
`invoice-description-judge.js` has the numbers).

## Decisions

Every document in the API carries `poMatch`, or null:

```ts
{ state: 'clear' | 'needs_decision' | 'approved' | 'rejected',
  verdict: 'match' | 'inconsistent' | 'unverified' | null,
  issues: { key, kind, poNumber, jfCode, productName, po, invoice, reason }[],
  poNumbers: string[], invoiceNumber: string | null, revision: string,
  decision: { decision, note, by, at, email: { status, to, at, error } | null } | null }
```

- **An approval covers the issues that were on screen and no others.** A later read that finds a new
  one asks again.
- **A rejection stands** until someone approves the invoice, whatever a later read says: the supplier
  has been told.
- **Refiling** the invoice clears the result and the decision, and it is read again. Merging or
  renaming a shipment does not.
- The current decision is in `shipment_payment_documents.po_decision_json`. Every decision is in
  `audit_log` (`po_approved`, `po_rejected`, `po_rejection_emailed`, `po_rejection_email_failed`).

| Route | |
| --- | --- |
| `POST /api/v1/shipment-payment-documents/:id/po-decision` | `{ decision: 'approve' \| 'reject', revision, note?, to? }` → `{ document }`. Rejecting needs `note` (emailed word for word) and `to` |
| `POST …/:id/po-decision/email` | `{ to }` → `{ document }`: sends a rejection's email again, when it did not go |
| `GET …/:id/po-decision/recipients` | `{ to }`: whoever uploaded it on the portal, else the contacts filed under exactly its supplier name. Staff can change them |

Admin and standard users only (403 `CANNOT_DECIDE`). 409: `BEING_READ`, `NOTHING_TO_DECIDE`, `STALE`
(`revision` is out of date: reload), `ALREADY_DECIDED`; for the email `NOT_REJECTED`, `EMAIL_SENT`,
`EMAIL_IN_PROGRESS`. 503 `EMAIL_NOT_CONFIGURED`: nothing was changed.

## The email

Template `commercial_invoice_rejected`. The rejection is saved before the email goes, so a failed
send never loses it: `email.status` is `sending`, `sent`, `failed` (not sent) or `unknown` (no answer,
or still `sending` after two minutes: sending again may send it twice). `PI_NOTIFY_REDIRECT_TO`
redirects it on test. ShipLine starts the note from the differences found; staff edit it before it
goes. An invoice imported from the portal still shows there as "Filed": the email is what tells the
supplier.

## The hold

`POST /api/v1/payment-reviews` refuses a held `balance:` payment with 409 `INVOICE_NOT_APPROVED`.
ShipLine also stops counting sign-offs made before the invoice was flagged: the payment shows as held
and leaves "Ready to pay". Recording a payment is not blocked by the server, as before.

A later upload replaces one that holds the payment when it:
- matches, and bills or names every PO the earlier one does, or has the same invoice number; or
- was approved and has the same invoice number. With another number it may be the other half of a
  split PO.

Otherwise approve the earlier invoice, or have an admin delete it. The rule is in both repos
(`holdingInvoices`): keep them in step.

## Deploying

Migrations `2026-12-01_20` (the column) and `2026-12-01_21` (the template); `deploy.sh` applies them
first. Deploy shipping before ShipLine.
