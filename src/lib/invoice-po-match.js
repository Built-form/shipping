'use strict';

// ── Commercial invoice vs purchase order ────────────────────────────────────
// A commercial invoice must match the PO: the description of the goods and the
// quantity (user, 2026-12-01). When it does not, someone approves or rejects
// it; until it is approved, or replaced by one that matches, the supplier's
// balance for that container cannot be signed off. Rejecting it also emails
// the supplier (src/services/invoice-decision-routes.js).
// docs/invoice-po-match.md.
//
// What it compares. compareInvoiceToContainer (shipment-payment-extract.js)
// ties each invoice line to the PO lines it bills. The quantity is the PO's
// quantity IN THIS CONTAINER: the container's order rows are the PO's own
// lines, split when a PO ships in several containers, so a part shipment is
// not a difference. The description is judged by the model, pair by pair
// (src/services/invoice-description-judge.js): suppliers rarely print our
// words, so comparing the text would flag everything. The model says only
// "same", "different" or "unsure"; what that means is decided here.
//
// What could not be compared is an issue too, never a pass.
//
// The result is extract_json.poMatch; the decision is
// shipment_payment_documents.po_decision_json. Reads made before this existed
// have no poMatch: nothing is asked and nothing is held until "Read it again".
//
// Pure: no database, no clock, no network.

const { DECIDER_ROLES } = require('./pi-submissions');

const VERSION = 1;
const NOTE_MAX = 2000;
// Nothing was found wrong, but something could not be compared.
const UNSURE_KINDS = new Set(['description_unsure', 'descriptions_unchecked', 'quantity_unread', 'no_lines']);
// An email still 'sending' after this is one whose outcome nobody recorded.
const EMAIL_STALE_MS = 2 * 60 * 1000;

const isObj = v => v !== null && typeof v === 'object' && !Array.isArray(v);
const list = v => (Array.isArray(v) ? v : []);
const text = v => String(v ?? '').normalize('NFKC').replace(/\s+/g, ' ').trim();
const loose = v => text(v).toLowerCase();
const alnum = v => String(v ?? '').toUpperCase().replace(/[^A-Z0-9]/g, '');
const num = v => (v === null || v === undefined || v === '' || !Number.isFinite(Number(v)) ? null : Number(v));
const same = (a, b) => Math.abs(a - b) < 1e-9;
const uniq = xs => [...new Set(xs)];
const posOf = line => String(line.poNumber ?? '').split(',').map(text).filter(Boolean);
// An amount with no quantity and no price is a charge read among the goods.
const isCharge = l => num(l.qty) === null && num(l.unitPrice) === null;
// The item as the PO prints it. productName is the order's own name, which can
// be an internal one ("MH-SILVNOTCH-50") the supplier copies: comparing with
// that passed an invoice that never describes the goods (container 316).
const poTextOf = line => text(line.poDescription) || text(line.productName) || null;
// One upper-case token with a letter and a digit ("MH-SILVNOTCH-50"): an item
// code, not a description. Spaces around its dashes are ignored.
const isCodeOnly = v => /^(?=.*[A-Z])(?=.*\d)[A-Z0-9][A-Z0-9._/-]*$/.test(text(v).replace(/\s*-\s*/g, '-'));

// ── Descriptions ────────────────────────────────────────────────────────────
/**
 * Every description the invoice prints for a product, beside the PO's.
 * `needsModel` is false when the words are the same, one side has none, or
 * `codeOnly`: the PO describes the goods and the invoice prints only a code.
 * → [{ id, line, poDescription, invoiceDescription, codeOnly, needsModel }]
 */
function descriptionPairs(check) {
    const out = [];
    list(check && check.lines).forEach((line, i) => {
        const ours = poTextOf(line);
        const printed = new Map();
        for (const r of list(line.invoiceRows)) {
            const t = text(r.description);
            if (t && !printed.has(loose(t))) printed.set(loose(t), t);
        }
        const all = printed.size ? [...printed.values()] : [null];
        all.forEach((theirs, j) => {
            const differ = !!ours && !!theirs && loose(ours) !== loose(theirs);
            const codeOnly = differ && isCodeOnly(theirs) && !isCodeOnly(ours);
            out.push({
                id: `${i}.${j}`, line: i, poDescription: ours, invoiceDescription: theirs,
                codeOnly, needsModel: differ && !codeOnly,
            });
        });
    });
    return out;
}

/** What makes two issues the same one on a later read. The model's reason is left out: its wording varies. */
function issueKey(i) {
    return [i.kind, alnum(i.poNumber), alnum(i.jfCode) || loose(i.productName), loose(i.po), loose(i.invoice)].join('|');
}

/**
 * The invoice against the PO.
 *   check       compareInvoiceToContainer's result
 *   judged      Map(pair id → { verdict: 'same' | 'different' | 'unsure', reason }),
 *               or null when the model could not be asked
 *   namedPos    the supplier's POs in this container that the invoice names
 * → { v, verdict: 'match' | 'inconsistent' | 'unverified', issues, poNumbers }
 */
function buildPoMatch({ check, judged, namedPos = [] }) {
    const issues = [];
    const add = (kind, line, fields) => {
        const issue = {
            kind, poNumber: line.poNumber ?? null, jfCode: line.jfCode ?? null, productName: poTextOf(line),
            po: null, invoice: null, reason: null, ...fields,
        };
        issues.push({ key: issueKey(issue), ...issue });
    };
    const lines = list(check.lines);
    const qcLines = list(check.qcLines);
    const extras = list(check.extraInvoiceLines).filter(l => !isCharge(l));

    // The description of the goods.
    const pairs = descriptionPairs(check);
    if (judged === null && pairs.some(p => p.needsModel)) add('descriptions_unchecked', {}, {});
    for (const p of pairs) {
        const line = lines[p.line];
        const sides = { po: p.poDescription, invoice: p.invoiceDescription };
        if (!p.poDescription || !p.invoiceDescription) {
            add('description_unsure', line, { ...sides, reason: p.invoiceDescription ? 'The PO line has no description.' : 'The invoice prints no description for it.' });
        } else if (p.codeOnly) {
            add('description', line, { ...sides, reason: 'The invoice prints only an item code, not a description of the goods.' });
        } else if (p.needsModel && judged !== null) {
            const j = judged.get(p.id);
            if (j && j.verdict === 'different') add('description', line, { ...sides, reason: j.reason || null });
            else if (!j || j.verdict !== 'same') add('description_unsure', line, { ...sides, reason: (j && j.reason) || null });
        }
    }

    // The quantity: each product's, then the QC units billed beside the goods.
    for (const line of [...lines, ...qcLines]) {
        const ours = num(line.ourQty);
        const theirs = num(line.invoiceQty);
        if (ours === null || theirs === null) add('quantity_unread', line, { po: ours, invoice: theirs });
        else if (!same(ours, theirs)) add('quantity', line, { po: ours, invoice: theirs });
    }
    for (const line of lines) {
        const refs = uniq(list(line.invoiceRows).filter(r => r.matchedBy === 'code_other_po').map(r => text(r.poRef)).filter(Boolean));
        for (const ref of refs) add('po_number', line, { po: line.poNumber, invoice: ref });
    }

    // Goods on one side only. A supplier may bill one container on several
    // invoices, one per PO: goods of a PO this invoice neither bills nor names
    // are another invoice's, not missing from this one.
    const poNumbers = uniq([...lines.flatMap(posOf), ...list(namedPos).map(text).filter(Boolean)]);
    for (const m of list(check.missingOurLines)) {
        if (poNumbers.length && !posOf(m).some(p => poNumbers.includes(p))) continue;
        add('not_on_invoice', m, { po: num(m.qty) });
    }
    for (const x of extras) {
        add('not_on_po', { poNumber: x.poRef, jfCode: x.jfCode ?? x.sku, productName: text(x.description) || null }, { invoice: num(x.qty) });
    }
    if (!lines.length && !qcLines.length && !extras.length) add('no_lines', {}, {});

    const verdict = !issues.length ? 'match' : issues.every(i => UNSURE_KINDS.has(i.kind)) ? 'unverified' : 'inconsistent';
    return { v: VERSION, verdict, issues, poNumbers };
}

/**
 * Whether an upload is a commercial invoice for a supplier's goods in a
 * container. Not one: a QC invoice, a forwarder's invoice, an invoice for
 * combined / repackaged goods (no container), a proof of payment, or an
 * upload whose supplier has no goods in the container.
 */
function isCommercialInvoice({ doc, check, hasGoods }) {
    return !!check && hasGoods === true && check.invoiceKind !== 'qc'
        && doc.shipment_id != null && doc.doc_kind === 'balance_invoice'
        && doc.forwarder_upload_id == null && doc.forwarder_id == null;
}

// ── The decision ────────────────────────────────────────────────────────────
function parseJson(v) {
    if (typeof v !== 'string') return isObj(v) ? v : null;
    try { const x = JSON.parse(v); return isObj(x) ? x : null; } catch { return null; }
}

/** The email's state now: one left 'sending' (the server stopped mid-send) is 'unknown'. */
function emailOf(decision, nowMs) {
    const e = decision && isObj(decision.email) ? decision.email : null;
    if (!e) return null;
    const at = Date.parse(e.at);
    const stale = e.status === 'sending' && (!Number.isFinite(at) || nowMs - at > EMAIL_STALE_MS);
    return { status: stale ? 'unknown' : e.status, to: list(e.to), at: e.at ?? null, error: e.error ?? null };
}

/**
 * Where an upload stands, from its shipment_payment_documents row.
 *   clear           it matches
 *   needs_decision  it does not match (or could not be compared) and nobody
 *                   has decided, or it now has an issue the approval never saw
 *   approved        someone accepted every issue it has
 *   rejected        stands until someone approves it, whatever a later read
 *                   says: the supplier has been told
 * Refiling the invoice clears the result and the decision, which were about
 * another container (payment-document-refile-routes.js). Neither is tied to
 * the shipment's id: a merge or a re-link changes that, and must not release
 * a held payment. null when there is nothing to say.
 * → { state, verdict, issues, poNumbers, invoiceNumber, revision, decision }
 * `revision` goes back with a decision, so nobody decides on issues they did not see.
 */
function poMatchOf(row, nowMs) {
    if (!row || row.shipment_id == null || row.doc_kind !== 'balance_invoice') return null;
    const extract = parseJson(row.extract_json);
    const match = extract && isObj(extract.poMatch) ? extract.poMatch : null;
    const decision = parseJson(row.po_decision_json);
    const rejected = !!decision && decision.decision === 'rejected';
    if (!match && !rejected) return null;

    const issues = match ? list(match.issues) : [];
    const seen = new Set(decision ? list(decision.issueKeys) : []);
    const approved = !!decision && decision.decision === 'approved' && issues.every(i => seen.has(i.key));
    const state = rejected ? 'rejected' : !issues.length ? 'clear' : approved ? 'approved' : 'needs_decision';
    return {
        state,
        verdict: match ? match.verdict : null,
        issues,
        poNumbers: match ? list(match.poNumbers) : [],
        invoiceNumber: text(extract && extract.invoiceNumber) || null,
        revision: revisionOf(issues, decision),
        decision: decision ? {
            decision: decision.decision, note: decision.note ?? null, by: decision.by ?? null, at: decision.at ?? null,
            email: emailOf(decision, nowMs),
        } : null,
    };
}

// The issues and the decision on screen, as one short token (FNV-1a: it only
// has to change when they do, it protects nothing).
function revisionOf(issues, decision) {
    const s = JSON.stringify([issues.map(i => i.key).sort(), decision ? decision.id ?? null : null]);
    let h = 0x811c9dc5;
    for (let i = 0; i < s.length; i++) h = Math.imul(h ^ s.charCodeAt(i), 0x01000193) >>> 0;
    return `${issues.length}-${h.toString(16)}`;
}

/**
 * The uploads that hold a supplier's balance in one container. `docs` are that
 * supplier's live uploads there: [{ id, poMatch }]. One awaiting a decision or
 * rejected holds it, unless a later upload replaces it: one that
 *   - matches, and bills every PO the held one does (or has its invoice number);
 *   - or was approved, with the same invoice number. An approved invoice with
 *     another number may be the other half of a split PO, not a replacement.
 * ShipLine's invoicePoMatch.ts holdingInvoices is the same rule: keep them in step.
 */
function holdingInvoices(docs) {
    const replaces = (n, old) => {
        if (n.id <= old.id || !n.poMatch) return false;
        const sameNumber = !!alnum(old.poMatch.invoiceNumber) && alnum(old.poMatch.invoiceNumber) === alnum(n.poMatch.invoiceNumber);
        if (n.poMatch.state === 'approved') return sameNumber;
        if (n.poMatch.state !== 'clear') return false;
        const pos = old.poMatch.poNumbers;
        return sameNumber || (pos.length > 0 && pos.every(p => n.poMatch.poNumbers.includes(p)));
    };
    return docs.filter(d => d.poMatch
        && (d.poMatch.state === 'needs_decision' || d.poMatch.state === 'rejected')
        && !docs.some(n => replaces(n, d)));
}

/** The container and supplier in a balance sign-off's key; null for any other payment (and for goods in no container). */
function balanceTargetOf(paymentKey) {
    const m = /^balance:[A-Z]{3}:([^|]+)\|(.+)$/.exec(String(paymentKey ?? ''));
    return m && m[1] !== '-' ? { containerRef: m[1].trim(), supplier: m[2].trim() } : null;
}

/** Why a sign-off is refused, from holdingInvoices' answer; null when nothing holds it. */
function signOffRefusal(holding) {
    if (!holding.length) return null;
    const names = holding.map(d => `${d.filename} (${d.poMatch.state === 'rejected' ? 'rejected' : 'waiting for a decision'})`).join(', ');
    return {
        status: 409, code: 'INVOICE_NOT_APPROVED',
        error: `This payment cannot be signed off: the commercial invoice does not match the PO. ${names}. Approve it, or upload a corrected invoice.`,
    };
}

// POST /shipment-payment-documents/:id/po-decision body
// { decision: 'approve' | 'reject', revision, note? (required to reject), to? (reject) }
// → { value: { decision, revision, note } } or { error }. `to` is parsed by the route.
function parseDecisionBody(body) {
    const b = isObj(body) ? body : {};
    if (b.decision !== 'approve' && b.decision !== 'reject') return { error: 'decision must be approve or reject.' };
    if (typeof b.revision !== 'string' || !b.revision) return { error: 'revision is required: the one on the invoice you are looking at.' };
    if (b.note !== undefined && b.note !== null && typeof b.note !== 'string') return { error: 'note must be text.' };
    const note = (b.note || '').trim();
    if (note.length > NOTE_MAX) return { error: `note cannot exceed ${NOTE_MAX} characters.` };
    if (b.decision === 'reject' && !note) return { error: 'A note is required to reject: it is emailed to the supplier.' };
    return { value: { decision: b.decision === 'approve' ? 'approved' : 'rejected', revision: b.revision, note: note || null } };
}

/** Why a decision cannot be taken now. `current` is poMatchOf(row). null when it can. */
function decisionRefusal({ row, current, decision, revision }) {
    if (row.extract_status === 'processing') return { status: 409, code: 'BEING_READ', error: 'This invoice is being read. Wait for the result, then decide.' };
    if (!current || current.state === 'clear') return { status: 409, code: 'NOTHING_TO_DECIDE', error: 'There is nothing to decide on this invoice.' };
    if (current.revision !== revision) return { status: 409, code: 'STALE', error: 'This invoice has changed since you opened it. Reload and look again.' };
    if (current.state === decision) return { status: 409, code: 'ALREADY_DECIDED', error: `This invoice is already ${decision}.` };
    return null;
}

// ── The email ───────────────────────────────────────────────────────────────
const { escapeHtml, button, linkFallback, noteBox } = require('./email-layout');

/** The tokens of the commercial_invoice_rejected email. `body` is HTML-escaped; `subject` is plain. */
function buildRejectionVars({ row, invoiceNumber, note, portalUrl }) {
    const invoice = text(invoiceNumber) || text(row.filename);
    const shipment = text(row.shipment_reference);
    const base = String(portalUrl || '').trim().replace(/\/+$/, '');
    const href = `${base}/invoice-uploads`;
    return {
        subject: { invoice, shipment },
        body: {
            invoice: escapeHtml(invoice),
            shipment: escapeHtml(shipment),
            note: escapeHtml(note),
            noteHtml: noteBox('Reason / 原因', escapeHtml(note).replace(/\r?\n/g, '<br>')),
            portalLinkHtml: base ? button(href, 'Upload the corrected invoice / 上传更正后的发票') + linkFallback(href) : '',
        },
    };
}

const canDecide = userType => DECIDER_ROLES.includes(String(userType));

module.exports = {
    NOTE_MAX, EMAIL_STALE_MS, UNSURE_KINDS,
    descriptionPairs, issueKey, buildPoMatch, isCommercialInvoice,
    parseJson, emailOf, poMatchOf, holdingInvoices, balanceTargetOf, signOffRefusal,
    parseDecisionBody, decisionRefusal, buildRejectionVars, canDecide,
};
