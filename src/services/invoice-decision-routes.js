'use strict';

// Approve or reject a commercial invoice that does not match the PO
// (docs/invoice-po-match.md; the rules are in src/lib/invoice-po-match.js):
//   GET  /api/v1/shipment-payment-documents/:id/po-decision/recipients
//        who a rejection would be emailed to, for the dialog to start from
//   POST /api/v1/shipment-payment-documents/:id/po-decision
//        { decision: 'approve' | 'reject', revision, note?, to? }
//   POST /api/v1/shipment-payment-documents/:id/po-decision/email
//        { to }: sends a rejection's email again when it did not go
// Admin and standard users decide. Also invoiceHold(), which the payment
// sign-off route asks before it signs a balance off.
//
// A rejection is saved, with its email as 'sending', before the email goes: a
// failed send never loses the decision, and a second click never sends a
// second email. No database connection is held while it is sent (the pool has
// one). The outcome is written only if that send is still the current one.
//
// Registered from orders.js; authed through the greedy /api/v1/{proxy+} route.

const { v4: uuidv4 } = require('uuid');
const L = require('../lib/invoice-po-match');
const { parseRecipients } = require('../lib/po-portal-email');
const { COMMERCIAL_INVOICE_REJECTED_TEMPLATE_KEY } = require('../lib/email-template-defaults');
const { wrapEmail } = require('../lib/email-layout');
const { jportalSchema } = require('../lib/jportal');
const { recordAuditStrict } = require('../lib/audit');
const { supplierKey } = require('./shipment-payments');
const { sameSupplier } = require('./shipment-payment-extract');
const { sendEmail: defaultSendEmail, isConfigured } = require('./email-send');

/**
 * Why this payment cannot be signed off, or null. Only a supplier's balance in
 * a container can be held: by that supplier's commercial invoices there.
 */
async function invoiceHold(conn, paymentKey) {
    const target = L.balanceTargetOf(paymentKey);
    if (!target) return null;
    const ref = target.containerRef.toUpperCase();
    const [rows] = await conn.query(
        `SELECT d.* FROM shipment_payment_documents d
           LEFT JOIN shipments s ON s.id = d.shipment_id
          WHERE d.deleted_at IS NULL AND d.shipment_id IS NOT NULL AND d.doc_kind = 'balance_invoice'
            AND (UPPER(TRIM(d.shipment_reference)) = ? OR UPPER(TRIM(s.reference)) = ?)`,
        [ref, ref]
    );
    const now = Date.now();
    const docs = rows
        .filter(r => supplierKey(r.supplier_name) === supplierKey(target.supplier) || sameSupplier(r.supplier_name, target.supplier))
        .map(r => ({ id: Number(r.id), filename: r.filename, poMatch: L.poMatchOf(r, now) }));
    return L.signOffRefusal(L.holdingInvoices(docs));
}

function registerInvoiceDecisionRoutes(app, deps) {
    const { withConnection, ready, getEmailTemplate, renderTemplate, shipmentPaymentDocumentRowToJson, log } = deps;
    const sendEmail = deps.sendEmail || defaultSendEmail;
    const emailReady = deps.emailReady || isConfigured;

    const refuse = (res, r) => res.status(r.status).json({ error: r.error, code: r.code });
    const bad = error => ({ status: 400, code: 'BAD_FIELD', error });
    const notFound = id => ({ status: 404, code: 'NOT_FOUND', error: `Document ${id} not found.` });
    const EMAIL_NOT_CONFIGURED = { status: 503, code: 'EMAIL_NOT_CONFIGURED', error: 'Email is not set up on this server, so the supplier could not be told. Nothing was changed.' };

    const readRow = async (conn, id, { lock = false } = {}) => {
        const [rows] = await conn.query(`SELECT * FROM shipment_payment_documents WHERE id = ? AND deleted_at IS NULL${lock ? ' FOR UPDATE' : ''}`, [id]);
        return rows[0] || null;
    };
    const save = (conn, id, decision) =>
        conn.query('UPDATE shipment_payment_documents SET po_decision_json = ? WHERE id = ?', [JSON.stringify(decision), id]);
    const audit = (conn, id, action, before, after, userEmail) =>
        recordAuditStrict(conn, { entityType: 'shipment_payment_document', entityId: id, action, before, after, userEmail });
    const newEmail = to => ({ sendId: uuidv4(), status: 'sending', to, at: new Date().toISOString(), messageId: null, error: null });

    // fn(conn) in a transaction; a returned { fail } rolls back.
    const inTransaction = fn => withConnection(async (conn) => {
        await conn.beginTransaction();
        try {
            const out = await fn(conn);
            if (out.fail) await conn.rollback();
            else await conn.commit();
            return out;
        } catch (e) {
            await conn.rollback().catch(() => {});
            throw e;
        }
    });

    // The addresses a rejection goes to. → { to } or { fail }
    const recipientsOf = (value) => {
        const { addresses, invalid } = parseRecipients(value);
        if (invalid.length) return { fail: bad(`Not an email address: ${invalid.join(', ')}`) };
        if (!addresses.length) return { fail: bad('At least one email address is required: the supplier is told why.') };
        return { to: addresses };
    };

    // Sends the email of the rejection just saved and records the outcome.
    const deliver = async (row, decision, userEmail) => {
        const { sendId, to } = decision.email;
        let sent;
        try {
            const extract = L.parseJson(row.extract_json);
            const tpl = await withConnection(conn => getEmailTemplate(conn, COMMERCIAL_INVOICE_REJECTED_TEMPLATE_KEY));
            const vars = L.buildRejectionVars({
                row, invoiceNumber: extract && extract.invoiceNumber, note: decision.note, portalUrl: process.env.SUPPLIER_PORTAL_URL,
            });
            const title = renderTemplate(tpl.subject, vars.subject) || `Corrected invoice needed – ${vars.subject.invoice}`;
            const html = wrapEmail({ title, bodyHtml: renderTemplate(tpl.bodyHtml, vars.body) });
            // On test, every supplier email goes to one mailbox instead.
            const redirect = String(process.env.PI_NOTIFY_REDIRECT_TO || '').trim();
            sent = await sendEmail({
                kind: 'commercial_invoice.rejected',
                to: redirect || to, subject: redirect ? `[for ${to.join(', ')}] ${title}` : title, html,
            });
        } catch (e) {
            log.warn('[invoice-decision] the email could not be prepared', { id: Number(row.id), error: e.message });
            sent = { ok: false, reason: 'error', detail: e.message };
        }
        // No answer at all: it may have gone. Anything else unsent was refused.
        const status = sent.ok ? 'sent' : sent.reason === 'network_error' ? 'unknown' : 'failed';
        const error = sent.ok ? null : [sent.reason, sent.detail].filter(Boolean).join(': ').slice(0, 300);
        try {
            await inTransaction(async (conn) => {
                const now = await readRow(conn, row.id, { lock: true });
                const current = now && L.parseJson(now.po_decision_json);
                if (current && current.email && current.email.sendId === sendId) {
                    await save(conn, row.id, { ...current, email: { ...current.email, status, messageId: sent.messageId || null, error } });
                }
                await audit(conn, row.id, status === 'sent' ? 'po_rejection_emailed' : 'po_rejection_email_failed', null, { to, status, error, messageId: sent.messageId || null }, userEmail);
                return {};
            });
        } catch (e) {
            // It stays 'sending', which reads as 'unknown' after two minutes.
            log.error('[invoice-decision] the email outcome could not be recorded', { id: Number(row.id), status, error: e.message });
        }
    };

    const answer = async (id) => {
        const row = await withConnection(conn => readRow(conn, id));
        return row ? { document: shipmentPaymentDocumentRowToJson(row) } : { document: null };
    };

    const route = (site, fn) => async (req, res) => {
        try {
            if (!L.canDecide(req.userType)) {
                return refuse(res, { status: 403, code: 'CANNOT_DECIDE', error: `Your role (${req.userType || 'none'}) cannot approve or reject invoices. Admin and standard users can.` });
            }
            await ready();
            const out = await fn(req, Number(req.params.id));
            if (out.fail) return refuse(res, out.fail);
            res.json(out);
        } catch (error) {
            log.error(`[${site}]`, error);
            if (!res.headersSent) res.status(500).json({ error: 'An internal error occurred.' });
        }
    };

    // 200 { to: string[] } · 403 CANNOT_DECIDE · 404 NOT_FOUND
    // Whoever uploaded it through the supplier portal, else the contacts filed
    // under exactly the invoice's supplier name: a near match could be another
    // company. Empty when there are none; staff type the address.
    app.get('/api/v1/shipment-payment-documents/:id(\\d+)/po-decision/recipients', route('GET /shipment-payment-documents/:id/po-decision/recipients', (req, id) =>
        withConnection(async (conn) => {
            const row = await readRow(conn, id);
            if (!row) return { fail: notFound(id) };
            try {
                const [up] = await conn.query(`SELECT submitted_by_email AS email FROM ${jportalSchema()}.ci_submissions WHERE document_id = ? LIMIT 1`, [id]);
                if (up[0] && up[0].email) return { to: [up[0].email] };
            } catch (e) {
                log.warn('[invoice-decision] the portal upload could not be read', { id, error: e.message });
            }
            const [contacts] = await conn.query(
                `SELECT DISTINCT e.email
                   FROM supplier_emails e
                   JOIN suppliers s ON s.id = e.supplier_id AND s.deleted_at IS NULL
                  WHERE e.deleted_at IS NULL AND LOWER(TRIM(s.name)) = ?
                  ORDER BY e.email`,
                [supplierKey(row.supplier_name)]
            );
            return { to: parseRecipients(contacts.map(c => c.email)).addresses };
        })));

    // 200 { document } (its poMatch.decision.email says whether the email went)
    // 400 BAD_FIELD · 403 CANNOT_DECIDE · 404 NOT_FOUND
    // 409 BEING_READ | NOTHING_TO_DECIDE | STALE | ALREADY_DECIDED · 503 EMAIL_NOT_CONFIGURED
    app.post('/api/v1/shipment-payment-documents/:id(\\d+)/po-decision', route('POST /shipment-payment-documents/:id/po-decision', async (req, id) => {
        const parsed = L.parseDecisionBody(req.body);
        if (parsed.error) return { fail: bad(parsed.error) };
        const { decision, revision, note } = parsed.value;
        const rejecting = decision === 'rejected';
        let to = null;
        if (rejecting) {
            const r = recipientsOf(req.body.to);
            if (r.fail) return r;
            if (!emailReady()) return { fail: EMAIL_NOT_CONFIGURED };
            to = r.to;
        }
        const out = await inTransaction(async (conn) => {
            const row = await readRow(conn, id, { lock: true });
            if (!row) return { fail: notFound(id) };
            const current = L.poMatchOf(row, Date.now());
            const refusal = L.decisionRefusal({ row, current, decision, revision });
            if (refusal) return { fail: refusal };
            const next = {
                id: uuidv4(), decision, note, by: req.userEmail || null, at: new Date().toISOString(),
                // What was on screen: an approval covers these issues and no others.
                issueKeys: current.issues.map(i => i.key),
                email: rejecting ? newEmail(to) : null,
            };
            await save(conn, id, next);
            await audit(conn, id, rejecting ? 'po_rejected' : 'po_approved',
                { state: current.state },
                { state: decision, note, verdict: current.verdict, issues: current.issues, ...(to ? { to } : {}) }, req.userEmail);
            return { row, next };
        });
        if (out.fail) return out;
        if (rejecting) await deliver(out.row, out.next, req.userEmail);
        return answer(id);
    }));

    // 200 { document } · 400 BAD_FIELD · 403 CANNOT_DECIDE · 404 NOT_FOUND
    // 409 NOT_REJECTED | EMAIL_SENT | EMAIL_IN_PROGRESS · 503 EMAIL_NOT_CONFIGURED
    app.post('/api/v1/shipment-payment-documents/:id(\\d+)/po-decision/email', route('POST /shipment-payment-documents/:id/po-decision/email', async (req, id) => {
        const r = recipientsOf((req.body || {}).to);
        if (r.fail) return r;
        if (!emailReady()) return { fail: EMAIL_NOT_CONFIGURED };
        const out = await inTransaction(async (conn) => {
            const row = await readRow(conn, id, { lock: true });
            if (!row) return { fail: notFound(id) };
            const current = L.parseJson(row.po_decision_json);
            if (!current || current.decision !== 'rejected') return { fail: { status: 409, code: 'NOT_REJECTED', error: 'This invoice is not rejected, so there is nothing to email.' } };
            const email = L.emailOf(current, Date.now());
            if (email && email.status === 'sent') return { fail: { status: 409, code: 'EMAIL_SENT', error: `The supplier was already emailed (${email.to.join(', ')}).` } };
            if (email && email.status === 'sending') return { fail: { status: 409, code: 'EMAIL_IN_PROGRESS', error: 'The email is being sent. Reload in a moment.' } };
            const next = { ...current, email: newEmail(r.to) };
            await save(conn, id, next);
            return { row, next };
        });
        if (out.fail) return out;
        await deliver(out.row, out.next, req.userEmail);
        return answer(id);
    }));
}

module.exports = { registerInvoiceDecisionRoutes, invoiceHold };
