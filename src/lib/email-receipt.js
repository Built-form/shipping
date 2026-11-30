// ── Email receipts: the log of every email sent, and how each is confirmed ──
// email_receipts holds one row per email sent to a supplier, forwarder or
// inspector; ShipLine's Email Receipts page lists them
// (GET /api/v1/email-receipts, orders.js). confirm_via says how an email gets
// confirmed (2026-11-12_10):
//   'email'   it carries the "Confirm receipt" button: the delivery-quote
//             request, the QA sheet, and a QC visit email with no link of its
//             own. The two-step flow below. (So did the signed PI while it
//             went out as an attachment; those rows keep their button.)
//   'portal'  it carries a link into the supplier portal or a no-login magic
//             link, and NO confirm button, so the recipient is asked to do one
//             thing, not two: the PO, the signed PI, a Request to send the
//             portal can show (one that cannot goes out attached, as an
//             'email' row), the artwork request, the "a file is waiting"
//             notice, a QC visit email with an availability or schedule link,
//             JFPRO's quote request. What the recipient does through the link
//             sets confirmed_at (syncPortalReceipts).
//   'none'    a notice; nothing is asked: a PI decision, a portal approval.
// Only an 'email' row, or a 'portal' row with an action_url (the PO, the signed
// PI, the Request to send), is chased with reminders
// (src/services/receipt-reminders.js). The ready-date reminders
// ('ready_date_reminder', a 'portal' row with no action_url) are repeated by
// their own sweep, every working day (src/services/ready-date-reminders.js).
// The forwarder invoice reminder ('forwarder_invoice_reminder', the same kind
// of row) is sent once and never repeated
// (src/services/forwarder-invoice-reminders.js).
//
// The confirm button's link points at a PUBLIC, no-login endpoint (served by
// the dedicated emailReceiptApi Lambda, src/handlers/email-receipt.js) keyed by
// an unguessable token. Opening it shows a Confirm button; pressing it records
// email_receipts.confirmed_at and then redirects to a static confirmation page
// (or renders a built-in one if unset).
//
// Flow of an 'email' receipt:
//   1. send handler → createEmailReceipt() mints a token + a pending row
//   2. appendReceiptLink() embeds the link in the email body before it's sent
//   3. after the *_sends row is written, linkReceiptToSend() ties them together
//   4. supplier opens link → GET markReceiptOpened() → renderConfirmButtonHtml()
//   5. supplier clicks the button → POST markReceiptConfirmed() → redirect (or
//      renderThankYouHtml() when no static page is configured)
// Two-state on purpose: an "open" is weak (link scanners fetch GETs), a
// "confirm" is strong (a form POST a bot won't submit). Ops reads per-email
// status via GET /api/v1/email-receipts (authed, orders.js).
const crypto = require('crypto');
const log = require('./logger');
const { jportalSchema, isSourceMissing } = require('./jportal');
const { confirmReceiptsSql: confirmReadyDateReceiptsSql } = require('./ready-date-reminders');
const { confirmReceiptsSql: confirmForwarderInvoiceReceiptsSql } = require('./forwarder-invoice-reminders');

const CONFIRM_VIA = ['email', 'portal', 'none'];

/** A row's confirm_via; a row from before the column existed is 'email'. */
const confirmViaOf = row => (row && CONFIRM_VIA.includes(row.confirm_via) ? row.confirm_via : 'email');

/**
 * Whether a reminder can be sent for this row: it has the confirm button, or it
 * is a portal email whose link a reminder may repeat (action_url).
 */
const canRemind = row => confirmViaOf(row) === 'email' || (confirmViaOf(row) === 'portal' && Boolean(row.action_url));

// Path (on the shared httpApi domain) of the public confirm endpoint. Kept in
// sync with the route registered in serverless.yml + the emailReceiptApi
// handler (src/handlers/email-receipt.js).
const CONFIRM_PATH = '/api/v1/confirm-receipt';

// Absolute base URL (scheme + host) for building the confirm link. Prefers an
// explicit PUBLIC_API_BASE_URL override (e.g. a custom domain); otherwise
// derives it from the inbound request — the confirm endpoint lives on the SAME
// httpApi domain as the /email routes, so the request's own host is correct.
function apiBaseUrlFromReq(req) {
    const envBase = (process.env.PUBLIC_API_BASE_URL || '').replace(/\/+$/, '');
    if (envBase) return envBase;
    const proto = String(req.headers['x-forwarded-proto'] || 'https').split(',')[0].trim();
    const host = req.headers['x-forwarded-host'] || req.headers.host;
    return host ? `${proto}://${host}` : '';
}

function newToken() {
    return crypto.randomBytes(24).toString('hex'); // 48 hex chars — unguessable
}

// Insert a receipt row and return its token. For an 'email' receipt this is
// called just before the email body is assembled, so the token can be embedded
// in the link (and discardEmailReceipt drops the row if Front then refuses the
// email). sendTable / sendId may be given here when the send row already exists.
async function createEmailReceipt(conn, { emailType, sentTo, subject, confirmVia = 'email', actionUrl = null, sendTable = null, sendId = null }) {
    const token = newToken();
    await conn.query(
        `INSERT INTO email_receipts (token, email_type, send_table, send_id, sent_to, subject, confirm_via, action_url)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
        [
            token,
            emailType,
            sendTable || null,
            sendId || null,
            Array.isArray(sentTo) ? JSON.stringify(sentTo) : (sentTo || null),
            subject ? String(subject).slice(0, 500) : null,
            CONFIRM_VIA.includes(confirmVia) ? confirmVia : 'email',
            actionUrl ? String(actionUrl).slice(0, 1000) : null,
        ]
    );
    return token;
}

// Record an email that has ALREADY gone out with no confirm button
// (confirmVia 'portal' or 'none'), so it shows on the Email Receipts page.
// The email is sent, so a failure here is logged and never thrown.
// → the row's token, or null.
async function logSentEmail(conn, fields) {
    try {
        return await createEmailReceipt(conn, { confirmVia: 'none', ...fields });
    } catch (e) {
        log.warn('[email-receipt] a sent email was not recorded', { emailType: fields && fields.emailType, error: e.message });
        return null;
    }
}

// Front refused the email: drop the receipt minted for it, so the page lists
// only emails that went out and the reminder sweep never chases one that did
// not. Only a row no send was linked to. Never throws.
async function discardEmailReceipt(conn, token) {
    if (!token) return;
    try {
        await conn.query(
            `DELETE FROM email_receipts
              WHERE token = ? AND send_id IS NULL AND opened_at IS NULL AND confirmed_at IS NULL AND reminder_count = 0`,
            [token]
        );
    } catch (e) {
        log.warn('[email-receipt] an unsent email\'s receipt was not removed', { error: e.message });
    }
}

// After the send row is written, point the receipt at it so a click can be
// traced back to a specific send. Best-effort — a failure here must never fail
// the send itself.
async function linkReceiptToSend(conn, token, sendTable, sendId) {
    if (!token || !sendId) return;
    try {
        await conn.query(
            `UPDATE email_receipts SET send_table = ?, send_id = ? WHERE token = ?`,
            [sendTable, sendId, token]
        );
    } catch (e) { /* linkage is non-essential */ }
}

// Load the receipt a resend needs: recipients, subject, the original token
// (reused so the reminder's confirm link updates the SAME row), and whether
// it's already confirmed. Returns null for an unknown id.
async function getReceiptForResend(conn, id) {
    if (!Number.isFinite(Number(id))) return null;
    // send_table, send_id: which send the email belongs to, for a guard that
    // must look at it before a reminder goes (a payment's, in orders.js).
    const [rows] = await conn.query(
        `SELECT id, token, email_type, sent_to, subject, confirmed_at, reminder_count, confirm_via, action_url, send_table, send_id
           FROM email_receipts WHERE id = ?`,
        [Number(id)]
    );
    return rows.length ? rows[0] : null;
}

// Record a reminder that just went out: append a ledger row (the per-send
// detail the UI lists) AND bump the parent's reminder_count/last_reminder_at
// (the summary). `meta` carries what was sent + Front provenance; sentByEmail
// is null for the automated sweep, the operator for a manual resend.
async function recordReminderSend(conn, receiptId, meta = {}) {
    const id = Number(receiptId);
    await conn.query(
        `INSERT INTO email_receipt_reminders
            (email_receipt_id, reminder_number, sent_to, subject,
             front_message_uid, front_conversation_id, sent_by_email)
         VALUES (?, ?, ?, ?, ?, ?, ?)`,
        [
            id,
            Number(meta.reminderNumber) || null,
            Array.isArray(meta.sentTo) ? JSON.stringify(meta.sentTo) : (meta.sentTo || null),
            meta.subject ? String(meta.subject).slice(0, 500) : null,
            meta.frontMessageUid || null,
            meta.frontConversationId || null,
            meta.sentByEmail || null,
        ]
    );
    await conn.query(
        `UPDATE email_receipts
            SET reminder_count = reminder_count + 1,
                last_reminder_at = NOW()
          WHERE id = ?`,
        [id]
    );
}

// List the follow-up (reminder) sends for a receipt, oldest first.
async function listReminders(conn, receiptId) {
    if (!Number.isFinite(Number(receiptId))) return [];
    const [rows] = await conn.query(
        `SELECT id, email_receipt_id, reminder_number, sent_to, subject,
                front_message_uid, front_conversation_id, sent_by_email, created_at
           FROM email_receipt_reminders
          WHERE email_receipt_id = ?
          ORDER BY id ASC`,
        [Number(receiptId)]
    );
    return rows;
}

// Recipients are stored on the receipt row as a JSON array (multi-recipient
// sends) or a bare string (single). Normalise either shape to a clean string[].
function parseRecipients(sentTo) {
    if (!sentTo) return [];
    let list;
    try {
        const parsed = JSON.parse(sentTo);
        list = Array.isArray(parsed) ? parsed : [parsed];
    } catch { list = [sentTo]; }
    return list.map((a) => String(a || '').trim()).filter(Boolean);
}

// Body of a standalone reminder email (bilingual). The confirm button + opt-out
// note are added afterwards by appendReceiptLink() with the ORIGINAL token, so a
// click still lands on the same email_receipts row. `subject` is the original
// email's subject, shown so the recipient knows which email to acknowledge.
// `reminderNumber` (1-based) is shown so both sides can see how many times we've
// followed up. `portal`: the reminder of a portal email, which asks the
// recipient to open it on the portal (appendPortalLink adds the button) and
// never to confirm receipt.
function renderReminderEmailHtml(subject, reminderNumber, { portal = false } = {}) {
    const ref = subject ? esc(subject) : null;
    const n = Number(reminderNumber) > 0 ? Math.floor(Number(reminderNumber)) : null;
    return [
        '<div style="font-family:Helvetica,Arial,sans-serif;font-size:14px;color:#333;line-height:1.6;">',
        n ? `<p style="margin:0 0 12px;font-size:12px;color:#999;">Reminder #${n} · 第 ${n} 次提醒</p>` : '',
        '<p style="margin:0 0 12px;">Hello,</p>',
        '<p style="margin:0 0 12px;">This is a friendly reminder about our earlier email' ,
        ref ? ` regarding <strong>${ref}</strong>` : '',
        portal
            ? '. It is waiting for you on our supplier portal.</p>'
            : '. We would be grateful if you could confirm you have received it.</p>',
        '<p style="margin:0 0 4px;color:#555;">您好，</p>',
        '<p style="margin:0;color:#555;">这是关于我们之前' ,
        ref ? ` <strong>${ref}</strong> ` : '',
        portal
            ? '邮件的友情提醒。相关内容已发布在供应商门户，请前往门户查看，谢谢。</p>'
            : '邮件的友情提醒。如您已收到，敬请确认，谢谢。</p>',
        '</div>',
    ].join('');
}

// Append the confirm-receipt link block to an HTML email body. If no token
// (shouldn't happen) or no base URL, returns the body unchanged rather than
// embedding a broken link.
function appendReceiptLink(htmlBody, token, baseUrl) {
    const base = (baseUrl || '').replace(/\/+$/, '');
    if (!token || !base) return htmlBody || '';
    const url = `${base}${CONFIRM_PATH}/${token}`;
    const { FONT, INK, MUTED, BORDER, button } = require('./email-layout');
    const block = [
        `<div style="font-family:${FONT};font-size:13px;color:${INK};line-height:1.5;margin-top:28px;padding-top:16px;border-top:1px solid ${BORDER};">`,
        `<p style="margin:0 0 4px;">Kindly confirm you have received this email:<br><span style="color:${MUTED};">请确认您已收到此邮件：</span></p>`,
        button(url, "I've read it · 看好了"),
        `<p style="margin:0;font-size:12px;color:${MUTED};line-height:1.5;">To opt out of automated follow-up reminders for this email, please confirm receipt above.<br>如需停止接收关于此邮件的自动跟进提醒，请在上方确认收到。</p>`,
        '</div>',
    ].join('');
    return `${htmlBody || ''}${block}`;
}

// The block under a PORTAL email's reminder: the button to the portal page the
// first email pointed at, in place of the confirm button. No url → the body
// unchanged.
function appendPortalLink(htmlBody, url) {
    if (!url) return htmlBody || '';
    const { FONT, INK, MUTED, BORDER, button, linkFallback } = require('./email-layout');
    const block = [
        `<div style="font-family:${FONT};font-size:13px;color:${INK};line-height:1.5;margin-top:28px;padding-top:16px;border-top:1px solid ${BORDER};">`,
        `<p style="margin:0 0 4px;">Please open it on the supplier portal:<br><span style="color:${MUTED};">请在供应商门户中查看：</span></p>`,
        button(url, 'Go to the supplier portal / 前往供应商门户'),
        linkFallback(url),
        `<p style="margin:0;font-size:12px;color:${MUTED};line-height:1.5;">These automated reminders stop once it has been opened on the portal.<br>在门户中查看后，将不再发送关于此邮件的自动提醒。</p>`,
        '</div>',
    ].join('');
    return `${htmlBody || ''}${block}`;
}

// ── What the recipient did through a portal email's link ────────────────────
// A 'portal' email has no confirm button. Its row is confirmed (or, for a link
// a scanner could fetch, opened) from what the portal recorded AFTER the email
// went out. Shipping is not told when that happens (the portal writes its own
// tables), so the rows are brought up to date when they are read: before the
// Email Receipts page lists them, before a reminder is sent, and at the start
// of the reminder sweep. Also here: the two supplier emails JFPRO sends about
// the portal are copied in from its audit log, so the page lists them too.
//
// Each step is its own statement and its own failure: a schema that is not on
// this server (jportal, jfpro) is skipped quietly, anything else is logged.
// → { skipped } or { failed: [step names] }. Never throws.
const PORTAL_SYNC_MS = 20 * 1000;
let lastPortalSync = 0;

const JFPRO_AUDIT = 'jfpro.audit_log';
// As JFPRO's api/portal-approval-email.js sends it.
const PORTAL_APPROVAL_SUBJECT = 'Your supplier portal account is approved / 您的供应商门户账户已获批准';

const PENDING_PORTAL = `r.confirm_via = 'portal' AND r.confirmed_at IS NULL`;

// Emails the scheduled sweep never reminds about, whichever way they went out
// (a portal link, or attached with the confirm button): a payment sent to a
// supplier (docs/payment-proof-send.md; the user chose no automatic reminders
// for these, 2026-11-16). By type, not by send table, so a receipt minted
// before its send row exists is left alone too. The manual "Send reminder"
// still works for them. The names are literals, inlined into the sweep's SQL.
const NEVER_SWEPT_TYPES = ['payment_proof'];

// The portal emails that are chased (they store an action_url), by the send
// table their receipt names, with the sync step that confirms each. A step that
// failed this run leaves its emails unchased (receipt-reminders.js).
const CHASED_PORTAL_STEPS = {
    purchase_order_document_sends: 'po_viewed',
    purchase_order_signed_pi_sends: 'signed_pi_viewed',
    // Only the sends that went out as a portal link: a forwarder quote, and a
    // Request to send that fell back to attachments, keep the confirm button
    // (confirm_via 'email') and are chased as before.
    draft_container_document_sends: 'request_viewed',
};

// A supplier's own uploads through the portal that answer a Request to send
// (docs/request-to-send-portal.md, "Email Receipts"): FROM … WHERE … for a
// packing list (`pl`) and for an invoice (`ci`), each row aliased `u`, to be
// read beside `r` (the email's receipt) and `d` (the request's document).
//
// An upload counts when all of this holds:
//   - it was sent to our team (any status but a draft never sent, or one the
//     supplier discarded) AFTER the email went out;
//   - it is for the request's shipment: the container or shipment our team
//     filed it on, or, while they have not decided, the one shipping's own
//     check matched it to with confidence. A packing list names a booked
//     container by its reference and a draft by its registry row
//     (draft_containers.id); an invoice names the shipment's id;
//   - it came from someone who could see the request: the uploader's suppliers
//     (supplier_id, or the whole group in group_supplier_ids) include a live
//     supplier named EXACTLY as the request's, the portal's own rule for
//     listing it.
// The supplier is never asked which shipment an upload is for, so an upload
// that matched nothing confirms nothing until our team file it.
function requestUploadSources(jp) {
    const BIN = 'COLLATE utf8mb4_0900_bin';
    const sentAfter = `u.status NOT IN ('draft', 'discarded')
                   AND u.submitted_at >= r.created_at`;
    const canSeeRequest = `EXISTS (SELECT 1 FROM suppliers sup
                                WHERE sup.deleted_at IS NULL
                                  AND CONVERT(sup.name USING utf8mb4) ${BIN} = CONVERT(d.supplier USING utf8mb4) ${BIN}
                                  AND (u.supplier_id = sup.id OR JSON_CONTAINS(COALESCE(u.group_supplier_ids, JSON_ARRAY()), CAST(sup.id AS JSON))))`;
    const reference = '(SELECT sh.reference FROM shipments sh WHERE sh.id = d.shipment_id)';
    const draftRows = '(SELECT dc.id FROM draft_containers dc WHERE dc.shipment_id = d.shipment_id OR dc.name = d.draft_container_name)';
    return {
        pl: `${jp}.pl_submissions u
                 WHERE ${sentAfter}
                   AND (   (u.confirmed_kind = 'booked' AND u.confirmed_container_number = ${reference})
                        OR (u.confirmed_kind = 'draft' AND u.confirmed_draft_id IN ${draftRows})
                        OR (u.confirmed_kind IS NULL AND u.match_confidence = 'confident' AND u.suggested_kind = 'booked' AND u.suggested_container_number = ${reference})
                        OR (u.confirmed_kind IS NULL AND u.match_confidence = 'confident' AND u.suggested_kind = 'draft' AND u.suggested_draft_id IN ${draftRows}))
                   AND ${canSeeRequest}`,
        ci: `${jp}.ci_submissions u
                 WHERE ${sentAfter}
                   AND (   u.confirmed_shipment_id = d.shipment_id
                        OR (u.confirmed_shipment_id IS NULL AND u.match_confidence = 'confident' AND u.suggested_shipment_id = d.shipment_id))
                   AND ${canSeeRequest}`,
    };
}

// ── When a Request to send is no longer worth chasing ───────────────────────
// Its email is chased until the supplier answers it (above), and also stops,
// with nothing confirmed, once chasing would be noise
// (docs/request-to-send-portal.md, "When reminders stop"):
//   'superseded'  a later version of the same request has been emailed: the
//                 rule that makes that later send an update (resolveUpdate,
//                 src/services/request-to-send-portal.js), read the other way;
//   'shipped'     the shipment has left;
//   'documents'   its packing list and its invoice are both filed.
// The last two are the supplier portal's own rule for "this request is done"
// (jportal src/handlers/sentDocuments.js, supplierQuoteProgressSql): the two
// change together. Both ways a request goes out are covered, the link and the
// attachments. A forwarder's quote, and every other kind of email, has no such
// end. A reminder sent by hand (the resend route) is never stopped by this.
const REMINDERS_STOPPED = ['superseded', 'shipped', 'documents'];

// The reason as SQL, read beside `r` (an email_receipts row): one of
// REMINDERS_STOPPED, or NULL while the email is still to be chased.
function requestRemindersStoppedSql() {
    const letters = column => `REGEXP_REPLACE(LOWER(CONVERT(${column} USING utf8mb4)), '[^[:alnum:]]', '')`;
    // The supplier's name as typed on a filed document: letters and digits
    // only, as the portal compares them (the rows often belong to different
    // supplier records of one company).
    const sameSupplier = column => `${letters(column)} = ${letters('d.supplier')} AND ${letters('d.supplier')} <> ''`;
    return `(SELECT CASE
                 WHEN EXISTS (SELECT 1 FROM draft_container_documents n
                               WHERE n.type = 'supplier-quote' AND n.deleted_at IS NULL
                                 AND n.id <> d.id AND n.version > d.version
                                 AND n.supplier <=> d.supplier
                                 AND (n.draft_container_name = d.draft_container_name
                                      OR (n.shipment_id IS NOT NULL AND n.shipment_id = d.shipment_id))
                                 AND EXISTS (SELECT 1 FROM draft_container_document_sends ns
                                              WHERE ns.draft_container_document_id = n.id))
                 THEN 'superseded'
                 WHEN EXISTS (SELECT 1 FROM shipments sh
                               WHERE sh.id = d.shipment_id AND sh.stage IN ('IN_TRANSIT', 'ARRIVED', 'CLOSED'))
                   OR EXISTS (SELECT 1 FROM orders o
                               WHERE o.shipment_id = d.shipment_id AND o.deleted_at IS NULL
                                 AND o.status IN ('ON_SEA', 'ON_AIR', 'ARRIVED_AT_WAREHOUSE', 'RECEIVED', 'PARTIALLY_RECEIVED'))
                 THEN 'shipped'
                 WHEN EXISTS (SELECT 1 FROM packing_lists pl
                               WHERE pl.deleted_at IS NULL AND pl.container_kind = 'booked'
                                 AND pl.container_number = (SELECT sh.reference FROM shipments sh WHERE sh.id = d.shipment_id)
                                 AND ${sameSupplier('pl.supplier_name')})
                  AND EXISTS (SELECT 1 FROM shipment_payment_documents c
                               WHERE c.deleted_at IS NULL AND c.doc_kind = 'balance_invoice'
                                 AND c.shipment_id = d.shipment_id
                                 AND ${sameSupplier('c.supplier_name')})
                 THEN 'documents'
             END
               FROM draft_container_document_sends s
               JOIN draft_container_documents d ON d.id = s.draft_container_document_id
              WHERE r.send_table = 'draft_container_document_sends' AND s.id = r.send_id
                AND d.type = 'supplier-quote')`;
}

/**
 * Why the automatic reminders of a receipt row stopped (its `reminders_stopped`,
 * as selectEmailReceipts reads it), or null: still chased, never chased, or
 * confirmed (nothing was left to stop).
 */
function remindersStoppedOf(row) {
    if (!row || row.confirmed_at || !canRemind(row)) return null;
    return REMINDERS_STOPPED.includes(row.reminders_stopped) ? row.reminders_stopped : null;
}

// MySQL: a table or column of that rule is not on this server, or not for this
// login (1054 unknown column, with the "source missing" set of ./jportal).
const RULE_NOT_THERE = new Set([1049, 1054, 1142, 1143, 1146]);

/**
 * Runs `build(reason)`, a statement over `email_receipts r` that uses
 * requestRemindersStoppedSql(). A server that cannot answer the rule (a
 * migration behind) is asked again with `build(null)`: the statement as it was
 * before the rule existed. Any other fault is thrown.
 */
async function queryWithRemindersStopped(conn, build, params = []) {
    try {
        return await conn.query(build(requestRemindersStoppedSql()), params);
    } catch (e) {
        if (!RULE_NOT_THERE.has(e && e.errno)) throw e;
        log.warn('[email-receipt] when a Request to send stops being chased cannot be read here; every one is chased as before', { errno: e.errno });
        return conn.query(build(null), params);
    }
}

const RECEIPT_COLUMNS = `id, email_type, send_table, send_id, sent_to, subject,
                created_at, opened_at, open_count, confirmed_at, confirmed_ip, confirmed_user_agent,
                reminder_count, last_reminder_at, confirm_via, action_url`;

/**
 * The receipt rows the Email Receipts routes answer with (no token: it is a
 * capability, not data), each with `reminders_stopped`. `tail` is the trusted
 * rest of the statement (WHERE / ORDER BY / LIMIT, columns unqualified).
 */
async function selectEmailReceipts(conn, tail, params = []) {
    const [rows] = await queryWithRemindersStopped(
        conn,
        reason => `SELECT ${RECEIPT_COLUMNS}, ${reason || 'NULL'} AS reminders_stopped
                     FROM email_receipts r
                     ${tail}`,
        params
    );
    return rows;
}

function portalSyncSteps(jp) {
    // The emailed version, or a later version of the same PO: a supplier who
    // downloaded v3 is not chased about the email for v2.
    const poView = `${jp}.po_document_views v
                 WHERE v.purchase_order_id = d.purchase_order_id
                   AND v.purchase_order_document_id >= d.id
                   AND v.last_viewed_at >= r.created_at`;
    // The emailed signed PI, or a later one of the same PO, for the same reason.
    const signedPiView = `${jp}.signed_pi_views v
                 WHERE v.purchase_order_id = d.purchase_order_id
                   AND v.purchase_order_signed_pi_id >= d.id
                   AND v.last_viewed_at >= r.created_at`;
    // The emailed Request to send, or a later version of it for the same
    // container and supplier (docs/request-to-send-portal.md): a supplier who
    // downloaded v3 is not chased about the email for v2.
    const requestView = `${jp}.supplier_quote_views v
                 WHERE v.last_viewed_at >= r.created_at
                   AND v.draft_container_document_id IN (
                       SELECT d2.id FROM draft_container_documents d2
                        WHERE d2.type = 'supplier-quote'
                          AND d2.draft_container_name = d.draft_container_name
                          AND d2.supplier <=> d.supplier
                          AND d2.id >= d.id)`;
    const { pl: requestPl, ci: requestCi } = requestUploadSources(jp);
    const artworkTick = `artwork_confirmations c
                 WHERE c.purchase_order_id = q.purchase_order_id
                   AND c.created_at >= r.created_at
                   AND (c.request_id = q.id OR JSON_CONTAINS(q.order_ids, CAST(c.order_id AS JSON)))`;
    const fileView = `${jp}.file_transfer_views v
                 WHERE v.transfer_id = r.send_id AND v.viewer_kind = 'supplier'`;
    const availabilityAnswer = `${jp}.qc_availability_requests a
                 WHERE a.visit_id = s.visit_id AND a.party = s.audience
                   AND a.answered_at >= r.created_at`;
    const paymentView = `${jp}.payment_views v
                 WHERE v.supplier_payment_id = s.supplier_payment_id
                   AND v.last_viewed_at >= r.created_at`;
    const forwarderEvent = `${jp}.forwarder_payment_events e
                 WHERE e.supplier_payment_id = s.supplier_payment_id
                   AND e.forwarder_id = s.forwarder_id
                   AND e.created_at >= r.created_at`;
    // The container email (docs/forwarder-containers.md): what THAT forwarder
    // sent for THAT container on the portal at or after the email went
    // (n.sent_at, not the row's own start: the row is written before Front is
    // called). A number or dates as soon as they are sent; a file only once it
    // has arrived (sent_at), never when its upload address was asked for.
    const containerDetails = `${jp}.forwarder_container_details d
                 WHERE d.shipment_id = n.shipment_id AND d.forwarder_id = n.forwarder_id
                   AND d.created_at >= n.sent_at`;
    const containerUpload = `${jp}.forwarder_uploads u
                 WHERE u.shipment_id = n.shipment_id AND u.forwarder_id = n.forwarder_id
                   AND u.sent_at IS NOT NULL AND u.sent_at >= n.sent_at`;
    return [
        // The PO email: a supplier's user opened that PDF on the portal.
        ['po_viewed', `
            UPDATE email_receipts r
              JOIN purchase_order_document_sends s ON s.id = r.send_id
              JOIN purchase_order_documents d ON d.id = s.purchase_order_document_id
               SET r.confirmed_at = (SELECT MIN(IF(v.first_viewed_at >= r.created_at, v.first_viewed_at, v.last_viewed_at))
                                       FROM ${poView})
             WHERE ${PENDING_PORTAL} AND r.send_table = 'purchase_order_document_sends'
               AND EXISTS (SELECT 1 FROM ${poView})`],
        // The signed PI email: a supplier's user opened that file on the portal.
        ['signed_pi_viewed', `
            UPDATE email_receipts r
              JOIN purchase_order_signed_pi_sends s ON s.id = r.send_id
              JOIN purchase_order_signed_pis d ON d.id = s.purchase_order_signed_pi_id
               SET r.confirmed_at = (SELECT MIN(IF(v.first_viewed_at >= r.created_at, v.first_viewed_at, v.last_viewed_at))
                                       FROM ${signedPiView})
             WHERE ${PENDING_PORTAL} AND r.send_table = 'purchase_order_signed_pi_sends'
               AND EXISTS (SELECT 1 FROM ${signedPiView})`],
        // The Request to send email that went out as a portal link: a
        // supplier's user opened its PDF or CSV on the portal.
        ['request_viewed', `
            UPDATE email_receipts r
              JOIN draft_container_document_sends s ON s.id = r.send_id
              JOIN draft_container_documents d ON d.id = s.draft_container_document_id
               SET r.confirmed_at = (SELECT MIN(IF(v.first_viewed_at >= r.created_at, v.first_viewed_at, v.last_viewed_at))
                                       FROM ${requestView})
             WHERE ${PENDING_PORTAL} AND r.send_table = 'draft_container_document_sends'
               AND EXISTS (SELECT 1 FROM ${requestView})`],
        // ... or the supplier answered it without opening the file: they
        // uploaded a packing list, or an invoice, for that shipment through the
        // portal after the email went out (requestUploadSources). Doing what
        // the email asks for is as good a sign as reading it, and they are not
        // chased after it.
        ['request_pl_uploaded', `
            UPDATE email_receipts r
              JOIN draft_container_document_sends s ON s.id = r.send_id
              JOIN draft_container_documents d ON d.id = s.draft_container_document_id
               SET r.confirmed_at = (SELECT MIN(u.submitted_at) FROM ${requestPl})
             WHERE ${PENDING_PORTAL} AND r.send_table = 'draft_container_document_sends'
               AND d.type = 'supplier-quote'
               AND EXISTS (SELECT 1 FROM ${requestPl})`],
        ['request_ci_uploaded', `
            UPDATE email_receipts r
              JOIN draft_container_document_sends s ON s.id = r.send_id
              JOIN draft_container_documents d ON d.id = s.draft_container_document_id
               SET r.confirmed_at = (SELECT MIN(u.submitted_at) FROM ${requestCi})
             WHERE ${PENDING_PORTAL} AND r.send_table = 'draft_container_document_sends'
               AND d.type = 'supplier-quote'
               AND EXISTS (SELECT 1 FROM ${requestCi})`],
        // The artwork request: the supplier ticked one of its items, through
        // the link or signed in.
        ['artwork_ticked', `
            UPDATE email_receipts r
              JOIN artwork_confirmation_requests q ON q.id = r.send_id
               SET r.confirmed_at = (SELECT MIN(c.created_at) FROM ${artworkTick})
             WHERE ${PENDING_PORTAL} AND r.send_table = 'artwork_confirmation_requests'
               AND EXISTS (SELECT 1 FROM ${artworkTick})`],
        // The "a file is waiting" notice: a supplier's user opened the file.
        ['file_opened', `
            UPDATE email_receipts r
               SET r.confirmed_at = (SELECT MIN(v.first_viewed_at) FROM ${fileView})
             WHERE ${PENDING_PORTAL} AND r.send_table = 'file_transfers'
               AND EXISTS (SELECT 1 FROM ${fileView})`],
        // A QC visit email with a link: the party answered the availability
        // page (a form they submit: confirmed) ...
        ['qc_availability_answered', `
            UPDATE email_receipts r
              JOIN qc_visit_sends s ON s.id = r.send_id
               SET r.confirmed_at = (SELECT MIN(a.answered_at) FROM ${availabilityAnswer})
             WHERE ${PENDING_PORTAL} AND r.send_table = 'qc_visit_sends'
               AND EXISTS (SELECT 1 FROM ${availabilityAnswer})`],
        // ... or the schedule page was fetched (a GET a mail scanner makes
        // too: opened, never confirmed).
        ['qc_schedule_opened', `
            UPDATE email_receipts r
              JOIN qc_visit_sends s ON s.id = r.send_id
              JOIN qc_visit_links l ON l.id = s.schedule_link_id
               SET r.opened_at = IF(l.first_opened_at >= r.created_at, l.first_opened_at, l.last_opened_at),
                   r.open_count = GREATEST(r.open_count, 1)
             WHERE ${PENDING_PORTAL} AND r.send_table = 'qc_visit_sends' AND r.opened_at IS NULL
               AND l.last_opened_at >= r.created_at`],
        // JFPRO's quote request: the supplier answered it on the portal.
        ['quote_answered', `
            UPDATE email_receipts r
              JOIN ${JFPRO_AUDIT} a ON a.id = r.send_id
              JOIN ${jp}.quote_requests q ON q.id = a.entity_id
               SET r.confirmed_at = q.answered_at
             WHERE ${PENDING_PORTAL} AND r.send_table = '${JFPRO_AUDIT}' AND r.email_type = 'quote_request'
               AND q.answered_at IS NOT NULL`],
        // A payment sent as a portal link (docs/payment-proof-send.md): a
        // supplier's user opened that payment's proof on the portal after the
        // email (the portal's own payment_views, written for a proof opened
        // and for nothing else: arriving from the email's link is not one).
        ['payment_viewed', `
            UPDATE email_receipts r
              JOIN supplier_payment_sends s ON s.id = r.send_id
               SET r.confirmed_at = (SELECT MIN(IF(v.first_viewed_at >= r.created_at, v.first_viewed_at, v.last_viewed_at))
                                       FROM ${paymentView})
             WHERE ${PENDING_PORTAL} AND r.send_table = 'supplier_payment_sends' AND s.notice_kind <> 'forwarder'
               AND EXISTS (SELECT 1 FROM ${paymentView})`],
        // A payment sent to a FORWARDER ("A forwarder's payment" in
        // docs/payment-proof-send.md): that forwarder opened its proof or
        // pressed Acknowledge on the portal after the email (the portal's
        // forwarder_payment_events). By forwarder id: what a forwarder the
        // payment used to belong to did, or a supplier's user, confirms
        // nothing. It says they did something with it since this email, not
        // that the payment is unchanged since.
        ['forwarder_payment_seen', `
            UPDATE email_receipts r
              JOIN supplier_payment_sends s ON s.id = r.send_id
               SET r.confirmed_at = (SELECT MIN(e.created_at) FROM ${forwarderEvent})
             WHERE ${PENDING_PORTAL} AND r.send_table = 'supplier_payment_sends' AND s.notice_kind = 'forwarder'
               AND EXISTS (SELECT 1 FROM ${forwarderEvent})`],
        // The freight quote request: the forwarder (or staff for them) answered.
        ['freight_quote_answered', `
            UPDATE email_receipts r
              JOIN freight_quote_requests q ON q.id = r.send_id
               SET r.confirmed_at = q.answered_at
             WHERE ${PENDING_PORTAL} AND r.send_table = 'freight_quote_requests'
               AND r.email_type = 'freight_quote_request' AND q.answered_at IS NOT NULL`],
        // The freight booking request: the forwarder confirmed or declined it.
        ['freight_booking_answered', `
            UPDATE email_receipts r
              JOIN freight_bookings b ON b.id = r.send_id
               SET r.confirmed_at = b.responded_at
             WHERE ${PENDING_PORTAL} AND r.send_table = 'freight_bookings'
               AND r.email_type = 'freight_booking_request' AND b.responded_at IS NOT NULL`],
        // The price request for stock movements added to a freight request
        // later: every movement on the request now carries a price, the newest
        // of them given after the email went.
        ['freight_movements_priced', `
            UPDATE email_receipts r
               SET r.confirmed_at = (SELECT MAX(m.priced_at) FROM freight_stock_movements m
                                      WHERE m.request_id = r.send_id AND m.deleted_at IS NULL)
             WHERE ${PENDING_PORTAL} AND r.send_table = 'freight_quote_requests'
               AND r.email_type = 'freight_movement_request'
               AND EXISTS (SELECT 1 FROM freight_stock_movements m
                            WHERE m.request_id = r.send_id AND m.deleted_at IS NULL AND m.priced_at >= r.created_at)
               AND NOT EXISTS (SELECT 1 FROM freight_stock_movements m
                                WHERE m.request_id = r.send_id AND m.deleted_at IS NULL AND m.price IS NULL)`],
        // The container email: that forwarder sent the container's number or
        // dates, or a file, on the portal after it. The earlier of the two.
        ['forwarder_container_answered', `
            UPDATE email_receipts r
              JOIN freight_container_notices n ON n.id = r.send_id
               SET r.confirmed_at = COALESCE(
                       LEAST((SELECT MIN(d.created_at) FROM ${containerDetails}),
                             (SELECT MIN(u.sent_at) FROM ${containerUpload})),
                       (SELECT MIN(d.created_at) FROM ${containerDetails}),
                       (SELECT MIN(u.sent_at) FROM ${containerUpload}))
             WHERE ${PENDING_PORTAL} AND r.send_table = 'freight_container_notices' AND n.sent_at IS NOT NULL
               AND (EXISTS (SELECT 1 FROM ${containerDetails}) OR EXISTS (SELECT 1 FROM ${containerUpload}))`],
        // The ready-date reminders of one supplier
        // (docs/ready-date-reminders.md): none of the lines they asked about
        // is waiting for a date any more. Also closes the chase.
        ['ready_dates_added', confirmReadyDateReceiptsSql()],
        // The forwarder invoice reminder
        // (docs/forwarder-invoice-reminders.md): that forwarder has an invoice
        // on the portal for every container the email asked about.
        ['forwarder_invoices_sent', confirmForwarderInvoiceReceiptsSql(jp)],
    ];
}

// JFPRO's supplier emails about the portal, from its audit log: the approval
// email ('approval_email_sent', stored cut to the column's 16 characters) and
// the quote-request email ('email_sent' on a quote_request). One receipt per
// audit row: the token is derived from the row's id, so a second import of the
// same row is refused by the unique key. Such a token opens nothing: the
// confirm endpoint answers 'email' receipts only.
async function importJfproEmails(conn) {
    const [[{ last }]] = await conn.query(
        `SELECT COALESCE(MAX(send_id), 0) AS last FROM email_receipts WHERE send_table = ?`,
        [JFPRO_AUDIT]
    );
    await conn.query(
        `INSERT IGNORE INTO email_receipts
                (token, email_type, send_table, send_id, sent_to, subject, confirm_via, created_at)
         SELECT SHA2(CONCAT('jfpro-audit:', a.id), 256),
                IF(a.entity_type = 'portal_user', 'portal_approval', 'quote_request'),
                ?, a.id,
                JSON_UNQUOTE(JSON_EXTRACT(a.after_json, '$.to')),
                LEFT(COALESCE(JSON_UNQUOTE(JSON_EXTRACT(a.after_json, '$.subject')),
                              IF(a.entity_type = 'portal_user', ?, NULL)), 500),
                IF(a.entity_type = 'portal_user', 'none', 'portal'),
                a.created_at
           FROM ${JFPRO_AUDIT} a
          WHERE a.id > ?
            AND ((a.entity_type = 'portal_user' AND a.action LIKE 'approval_email_s%')
              OR (a.entity_type = 'quote_request' AND a.action = 'email_sent'))
          ORDER BY a.id`,
        [JFPRO_AUDIT, PORTAL_APPROVAL_SUBJECT, Number(last) || 0]
    );
}

async function syncPortalReceipts(conn, { maxAgeMs = PORTAL_SYNC_MS } = {}) {
    if (maxAgeMs > 0 && Date.now() - lastPortalSync < maxAgeMs) return { skipped: true, failed: [] };
    lastPortalSync = Date.now();
    const failed = [];
    const run = async (name, fn) => {
        try {
            await fn();
        } catch (e) {
            failed.push(name);
            if (!isSourceMissing(e)) log.warn('[email-receipt] portal sync step failed', { step: name, error: e.message, errno: e.errno });
        }
    };
    await run('jfpro_emails', () => importJfproEmails(conn));
    let steps = [];
    try {
        steps = portalSyncSteps(jportalSchema());
    } catch (e) {
        // JPORTAL_DB_SCHEMA is not a plain identifier: nothing can be read.
        log.warn('[email-receipt] portal sync skipped', { error: e.message });
        return { failed: ['po_viewed', 'signed_pi_viewed', 'request_viewed', 'request_pl_uploaded', 'request_ci_uploaded', 'artwork_ticked', 'file_opened', 'qc_availability_answered', 'qc_schedule_opened', 'quote_answered', 'payment_viewed', 'forwarder_payment_seen', 'freight_quote_answered', 'freight_booking_answered', 'freight_movements_priced', 'forwarder_container_answered', 'ready_dates_added', 'forwarder_invoices_sent', ...failed] };
    }
    for (const [name, sql] of steps) await run(name, () => conn.query(sql));
    return { failed };
}

const TOKEN_RE = /^[a-f0-9]{16,128}$/;

// Only an 'email' receipt has a confirm link: a token of any other row (never
// emailed, or derived from a JFPRO audit id) is answered as unknown.
//
// Record a landing-page view (the GET). WEAK signal: automated email security
// scanners (Microsoft Safe Links, Mimecast, Proofpoint…) fetch links too, so an
// "open" may be a bot rather than the recipient. Stamps opened_at once and bumps
// open_count. Returns the receipt row (with `alreadyConfirmed`) so the landing
// page can show context, or null if the token is unknown/malformed.
async function markReceiptOpened(conn, token) {
    if (typeof token !== 'string' || !TOKEN_RE.test(token)) return null;
    const [rows] = await conn.query(
        `SELECT id, token, email_type, subject, sent_to, opened_at, open_count, confirmed_at
           FROM email_receipts WHERE token = ? AND confirm_via = 'email'`,
        [token]
    );
    if (!rows.length) return null;
    const row = rows[0];
    await conn.query(
        `UPDATE email_receipts
            SET opened_at = COALESCE(opened_at, NOW()),
                open_count = open_count + 1
          WHERE id = ?`,
        [row.id]
    );
    return { ...row, alreadyConfirmed: !!row.confirmed_at };
}

// Record a confirmation (the POST from the button press). STRONG signal — a
// scanner issues GETs, not form POSTs, so this can't be tripped by link
// pre-fetching. Idempotent: the first confirmation stamps confirmed_at + IP/UA;
// later ones leave those untouched. Returns the receipt row (with
// `alreadyConfirmed`), or null if the token is unknown/malformed.
async function markReceiptConfirmed(conn, token, { userAgent, ip } = {}) {
    if (typeof token !== 'string' || !TOKEN_RE.test(token)) return null;
    const [rows] = await conn.query(
        `SELECT id, token, email_type, subject, sent_to, confirmed_at
           FROM email_receipts WHERE token = ? AND confirm_via = 'email'`,
        [token]
    );
    if (!rows.length) return null;
    const row = rows[0];
    const alreadyConfirmed = !!row.confirmed_at;
    await conn.query(
        `UPDATE email_receipts
            SET confirmed_at = COALESCE(confirmed_at, NOW()),
                confirmed_user_agent = COALESCE(confirmed_user_agent, ?),
                confirmed_ip = COALESCE(confirmed_ip, ?)
          WHERE id = ?`,
        [
            userAgent ? String(userAgent).slice(0, 500) : null,
            ip ? String(ip).slice(0, 64) : null,
            row.id,
        ]
    );
    return { ...row, alreadyConfirmed };
}

function esc(s) {
    return String(s == null ? '' : s)
        .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;');
}

// Full server-rendered confirmation page. `receipt` may be null (unknown token).
function renderThankYouHtml(receipt) {
    const known = !!receipt;
    const subject = receipt && receipt.subject ? esc(receipt.subject) : null;
    const title = known ? 'Thank you for confirming' : 'Link not recognised';
    const heading = known ? 'Thank you for confirming' : 'This link is not valid';
    const zhHeading = known ? '感谢您的确认' : '此链接无效';
    const message = known
        ? 'We have recorded that you received this email. There is nothing more you need to do — you can close this window.'
        : 'This confirmation link is invalid or has expired. You can close this window.';
    const zhMessage = known
        ? '我们已记录您收到此邮件。您无需再做任何操作，可以关闭此窗口。'
        : '此确认链接无效或已过期。您可以关闭此窗口。';
    const icon = known ? '&#10003;' : '&#33;'; // check mark / exclamation
    const accent = known ? '#16a34a' : '#b45309';
    return [
        '<!doctype html>',
        '<html lang="en"><head>',
        '<meta charset="utf-8">',
        '<meta name="viewport" content="width=device-width, initial-scale=1">',
        `<title>${esc(title)}</title>`,
        '</head>',
        '<body style="margin:0;background:#f3f4f6;font-family:-apple-system,BlinkMacSystemFont,\'Segoe UI\',Helvetica,Arial,sans-serif;color:#111827;">',
        '<div style="max-width:520px;margin:0 auto;padding:48px 20px;">',
        '<div style="background:#ffffff;border-radius:14px;box-shadow:0 1px 3px rgba(0,0,0,0.08);padding:40px 32px;text-align:center;">',
        `<div style="width:64px;height:64px;border-radius:50%;background:${accent};color:#ffffff;font-size:34px;line-height:64px;margin:0 auto 20px;">${icon}</div>`,
        `<h1 style="margin:0 0 4px;font-size:22px;">${esc(heading)}</h1>`,
        `<div style="margin:0 0 12px;font-size:17px;color:#374151;">${esc(zhHeading)}</div>`,
        `<p style="margin:0;font-size:15px;color:#4b5563;line-height:1.6;">${esc(message)}</p>`,
        `<p style="margin:8px 0 0;font-size:14px;color:#6b7280;line-height:1.7;">${esc(zhMessage)}</p>`,
        subject ? `<p style="margin:20px 0 0;font-size:13px;color:#9ca3af;">Re: ${subject}</p>` : '',
        '</div>',
        '<p style="text-align:center;margin:24px 0 0;font-size:12px;color:#9ca3af;">JFA Medical Ltd.</p>',
        '</div>',
        '</body></html>',
    ].join('');
}

// Landing page rendered on GET: a single "Confirm receipt" button that POSTs
// back to `actionUrl` (the same /confirm-receipt/{token} path). Requiring the
// POST is what makes confirmation trustworthy — scanners follow the GET link
// but don't submit the form. Unknown token → neutral "not recognised" page;
// already-confirmed → the thank-you page (no second confirm needed).
function renderConfirmButtonHtml(receipt, actionUrl) {
    if (!receipt) return renderThankYouHtml(null);
    if (receipt.alreadyConfirmed) return renderThankYouHtml(receipt);
    const subject = receipt.subject ? esc(receipt.subject) : null;
    return [
        '<!doctype html>',
        '<html lang="en"><head>',
        '<meta charset="utf-8">',
        '<meta name="viewport" content="width=device-width, initial-scale=1">',
        '<title>Confirm receipt · 确认收到</title>',
        '</head>',
        '<body style="margin:0;background:#f3f4f6;font-family:-apple-system,BlinkMacSystemFont,\'Segoe UI\',Helvetica,Arial,sans-serif;color:#111827;">',
        '<div style="max-width:520px;margin:0 auto;padding:48px 20px;">',
        '<div style="background:#ffffff;border-radius:14px;box-shadow:0 1px 3px rgba(0,0,0,0.08);padding:40px 32px;text-align:center;">',
        '<h1 style="margin:0 0 4px;font-size:22px;">Confirm receipt</h1>',
        '<div style="margin:0 0 12px;font-size:17px;color:#374151;">确认收到</div>',
        '<p style="margin:0 0 6px;font-size:15px;color:#4b5563;line-height:1.6;">Please confirm you have received this email by clicking the button below.</p>',
        '<p style="margin:0 0 24px;font-size:14px;color:#6b7280;line-height:1.7;">请点击下方按钮确认您已收到此邮件。</p>',
        `<form method="POST" action="${esc(actionUrl)}">`,
        '<button type="submit" style="background:#0b6bcb;color:#ffffff;border:none;cursor:pointer;padding:13px 26px;border-radius:6px;font-weight:600;font-size:15px;">I\'ve read it · 看好了</button>',
        '</form>',
        subject ? `<p style="margin:24px 0 0;font-size:13px;color:#9ca3af;">Re: ${subject}</p>` : '',
        '</div>',
        '<p style="text-align:center;margin:24px 0 0;font-size:12px;color:#9ca3af;">JFA Medical Ltd.</p>',
        '</div>',
        '</body></html>',
    ].join('');
}

module.exports = {
    CONFIRM_PATH,
    CONFIRM_VIA,
    confirmViaOf,
    canRemind,
    apiBaseUrlFromReq,
    createEmailReceipt,
    logSentEmail,
    discardEmailReceipt,
    linkReceiptToSend,
    appendReceiptLink,
    appendPortalLink,
    CHASED_PORTAL_STEPS,
    NEVER_SWEPT_TYPES,
    portalSyncSteps,
    requestUploadSources,
    REMINDERS_STOPPED,
    requestRemindersStoppedSql,
    remindersStoppedOf,
    queryWithRemindersStopped,
    selectEmailReceipts,
    syncPortalReceipts,
    getReceiptForResend,
    recordReminderSend,
    listReminders,
    renderReminderEmailHtml,
    parseRecipients,
    markReceiptOpened,
    markReceiptConfirmed,
    renderConfirmButtonHtml,
    renderThankYouHtml,
};
