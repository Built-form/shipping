'use strict';

// Forwarder invoice reminders (docs/forwarder-invoice-reminders.md). The pure
// rules only, no database and no clock: which containers are due, what counts
// as an invoice already sent, how they are grouped into one email per
// forwarder, and the fixed block under the template body. The sweep that
// reads, sends and records is src/services/forwarder-invoice-reminders.js.
//
// A container is DUE for one forwarder when all of this holds:
//   - the forwarder is attached to it: it holds its freight, delivery or
//     customs (a full row of portal_forwarder_containers_v, so the container
//     is real and on that forwarder's portal page). Each company bills its own
//     part, so each is asked for its own invoice. A forwarder that sees the
//     container for a payment only cannot upload, and is never asked;
//   - its ETA is today or later, and at most DAYS_BEFORE_ETA days away;
//   - it has not arrived;
//   - that forwarder has no invoice for it on the portal: sent, not taken
//     back, and not sent back by our team (one waiting for our team counts);
//   - our team have not filed that forwarder's invoice on the container
//     themselves (invoiceHeld: the INVOICES tab's own rule for "this upload is
//     the forwarder's"), read by the sweep.
//
// REPEATED EVERY OTHER DAY (the user, 2026-12-01): while a forwarder has a
// container that is due, it is emailed again every REPEAT_DAYS days, one email
// covering everything of theirs that is due that day. It stops, per container,
// the moment one of the conditions above no longer holds: the invoice is on
// the portal, our team filed it, the container arrived, or its ETA passed.
// The pace is per FORWARDER (the sweep's claim, MIN_GAP_HOURS), not per
// container, so a forwarder with containers that became due on different days
// still gets one email every other day, not one a day.
//
// ON HOLD (the user, 2026-11-30, "until further notice"): every email goes to
// HOLD_INBOX instead of the forwarder's contacts. Set HOLD_INBOX to null to
// send to forwarders.

const { FONT, INK, MUTED, BORDER, CODE_BG, BLUE, escapeHtml, button, linkFallback, small } = require('./email-layout');
const { containerUrl } = require('./forwarder-containers');
const { isWeekend, fill } = require('./ready-date-reminders');

/** How long before a container's ETA its forwarders are asked for their invoice. */
const DAYS_BEFORE_ETA = 14;

/**
 * Where EVERY email of this sweep goes while it is on hold, instead of the
 * forwarder's contacts (the user, 2026-11-30: "only go to the dev inbox until
 * further notice"). null = no hold: forwarders are emailed.
 *
 * A held copy names who it would have gone to, pre-approves nobody on the
 * portal, is kept off the Email Receipts page, and is paced apart from real
 * sends: once the hold is lifted, each forwarder is asked on the next run
 * about whatever is still due then, as a first email.
 */
const HOLD_INBOX = 'dev@built-form.co.uk';

/** A forwarder that still owes an invoice is emailed again every this many days. */
const REPEAT_DAYS = 2;

/**
 * At most one email per forwarder in this many hours: REPEAT_DAYS days, less a
 * few hours so that a run a little earlier in the day than the last one still
 * counts as two days later. The sweep runs on working days only, so Monday,
 * Wednesday, Friday, then Monday; or Tuesday, Thursday, then Monday.
 */
const MIN_GAP_HOURS = REPEAT_DAYS * 24 - 4;

// The view's rows that make a container a forwarder's in full (never 'payment').
const FULL_SOURCES = ['booking', 'container', 'duty'];

const LEDGER = 'forwarder_invoice_reminder_containers';

/** 'YYYY-MM-DD' moved by `days`. */
function addDays(ymd, days) {
    const d = new Date(`${String(ymd).slice(0, 10)}T00:00:00Z`);
    d.setUTCDate(d.getUTCDate() + days);
    return d.toISOString().slice(0, 10);
}

/** The ETAs that are due on `today`: from today to DAYS_BEFORE_ETA days ahead, both included. */
const windowOf = today => ({ from: String(today).slice(0, 10), to: addDays(today, DAYS_BEFORE_ETA) });

/**
 * "This forwarder has an invoice for this container on the portal", as SQL.
 * `jp` is the portal's schema; `shipment` and `forwarder` the SQL of the two
 * ids. An upload counts once its file arrived (`sent`, with its key) and while
 * our team have not sent it back; one the forwarder took back is not `sent`.
 */
const invoiceSentSql = (jp, shipment, forwarder) => `EXISTS (SELECT 1 FROM ${jp}.forwarder_uploads u
                    WHERE u.shipment_id = ${shipment} AND u.forwarder_id = ${forwarder}
                      AND u.kind = 'invoice' AND u.upload_status = 'sent' AND u.final_key IS NOT NULL
                      AND COALESCE(u.review_status, 'open') <> 'rejected')`;

/**
 * The containers due, one row per container and forwarder. Two `?`: the first
 * and last ETA of the window (windowOf). Whether the forwarder was asked
 * before is not part of it: a container stays due, and is asked about again,
 * until its invoice is in. A forwarder whose "Send invoice reminders" box is
 * unticked (forwarders.send_invoice_reminders = 0; the user, 2026-12-02) is
 * never due.
 */
function dueSql(jp) {
    return `SELECT c.shipment_id, c.forwarder_id, f.name AS forwarder_name, c.reference, c.mode, c.ecn, c.vessel_name,
                   DATE_FORMAT(c.eta, '%Y-%m-%d') AS eta, c.does_freight, c.does_delivery, c.does_customs
              FROM portal_forwarder_containers_v c
              JOIN forwarders f ON f.id = c.forwarder_id AND f.deleted_at IS NULL AND f.send_invoice_reminders = 1
             WHERE c.link_source IN (${FULL_SOURCES.map(s => `'${s}'`).join(', ')})
               AND c.eta IS NOT NULL AND DATE(c.eta) BETWEEN ? AND ?
               AND c.arrived_on IS NULL
               AND NOT ${invoiceSentSql(jp, 'c.shipment_id', 'c.forwarder_id')}
             ORDER BY c.forwarder_id ASC, c.eta ASC, c.shipment_id ASC`;
}

/**
 * Marks a row of the Email Receipts page confirmed once that forwarder has an
 * invoice on the portal for EVERY container its first email asked about. One
 * of the steps of syncPortalReceipts (src/lib/email-receipt.js), so the page
 * is right between sweeps. The sweep itself also closes a row none of whose
 * containers is due any more (our team filed the invoice, the container
 * arrived, its ETA passed): that needs what only the sweep reads.
 */
const confirmReceiptsSql = jp => `
    UPDATE email_receipts r
      JOIN forwarder_invoice_reminders m ON m.id = r.send_id
       SET r.confirmed_at = NOW()
     WHERE r.confirm_via = 'portal' AND r.confirmed_at IS NULL
       AND r.send_table = 'forwarder_invoice_reminders'
       AND EXISTS (SELECT 1 FROM ${LEDGER} c WHERE c.reminder_id = m.id)
       AND NOT EXISTS (SELECT 1 FROM ${LEDGER} c
                        WHERE c.reminder_id = m.id
                          AND NOT ${invoiceSentSql(jp, 'c.shipment_id', 'c.forwarder_id')})`;

const text = v => (v == null ? '' : String(v).trim());

// ── an invoice our team filed themselves ─────────────────────────────────
//
// A forwarder's invoice that came by email is uploaded by staff in the
// container's INVOICES tab: a balance invoice on the shipment, filed under the
// forwarder's NAME (an upload by hand carries no forwarder id). ShipLine puts
// such an upload in the forwarder's box by that name (its
// components/payments/forwarderInvoices.ts and sameCompany in
// paymentReviews.ts); the same rule is here, so "we already hold their
// invoice" means what that tab shows.

// Words that say nothing about which company it is.
const LEGAL_WORDS = new Set(['co', 'company', 'corp', 'corporation', 'inc', 'ltd', 'limited', 'llc', 'plc', 'gmbh', 'the', 'and', 'of', 'group', 'trading', 'international']);
const companyTokens = v => String(v).toLowerCase().split(/[^a-z0-9]+/).filter(t => t.length >= 3 && !LEGAL_WORDS.has(t));

/**
 * Two spellings of one company ("DCG" and "DCG Logistics Ltd"): the same name
 * ignoring case and spacing, or every distinctive word of the shorter is in
 * the longer.
 */
function sameCompany(a, b) {
    const loose = v => text(v).replace(/\s+/g, ' ').toLowerCase();
    if (!loose(a) || !loose(b)) return false;
    if (loose(a) === loose(b)) return true;
    const ta = companyTokens(a);
    const tb = companyTokens(b);
    if (!ta.length || !tb.length) return false;
    const [fewer, more] = ta.length <= tb.length ? [ta, new Set(tb)] : [tb, new Set(ta)];
    return fewer.every(t => more.has(t));
}

/**
 * Whether our team already hold this forwarder's invoice for a container.
 *   forwarderId       the forwarder
 *   names             the names it goes by there: its name on the Forwarders
 *                     list, the payee names of its payments on the container,
 *                     the name typed on the container when it is its own
 *   documents         the container's live balance invoices:
 *                     [{ supplier_name, forwarder_id }]
 *   suppliersOnBoard  the suppliers with goods on the container
 * A document that carries a forwarder id (accepted from the portal) is that
 * forwarder's and nobody else's. One without is the forwarder's when it is
 * filed under one of its names, unless that name is a supplier's with goods on
 * board: a supplier keeps its own paper.
 */
function invoiceHeld({ forwarderId, names, documents, suppliersOnBoard }) {
    const mine = (names || []).filter(n => text(n));
    return (documents || []).some((d) => {
        if (d.forwarder_id != null) return Number(d.forwarder_id) === Number(forwarderId);
        const filedUnder = text(d.supplier_name);
        if (!filedUnder || !mine.some(n => sameCompany(n, filedUnder))) return false;
        return !(suppliersOnBoard || []).some(s => sameCompany(s, filedUnder));
    });
}

/**
 * The due rows grouped into one email per forwarder, each with its containers
 * by ETA. `rows` as dueSql answers them.
 * → [{ forwarderId, forwarderName, containers: [{ shipmentId, reference, ecn, vessel, eta, mode }] }]
 */
function groupByForwarder(rows) {
    const groups = new Map();
    for (const row of rows || []) {
        const id = Number(row.forwarder_id);
        if (!groups.has(id)) groups.set(id, { forwarderId: id, forwarderName: text(row.forwarder_name) || null, containers: [] });
        groups.get(id).containers.push({
            shipmentId: Number(row.shipment_id),
            reference: text(row.reference) || `#${Number(row.shipment_id)}`,
            ecn: text(row.ecn) || null,
            vessel: text(row.vessel_name) || null,
            eta: text(row.eta).slice(0, 10) || null,
            mode: row.mode || null,
        });
    }
    return [...groups.values()].map(g => ({
        ...g,
        containers: g.containers.sort((a, b) => String(a.eta).localeCompare(String(b.eta)) || a.shipmentId - b.shipmentId),
    }));
}

/** The portal's list of a forwarder's containers. */
const containersUrl = base => `${String(base || '').replace(/\/+$/, '')}/freight-containers`;

/**
 * The fixed block under the template body: each container with its number,
 * vessel and ETA and a link to its page; then the button (the container's page
 * for one, the list for several), how to upload and how to get an account.
 * English and Chinese, as the portal is. `reminderNumber` is how many emails
 * about any of these containers went to this forwarder before this one (0 =
 * the first).
 */
function reminderBlockHtml({ containers, portalBase, registerUrl, reminderNumber = 0 }) {
    const n = Number(reminderNumber) > 0 ? Math.floor(Number(reminderNumber)) : 0;
    const list = containers || [];
    const target = list.length === 1 ? containerUrl(portalBase, list[0].shipmentId) : containersUrl(portalBase);
    const reg = escapeHtml(registerUrl || '');
    const regLink = reg ? `<a href="${reg}" style="color:${BLUE};word-break:break-all;">${reg}</a>` : '';
    const items = list.map((c) => {
        const url = escapeHtml(containerUrl(portalBase, c.shipmentId));
        const facts = [c.ecn, c.vessel, c.eta ? `ETA / 预计到港 ${c.eta}` : null].filter(Boolean).map(escapeHtml).join(' · ');
        return `<li style="margin:0 0 6px;"><strong>${escapeHtml(c.reference)}</strong>${facts ? ` <span style="color:${MUTED};">· ${facts}</span>` : ''}`
            + ` · <a href="${url}" style="color:${BLUE};">open on the portal / 在门户中打开</a></li>`;
    });
    return [
        `<table role="presentation" cellpadding="0" cellspacing="0" border="0" width="100%" style="margin:18px 0;"><tr><td style="padding:16px 18px 6px;border:1px solid ${BORDER};border-radius:8px;background:${CODE_BG};">`,
        n ? `<p style="margin:0 0 8px;font-family:${FONT};font-size:12px;line-height:1.5;color:${MUTED};">Reminder #${n} · 第 ${n} 次提醒</p>` : '',
        `<p style="margin:0 0 10px;font-family:${FONT};font-size:15px;line-height:1.6;color:${INK};"><strong>Invoice needed</strong> / <strong>请上传发票</strong></p>`,
        `<ul style="margin:0 0 14px;padding-left:20px;font-family:${FONT};font-size:14px;line-height:1.5;color:${INK};">${items.join('')}</ul>`,
        button(target, 'Go to the supplier portal / 前往供应商门户'),
        linkFallback(target),
        small('Sign in, open the container and upload your invoice (PDF, PNG or JPEG). If you have already sent it on the portal since this email was prepared, there is nothing more to do.'),
        small('登录后打开集装箱页面，上传贵司发票（PDF、PNG 或 JPEG）。如您已在门户上传，则无需再操作。'),
        regLink ? small(`No account yet? Register at ${regLink} with the email address this message was sent to. No approval is needed. / 尚无账号？请使用接收本邮件的邮箱地址在 ${regLink} 注册，无需审核。`) : '',
        `<p style="margin:0 0 10px;font-family:${FONT};font-size:12px;line-height:1.5;color:${MUTED};">This reminder is sent every other working day until we have your invoice. / 在收到贵司发票之前，我们将每隔一个工作日发送一次此提醒。</p>`,
        '</td></tr></table>',
    ].join('');
}

/**
 * The line a held copy opens with, above the email as the forwarder would
 * have had it: that it is a copy, and who it would have gone to.
 */
function heldNoteHtml(addresses) {
    const who = (addresses || []).map(escapeHtml).join(', ') || 'nobody';
    return `<p style="margin:0 0 16px;padding:10px 12px;border:1px dashed ${BORDER};border-radius:6px;font-family:${FONT};font-size:13px;line-height:1.5;color:${INK};">`
        + `<strong>On hold: not sent to the forwarder.</strong> Forwarder invoice reminders go to this inbox only for now. This one would have gone to: ${who}.</p>`;
}

module.exports = {
    DAYS_BEFORE_ETA, REPEAT_DAYS, MIN_GAP_HOURS, FULL_SOURCES, HOLD_INBOX,
    addDays, windowOf, invoiceSentSql, dueSql, confirmReceiptsSql,
    sameCompany, invoiceHeld,
    groupByForwarder, containersUrl, reminderBlockHtml, heldNoteHtml,
    isWeekend, fill,
};
