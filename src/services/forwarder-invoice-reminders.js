'use strict';

// ── Forwarder invoice reminders: the sweep ──────────────────────────────────
// docs/forwarder-invoice-reminders.md. Run once every working day by the
// sendForwarderInvoiceReminders Lambda
// (src/handlers/send-forwarder-invoice-reminders.js).
//
// From two weeks before a container's ETA, each forwarder attached to it that
// has not sent its invoice on the supplier portal, and whose invoice our team
// have not filed on the container themselves, is emailed a link to the
// container's page, and again EVERY OTHER DAY until the invoice is in (the
// user, 2026-12-01). ONE email per forwarder covers every container of theirs
// that is due that day. The rules (which containers, what counts as an invoice
// sent or held, the pace, the email's block) are in
// src/lib/forwarder-invoice-reminders.js; this file reads, sends and records.
//
// ON HOLD until further notice (the user, 2026-11-30): every email goes to
// HOLD_INBOX of that file instead of the forwarder's contacts. A held copy
// names who it would have gone to, pre-approves nobody on the portal, is not
// on the Email Receipts page, and is paced apart (`held`), so the forwarder is
// emailed on the first run after the hold is lifted.
//
// The pace is one row per forwarder of forwarder_invoice_reminder_claims: a
// run CLAIMS the forwarder (moves last_sent_at forward, under the minimum gap)
// before its email goes, so a second run on the same day, or two at once,
// cannot email anyone twice. A failed send gives the claim back.
//
// Each email is one row of forwarder_invoice_reminders with the containers it
// asked about (forwarder_invoice_reminder_containers). On ShipLine's Email
// Receipts page the first email to a forwarder is a row, and each later one a
// reminder under it, until none of that row's containers is due any more; the
// next email then starts a new row.
//
// Nothing is sent at a weekend.

const defaultLog = require('../lib/logger');
const I = require('../lib/forwarder-invoice-reminders');
const poPortalEmail = require('../lib/po-portal-email');
const { escapeHtml, wrapEmail } = require('../lib/email-layout');
const { DEFAULT_EMAIL_TEMPLATES, FORWARDER_INVOICE_REMINDER_TEMPLATE_KEY } = require('../lib/email-template-defaults');
const { createEmailReceipt, recordReminderSend } = require('../lib/email-receipt');
const { jportalSchema, isSourceMissing } = require('../lib/jportal');
const { sendEmail: defaultSend } = require('./email-send');
const { preapprovePortalAddresses: defaultPreapprove } = require('./portal-access');
const { londonToday } = require('./daily-alerts');

const TABLE_MISSING = 1146;
const DUPLICATE_KEY = 1062;

const EMAIL_TYPE = 'forwarder_invoice_reminder';
const SEND_TABLE = 'forwarder_invoice_reminders';
const LEDGER_TABLE = 'forwarder_invoice_reminder_containers';
const CLAIM_TABLE = 'forwarder_invoice_reminder_claims';

// This feature's own tables are not on this server yet (a migration has not run).
const ownTableMissing = e => Boolean(e) && e.errno === TABLE_MISSING && /forwarder_invoice_reminder/i.test(String(e.sqlMessage || e.message || ''));

// The stored template (ops may have edited it), else the in-code default.
async function loadTemplate(conn, log) {
    const fallback = DEFAULT_EMAIL_TEMPLATES.find(t => t.key === FORWARDER_INVOICE_REMINDER_TEMPLATE_KEY);
    try {
        const [rows] = await conn.query(
            'SELECT subject, body_html FROM email_templates WHERE template_key = ? AND deleted_at IS NULL',
            [FORWARDER_INVOICE_REMINDER_TEMPLATE_KEY]
        );
        if (rows.length) return { subject: rows[0].subject, bodyHtml: rows[0].body_html };
    } catch (e) {
        log.warn('[forwarder-invoice-reminders] template lookup failed, using the in-code default', { error: e.message });
    }
    return { subject: fallback.subject, bodyHtml: fallback.bodyHtml };
}

// Who to email: the forwarder's live contacts on the Forwarders list, the
// people who can sign in to the portal for it.
async function recipientsFor(conn, forwarderId) {
    const [rows] = await conn.query(
        'SELECT email FROM forwarder_contacts WHERE forwarder_id = ? AND deleted_at IS NULL ORDER BY id ASC',
        [forwarderId]
    );
    // Lower case, as the portal matches a signed-in address against a contact.
    return poPortalEmail.parseRecipients(rows.map(r => String(r.email || '').trim().toLowerCase())).addresses;
}

const pairKey = (shipmentId, forwarderId) => `${Number(shipmentId)}:${Number(forwarderId)}`;
const LIVE_SUPPLIER = "o.deleted_at IS NULL AND o.status <> 'DESTROYED' AND o.supplier IS NOT NULL AND o.supplier <> ''";

// The due rows whose forwarder's invoice our team already filed on the
// container themselves (it came by email, say, and was uploaded in the
// INVOICES tab): a Set of pairKey. The rule is invoiceHeld's; this reads what
// it needs for the due containers: their balance invoices, the names each
// forwarder goes by there, and the suppliers with goods on board. Read on
// every run, so an invoice filed today stops tomorrow's reminder.
async function filedByUs(conn, rows) {
    const out = new Set();
    const shipmentIds = [...new Set(rows.map(r => Number(r.shipment_id)))];
    if (!shipmentIds.length) return out;
    const [documents] = await conn.query(
        `SELECT shipment_id, supplier_name, forwarder_id FROM shipment_payment_documents
          WHERE deleted_at IS NULL AND doc_kind = 'balance_invoice' AND shipment_id IN (?)`,
        [shipmentIds]
    );
    if (!documents.length) return out;
    const [payees] = await conn.query(
        'SELECT shipment_id, forwarder_id, supplier_name FROM payment_extras WHERE deleted_at IS NULL AND forwarder_id IS NOT NULL AND shipment_id IN (?)',
        [shipmentIds]
    );
    const [typed] = await conn.query('SELECT id AS shipment_id, forwarder_id, forwarder AS name FROM shipments WHERE id IN (?)', [shipmentIds]);
    const [onBoard] = await conn.query(
        `SELECT o.shipment_id, o.supplier AS name FROM orders o WHERE ${LIVE_SUPPLIER} AND o.shipment_id IN (?)
         UNION
         SELECT sl.shipment_id, o.supplier AS name FROM shipment_lines sl JOIN orders o ON o.id = sl.order_id WHERE ${LIVE_SUPPLIER} AND sl.shipment_id IN (?)`,
        [shipmentIds, shipmentIds]
    );
    const of = (list, shipmentId) => list.filter(x => Number(x.shipment_id) === Number(shipmentId));
    for (const row of rows) {
        const fid = Number(row.forwarder_id);
        const mine = x => x.forwarder_id != null && Number(x.forwarder_id) === fid;
        const names = [
            row.forwarder_name,
            ...of(payees, row.shipment_id).filter(mine).map(p => p.supplier_name),
            ...of(typed, row.shipment_id).filter(mine).map(t => t.name),
        ];
        const held = I.invoiceHeld({
            forwarderId: fid, names,
            documents: of(documents, row.shipment_id),
            suppliersOnBoard: of(onBoard, row.shipment_id).map(o => o.name),
        });
        if (held) out.add(pairKey(row.shipment_id, fid));
    }
    return out;
}

// The rows of the Email Receipts page that are still open (real sends only:
// a held copy has none), each with its forwarder and the containers its first
// email asked about. → [{ id, forwarderId, reminderCount, shipmentIds }], newest first.
async function openReceipts(conn) {
    const [rows] = await conn.query(
        `SELECT r.id, r.reminder_count, m.forwarder_id, c.shipment_id
           FROM email_receipts r
           JOIN ${SEND_TABLE} m ON m.id = r.send_id
           LEFT JOIN ${LEDGER_TABLE} c ON c.reminder_id = m.id
          WHERE r.send_table = ? AND r.email_type = ? AND r.confirmed_at IS NULL
          ORDER BY r.id DESC`,
        [SEND_TABLE, EMAIL_TYPE]
    );
    const byId = new Map();
    for (const row of rows) {
        const id = Number(row.id);
        if (!byId.has(id)) byId.set(id, { id, forwarderId: Number(row.forwarder_id), reminderCount: Number(row.reminder_count) || 0, shipmentIds: [] });
        if (row.shipment_id != null) byId.get(id).shipmentIds.push(Number(row.shipment_id));
    }
    return [...byId.values()];
}

// Closes the rows none of whose containers is due any more: the invoice is on
// the portal or our team filed it, the container arrived, or its ETA passed.
// `due` is a Set of pairKey. → the rows still open.
async function closeFinishedReceipts(conn, due) {
    const open = await openReceipts(conn);
    const over = open.filter(r => !r.shipmentIds.some(sid => due.has(pairKey(sid, r.forwarderId))));
    if (over.length) {
        await conn.query('UPDATE email_receipts SET confirmed_at = NOW() WHERE confirmed_at IS NULL AND id IN (?)', [over.map(r => r.id)]);
    }
    return open.filter(r => !over.includes(r));
}

// How many emails about any of these containers already went to this forwarder
// (or, on hold, to the hold inbox for it): what "Reminder #n" shows.
async function askedBefore(conn, group, held) {
    const [[row]] = await conn.query(
        `SELECT COUNT(DISTINCT c.reminder_id) AS n
           FROM ${LEDGER_TABLE} c JOIN ${SEND_TABLE} m ON m.id = c.reminder_id
          WHERE m.forwarder_id = ? AND m.held = ? AND m.sent_at IS NOT NULL AND c.shipment_id IN (?)`,
        [group.forwarderId, held ? 1 : 0, group.containers.map(c => c.shipmentId)]
    );
    return Number(row && row.n) || 0;
}

async function readClaim(conn, forwarderId, held) {
    const [rows] = await conn.query(
        `SELECT last_sent_at, (last_sent_at > UTC_TIMESTAMP() - INTERVAL ${I.MIN_GAP_HOURS} HOUR) AS recent
           FROM ${CLAIM_TABLE} WHERE forwarder_id = ? AND held = ?`,
        [forwarderId, held ? 1 : 0]
    );
    return rows.length ? rows[0] : null;
}

// Takes the forwarder for this run, so no other run emails it inside the gap:
// a new claim row (the primary key refuses a second), or its last_sent_at
// moved forward under the minimum gap. → the claim, or null when the forwarder
// was emailed too recently.
async function claim(conn, forwarderId, held) {
    const h = held ? 1 : 0;
    const row = await readClaim(conn, forwarderId, held);
    if (!row) {
        try {
            await conn.query(`INSERT INTO ${CLAIM_TABLE} (forwarder_id, held, last_sent_at) VALUES (?, ?, UTC_TIMESTAMP())`, [forwarderId, h]);
            return { forwarderId, held: h, isNew: true, previous: null };
        } catch (e) {
            if (e.errno === DUPLICATE_KEY) return null;
            throw e;
        }
    }
    const [upd] = await conn.query(
        `UPDATE ${CLAIM_TABLE} SET last_sent_at = UTC_TIMESTAMP()
          WHERE forwarder_id = ? AND held = ? AND last_sent_at <= UTC_TIMESTAMP() - INTERVAL ${I.MIN_GAP_HOURS} HOUR`,
        [forwarderId, h]
    );
    if (!upd.affectedRows) return null;
    return { forwarderId, held: h, isNew: false, previous: row.last_sent_at };
}

// The email did not go: give the forwarder back, so the next run tries again.
async function release(conn, taken, log) {
    try {
        if (taken.isNew) await conn.query(`DELETE FROM ${CLAIM_TABLE} WHERE forwarder_id = ? AND held = ? AND send_count = 0`, [taken.forwarderId, taken.held]);
        else await conn.query(`UPDATE ${CLAIM_TABLE} SET last_sent_at = ? WHERE forwarder_id = ? AND held = ?`, [taken.previous, taken.forwarderId, taken.held]);
    } catch (e) {
        log.warn('[forwarder-invoice-reminders] a claim was not released; that forwarder is skipped until its next turn', { forwarderId: taken.forwarderId, error: e.message });
    }
}

// The email went: its row with the containers it asked about, the forwarder's
// count, and the Email Receipts page (a reminder under the forwarder's open
// row, else a new row). No action_url on that row: the 48 hour receipt sweep
// (receipt-reminders.js) must leave it alone, because THIS sweep is what
// repeats it. A held copy went to no forwarder: it is not on that page.
async function record(conn, taken, { group, containers, to, heldFor, subject, sent, receipt }) {
    const [ins] = await conn.query(
        `INSERT INTO ${SEND_TABLE} (forwarder_id, forwarder_name, held, sent_to, held_for, subject, front_message_uid, claimed_at, sent_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, UTC_TIMESTAMP(), UTC_TIMESTAMP())`,
        [group.forwarderId, group.forwarderName, taken.held, JSON.stringify(to), heldFor ? JSON.stringify(heldFor) : null, subject, sent.messageId || null]
    );
    const id = Number(ins.insertId);
    for (const c of containers) {
        await conn.query(
            `INSERT INTO ${LEDGER_TABLE} (reminder_id, shipment_id, forwarder_id, held, shipment_reference, eta) VALUES (?, ?, ?, ?, ?, ?)`,
            [id, c.shipmentId, group.forwarderId, taken.held, c.reference, c.eta]
        );
    }
    await conn.query(`UPDATE ${CLAIM_TABLE} SET send_count = send_count + 1 WHERE forwarder_id = ? AND held = ?`, [taken.forwarderId, taken.held]);
    if (heldFor) return;
    if (receipt) {
        await recordReminderSend(conn, receipt.id, {
            reminderNumber: receipt.reminderCount + 1, sentTo: to, subject,
            frontMessageUid: sent.messageId, frontConversationId: null,
            sentByEmail: null, // automatic
        });
    } else {
        await createEmailReceipt(conn, {
            emailType: EMAIL_TYPE, sentTo: to, subject,
            confirmVia: 'portal', sendTable: SEND_TABLE, sendId: id,
        });
    }
}

/**
 * One run. Options:
 *   today    'YYYY-MM-DD', the day it is (default: today in Europe/London)
 *   dryRun   read and report who would be emailed about what; send and write nothing
 *   force    run at a weekend too
 *   holdTo   the inbox every email goes to instead of the forwarder's contacts
 *            (default: HOLD_INBOX of the rules file; null = email the forwarders)
 * → { today, window: { from, to }, heldTo, containers, forwarders, sent, failed, unrecorded,
 *     skipped: { filedByUs, noContacts, emailedRecently }, emails? (dry run), notMigrated? (dry run), aborted? }
 *   `containers` and `forwarders` count what is still owed after `filedByUs`;
 *   `emailedRecently` the forwarders whose turn it is not (emailed inside the last two days).
 */
async function runForwarderInvoiceReminders(pool, opts = {}) {
    const {
        today = londonToday(), dryRun = false, force = false, holdTo = I.HOLD_INBOX,
        sendEmail = defaultSend, preapprove = defaultPreapprove,
        log = defaultLog, env = process.env,
    } = opts;
    const window = I.windowOf(today);
    const inbox = typeof holdTo === 'string' && holdTo.trim() ? holdTo.trim() : null;
    const held = inbox !== null;
    const summary = {
        today, window, heldTo: inbox, containers: 0, forwarders: 0, sent: 0, failed: 0, unrecorded: 0,
        skipped: { filedByUs: 0, noContacts: 0, emailedRecently: 0 },
    };
    if (dryRun) summary.emails = [];

    if (I.isWeekend(today) && !force) return { ...summary, aborted: 'weekend' };
    const portalBase = poPortalEmail.portalBaseOf(env);
    if (!portalBase) {
        log.warn('[forwarder-invoice-reminders] SUPPLIER_PORTAL_URL unset: there is no link to send; skipping run');
        return { ...summary, aborted: 'no_portal_url' };
    }
    const jp = jportalSchema(env);

    // A dry run on a server one of whose tables is not migrated yet can still
    // say who would be emailed: nobody was emailed before, as far as it knows.
    const lenient = async (read, fallback) => {
        try {
            return await read();
        } catch (e) {
            if (!(dryRun && ownTableMissing(e))) throw e;
            summary.notMigrated = true;
            return fallback;
        }
    };

    const conn = await pool.getConnection();
    try {
        let found;
        try {
            [found] = await conn.query(I.dueSql(jp), [window.from, window.to]);
        } catch (e) {
            if (!isSourceMissing(e)) throw e;
            // No portal here: nothing can be uploaded, and nothing can be read. Nobody is asked blind.
            log.warn('[forwarder-invoice-reminders] the portal\'s uploads cannot be read on this server; skipping run', { errno: e.errno });
            return { ...summary, aborted: 'no_portal' };
        }
        // An invoice our team filed themselves is not asked for. A failure to
        // read that is thrown: nobody is asked blind for what we may hold.
        const ours = await filedByUs(conn, found);
        summary.skipped.filedByUs = ours.size;
        const rows = found.filter(r => !ours.has(pairKey(r.shipment_id, r.forwarder_id)));
        summary.containers = rows.length;

        // The Email Receipts page first: a row none of whose containers is due
        // any more is closed, so the next email to that forwarder starts a new one.
        const receipts = dryRun ? [] : await closeFinishedReceipts(conn, new Set(rows.map(r => pairKey(r.shipment_id, r.forwarder_id))));
        if (!rows.length) return summary;

        const tpl = await loadTemplate(conn, log);
        const groups = I.groupByForwarder(rows);
        summary.forwarders = groups.length;

        for (const group of groups) {
            const addresses = await recipientsFor(conn, group.forwarderId);
            if (!addresses.length) {
                summary.skipped.noContacts++;
                log.warn('[forwarder-invoice-reminders] nobody to email: the forwarder has no contact on the Forwarders list', {
                    forwarderId: group.forwarderId, forwarder: group.forwarderName, shipmentIds: group.containers.map(c => c.shipmentId),
                });
                continue;
            }

            let taken = null;
            if (dryRun) {
                const last = await lenient(() => readClaim(conn, group.forwarderId, held), null);
                if (last && Number(last.recent) === 1) { summary.skipped.emailedRecently++; continue; }
            } else {
                taken = await claim(conn, group.forwarderId, held);
                if (!taken) { summary.skipped.emailedRecently++; continue; }
            }
            const containers = group.containers;
            let reminderNumber = 0;
            try {
                reminderNumber = await lenient(() => askedBefore(conn, group, held), 0);
            } catch (e) {
                if (taken) await release(conn, taken, log);
                throw e;
            }

            const vars = {
                forwarder: group.forwarderName || '',
                containers: containers.map(c => c.reference).join(', '),
                count: String(containers.length),
            };
            const title = (I.fill(tpl.subject, vars) || `Invoice needed – container ${vars.containers}`).replace(/[\r\n]+/g, ' ');
            // On hold: to the inbox, saying who it was for (as PI_NOTIFY_REDIRECT_TO's emails do).
            const to = held ? [inbox] : addresses;
            const subject = (held ? `[for ${addresses.join(', ')}] ${title}` : title).slice(0, 500);
            const escaped = Object.fromEntries(Object.entries(vars).map(([k, v]) => [k, escapeHtml(v)]));
            const html = wrapEmail({
                title,
                bodyHtml: (held ? I.heldNoteHtml(addresses) : '') + I.fill(tpl.bodyHtml, escaped) + I.reminderBlockHtml({
                    containers, portalBase, registerUrl: poPortalEmail.registerUrl(portalBase), reminderNumber,
                }),
            });

            if (dryRun) {
                summary.emails.push({
                    forwarder: group.forwarderName, forwarderId: group.forwarderId, to, ...(held ? { heldFor: addresses } : {}), subject,
                    emailNumber: reminderNumber + 1,
                    containers: containers.map(c => ({ shipmentId: c.shipmentId, reference: c.reference, ecn: c.ecn, eta: c.eta })),
                });
                continue;
            }

            // The container's page needs a sign-in: its recipients register
            // without waiting for approval, as for the container email. Not on
            // hold: nobody of the forwarder's is being emailed.
            if (!held) {
                try {
                    await preapprove(conn, { emails: addresses, actorEmail: null, note: `Forwarder invoice reminder ${vars.containers}`.slice(0, 200) });
                } catch (e) {
                    await release(conn, taken, log);
                    summary.failed++;
                    log.error('[forwarder-invoice-reminders] the recipients could not be pre-approved on the portal; not sent', { forwarder: group.forwarderName, error: e.message });
                    continue;
                }
            }

            const sent = await sendEmail({ kind: 'forwarder.invoice_reminder', to, subject, html });
            if (!sent.ok) {
                await release(conn, taken, log);
                summary.failed++;
                log.error('[forwarder-invoice-reminders] send failed', { forwarder: group.forwarderName, reason: sent.reason, status: sent.status });
                // A configuration problem affects every forwarder: stop.
                if (sent.reason === 'ses_not_configured') break;
                continue;
            }
            summary.sent++;
            try {
                await record(conn, taken, {
                    group, containers, to, heldFor: held ? addresses : null, subject, sent,
                    receipt: receipts.find(r => r.forwarderId === group.forwarderId) || null,
                });
            } catch (e) {
                // The email is out and the claim stands, so nobody is emailed
                // again inside two days; only its record may be missing.
                summary.unrecorded++;
                log.error('[forwarder-invoice-reminders] a sent email was not recorded', { forwarder: group.forwarderName, error: e.message });
            }
        }
        log.info('[forwarder-invoice-reminders] sweep complete', { ...summary, emails: undefined });
        return summary;
    } finally {
        conn.release();
    }
}

module.exports = { runForwarderInvoiceReminders, EMAIL_TYPE, SEND_TABLE };
