'use strict';

// ── Forwarder invoice reminders: the sweep ──────────────────────────────────
// docs/forwarder-invoice-reminders.md. Run once every working day by the
// sendForwarderInvoiceReminders Lambda
// (src/handlers/send-forwarder-invoice-reminders.js).
//
// Two weeks before a container's ETA, each forwarder attached to it that has
// not sent its invoice on the supplier portal, and whose invoice our team have
// not filed on the container themselves, is emailed a link to the container's
// page. ONCE per container and forwarder; ONE email per forwarder per run
// covers every container of theirs that became due. The rules (which
// containers, what counts as an invoice sent or held, the email's block) are
// in src/lib/forwarder-invoice-reminders.js; this file reads, sends and
// records.
//
// ON HOLD until further notice (the user, 2026-11-30): every email goes to
// HOLD_INBOX of that file instead of the forwarder's contacts. A held copy
// names who it would have gone to, pre-approves nobody on the portal, is not
// on the Email Receipts page, and is recorded apart (`held`), so the forwarder
// is still asked once the hold is lifted.
//
// Each email is one row of forwarder_invoice_reminders with the containers it
// asked about (forwarder_invoice_reminder_containers), and, when it went to
// the forwarder, one row on ShipLine's Email Receipts page, confirmed once the
// forwarder has an invoice on the portal for every one of those containers.
//
// Nothing is sent at a weekend: a container that becomes due on a Saturday is
// asked about on the Monday. The containers are claimed before the email goes
// (the unique key on container and forwarder), so a second run on the same
// day, or two runs at once, cannot ask anyone twice.

const defaultLog = require('../lib/logger');
const I = require('../lib/forwarder-invoice-reminders');
const poPortalEmail = require('../lib/po-portal-email');
const { escapeHtml, wrapEmail } = require('../lib/email-layout');
const { DEFAULT_EMAIL_TEMPLATES, FORWARDER_INVOICE_REMINDER_TEMPLATE_KEY } = require('../lib/email-template-defaults');
const { createEmailReceipt } = require('../lib/email-receipt');
const { jportalSchema, isSourceMissing } = require('../lib/jportal');
const { sendEmail: defaultSend } = require('./email-send');
const { preapprovePortalAddresses: defaultPreapprove } = require('./portal-access');
const { londonToday } = require('./daily-alerts');

const TABLE_MISSING = 1146;
const DUPLICATE_KEY = 1062;

const EMAIL_TYPE = 'forwarder_invoice_reminder';
const SEND_TABLE = 'forwarder_invoice_reminders';
const LEDGER_TABLE = 'forwarder_invoice_reminder_containers';

// This feature's own tables are not on this server yet (its migration has not run).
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
// forwarder goes by there, and the suppliers with goods on board.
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

// Takes the forwarder's due containers for this run: the email's row, then one
// row per container. A container another run took first (the unique key) is
// left to that run. → { id, containers } with the containers this run holds,
// or null when it holds none.
async function claim(conn, group, held) {
    await conn.beginTransaction();
    try {
        const [ins] = await conn.query(
            `INSERT INTO ${SEND_TABLE} (forwarder_id, forwarder_name, held, claimed_at) VALUES (?, ?, ?, UTC_TIMESTAMP())`,
            [group.forwarderId, group.forwarderName, held ? 1 : 0]
        );
        const id = Number(ins.insertId);
        const containers = [];
        for (const c of group.containers) {
            try {
                await conn.query(
                    `INSERT INTO ${LEDGER_TABLE} (reminder_id, shipment_id, forwarder_id, held, shipment_reference, eta) VALUES (?, ?, ?, ?, ?, ?)`,
                    [id, c.shipmentId, group.forwarderId, held ? 1 : 0, c.reference, c.eta]
                );
                containers.push(c);
            } catch (e) {
                if (e.errno !== DUPLICATE_KEY) throw e;
            }
        }
        if (!containers.length) {
            await conn.rollback();
            return null;
        }
        await conn.commit();
        return { id, containers };
    } catch (e) {
        await conn.rollback().catch(() => {});
        throw e;
    }
}

// The email did not go: give the containers back, so the next run asks again.
async function release(conn, taken, log) {
    try {
        await conn.query(`DELETE c FROM ${LEDGER_TABLE} c JOIN ${SEND_TABLE} m ON m.id = c.reminder_id WHERE m.id = ? AND m.sent_at IS NULL`, [taken.id]);
        await conn.query(`DELETE FROM ${SEND_TABLE} WHERE id = ? AND sent_at IS NULL`, [taken.id]);
    } catch (e) {
        log.warn('[forwarder-invoice-reminders] a claim was not released; the next run removes it once it is stale', { reminderId: taken.id, error: e.message });
    }
}

// The email went: its row first (sent_at is what keeps the claim for good),
// then the Email Receipts page. No action_url: the 48 hour receipt sweep
// (receipt-reminders.js) must leave this row alone, because it is sent once.
// A held copy went to no forwarder: it has no row on that page.
async function record(conn, taken, { to, heldFor, subject, sent }) {
    await conn.query(
        `UPDATE ${SEND_TABLE} SET sent_at = UTC_TIMESTAMP(), sent_to = ?, held_for = ?, subject = ?, front_message_uid = ? WHERE id = ?`,
        [JSON.stringify(to), heldFor ? JSON.stringify(heldFor) : null, subject, sent.messageId || null, taken.id]
    );
    if (heldFor) return;
    await createEmailReceipt(conn, {
        emailType: EMAIL_TYPE, sentTo: to, subject,
        confirmVia: 'portal', sendTable: SEND_TABLE, sendId: taken.id,
    });
}

/**
 * One run. Options:
 *   today    'YYYY-MM-DD', the day it is (default: today in Europe/London)
 *   dryRun   read and report who would be emailed about what; send and write nothing
 *   force    run at a weekend too
 *   holdTo   the inbox every email goes to instead of the forwarder's contacts
 *            (default: HOLD_INBOX of the rules file; null = email the forwarders)
 * → { today, window: { from, to }, heldTo, containers, forwarders, sent, failed, unrecorded,
 *     skipped: { filedByUs, noContacts, alreadyAsked }, emails? (dry run), notMigrated? (dry run), aborted? }
 *   `containers` and `forwarders` count what is left to ask about after `filedByUs`.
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
        skipped: { filedByUs: 0, noContacts: 0, alreadyAsked: 0 },
    };
    if (dryRun) summary.emails = [];

    if (I.isWeekend(today) && !force) return { ...summary, aborted: 'weekend' };
    const portalBase = poPortalEmail.portalBaseOf(env);
    if (!portalBase) {
        log.warn('[forwarder-invoice-reminders] SUPPLIER_PORTAL_URL unset: there is no link to send; skipping run');
        return { ...summary, aborted: 'no_portal_url' };
    }
    const jp = jportalSchema(env);

    const conn = await pool.getConnection();
    try {
        // Claims that never became an email are given back first, so their
        // containers are among those read below.
        if (!dryRun) for (const sql of I.releaseStaleSql()) await conn.query(sql);

        let found;
        try {
            [found] = await conn.query(I.dueSql(jp, { held }), [window.from, window.to]);
        } catch (e) {
            if (dryRun && ownTableMissing(e)) {
                // Not migrated yet: nobody was asked before. A dry run can still say who would be.
                summary.notMigrated = true;
                [found] = await conn.query(I.dueSql(jp, { ledger: false }), [window.from, window.to]);
            } else if (isSourceMissing(e) && !ownTableMissing(e)) {
                // No portal here: nothing can be uploaded, and nothing can be read. Nobody is asked blind.
                log.warn('[forwarder-invoice-reminders] the portal\'s uploads cannot be read on this server; skipping run', { errno: e.errno });
                return { ...summary, aborted: 'no_portal' };
            } else {
                throw e;
            }
        }
        // An invoice our team filed themselves is not asked for. A failure to
        // read that is thrown: nobody is asked blind for what we may hold.
        const ours = await filedByUs(conn, found);
        summary.skipped.filedByUs = ours.size;
        const rows = found.filter(r => !ours.has(pairKey(r.shipment_id, r.forwarder_id)));
        summary.containers = rows.length;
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

            let taken;
            if (dryRun) {
                taken = { id: null, containers: group.containers };
            } else {
                taken = await claim(conn, group, held);
                if (!taken) { summary.skipped.alreadyAsked++; continue; }
            }
            const containers = taken.containers;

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
                    containers, portalBase, registerUrl: poPortalEmail.registerUrl(portalBase),
                }),
            });

            if (dryRun) {
                summary.emails.push({
                    forwarder: group.forwarderName, forwarderId: group.forwarderId, to, ...(held ? { heldFor: addresses } : {}), subject,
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
                await record(conn, taken, { to, heldFor: held ? addresses : null, subject, sent });
            } catch (e) {
                // The email is out. If its row did not get sent_at, the claim
                // goes stale and the forwarder is asked a second time: try that
                // one write again before giving up.
                summary.unrecorded++;
                log.error('[forwarder-invoice-reminders] a sent email was not recorded', { forwarder: group.forwarderName, reminderId: taken.id, error: e.message });
                await conn.query(`UPDATE ${SEND_TABLE} SET sent_at = COALESCE(sent_at, UTC_TIMESTAMP()) WHERE id = ?`, [taken.id]).catch(() => {});
            }
        }
        log.info('[forwarder-invoice-reminders] sweep complete', { ...summary, emails: undefined });
        return summary;
    } finally {
        conn.release();
    }
}

module.exports = { runForwarderInvoiceReminders, EMAIL_TYPE, SEND_TABLE };
