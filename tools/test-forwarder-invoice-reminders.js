'use strict';

// Unit tests for the forwarder invoice reminders: the rules
// (src/lib/forwarder-invoice-reminders.js) and the sweep
// (src/services/forwarder-invoice-reminders.js). No database and no email: a
// fake connection answers by the SQL it is asked, and records every statement.
//
//   node --test tools/test-forwarder-invoice-reminders.js

const test = require('node:test');
const assert = require('node:assert/strict');

const I = require('../src/lib/forwarder-invoice-reminders');
const { runForwarderInvoiceReminders } = require('../src/services/forwarder-invoice-reminders');
const { portalSyncSteps } = require('../src/lib/email-receipt');

const quiet = { info() {}, warn() {}, error() {} };
const ENV = { SUPPLIER_PORTAL_URL: 'https://portal.example.com/' };
const MONDAY = '2026-11-30';

// A due row as the sweep reads it.
const due = (shipmentId, forwarderId, forwarder, reference, eta, ecn = null) => ({
    shipment_id: shipmentId, forwarder_id: forwarderId, forwarder_name: forwarder, reference, mode: 'SEA', ecn, vessel_name: null,
    eta, does_freight: 1, does_delivery: 0, does_customs: 0,
});

/**
 * A pool of one fake connection. `data`:
 *   rows        the due rows
 *   contacts    addresses by forwarder id
 *   claims      the pace rows by forwarder id: { last_sent_at, recent } (recent
 *               1 = emailed inside the last two days)
 *   claimLost   forwarder ids another run takes first (the claim's write answers nothing)
 *   asked       how many emails about its due containers went before, by forwarder id
 *   receipts    open Email Receipts rows: [{ id, reminder_count, forwarder_id, shipment_id }]
 *   documents   the containers' balance invoices; payees (payment_extras rows);
 *               typed (the name typed on each container); onBoard (suppliers with goods)
 *   noClaims    the pace table is not migrated; noPortal: the portal's schema is not here
 */
function fakePool(data = {}) {
    const queries = [];
    let nextId = 100;
    const conn = {
        release() {},
        async query(sql, params = []) {
            const text = String(sql).replace(/\s+/g, ' ').trim();
            queries.push({ sql: text, params });
            if (/^SELECT c\.shipment_id, c\.forwarder_id/.test(text)) {
                if (data.noPortal) throw Object.assign(new Error("Table 'jportal.forwarder_uploads' doesn't exist"), { errno: 1146 });
                return [data.rows || []];
            }
            // What our team filed themselves, and what says whose it is.
            if (/FROM shipment_payment_documents/.test(text)) return [data.documents || []];
            if (/FROM payment_extras/.test(text)) return [data.payees || []];
            if (/FROM shipments WHERE id IN/.test(text)) return [data.typed || []];
            if (/^SELECT o\.shipment_id, o\.supplier AS name/.test(text)) return [data.onBoard || []];
            if (/^SELECT r\.id, r\.reminder_count, m\.forwarder_id, c\.shipment_id FROM email_receipts/.test(text)) return [data.receipts || []];
            if (/FROM email_templates/.test(text)) return [[]];
            if (/FROM forwarder_contacts/.test(text)) return [((data.contacts || {})[params[0]] || []).map(email => ({ email }))];
            if (/^SELECT last_sent_at, .* FROM forwarder_invoice_reminder_claims/.test(text)) {
                if (data.noClaims) throw Object.assign(new Error("Table 'jfa.forwarder_invoice_reminder_claims' doesn't exist"), { errno: 1146 });
                const row = (data.claims || {})[params[0]];
                return [row ? [row] : []];
            }
            if (/^INSERT INTO forwarder_invoice_reminder_claims/.test(text)) {
                if ((data.claimLost || []).includes(params[0])) throw Object.assign(new Error('Duplicate entry'), { errno: 1062 });
                return [{ affectedRows: 1 }];
            }
            if (/^UPDATE forwarder_invoice_reminder_claims SET last_sent_at = UTC_TIMESTAMP\(\)/.test(text)) {
                const row = (data.claims || {})[params[0]];
                return [{ affectedRows: (data.claimLost || []).includes(params[0]) || (row && Number(row.recent) === 1) ? 0 : 1 }];
            }
            if (/^SELECT COUNT\(DISTINCT c\.reminder_id\) AS n/.test(text)) return [[{ n: (data.asked || {})[params[0]] || 0 }]];
            if (/^INSERT INTO forwarder_invoice_reminders /.test(text)) return [{ insertId: nextId++ }];
            return [{ affectedRows: 1 }];
        },
    };
    return { queries, getConnection: async () => conn };
}

function runner(pool, extra = {}) {
    const sent = [];
    const approved = [];
    const opts = {
        // No hold unless a test asks for one: these are the emails a forwarder gets.
        today: MONDAY, env: ENV, log: quiet, holdTo: null,
        preapprove: async (conn, args) => { approved.push(args); return { status: 'ok', users: [] }; },
        sendEmail: async (msg) => { sent.push(msg); return { ok: true, messageId: 'msg_1' }; },
        ...extra,
    };
    return { sent, approved, run: () => runForwarderInvoiceReminders(pool, opts) };
}

const wrote = (pool, re) => pool.queries.filter(q => re.test(q.sql));
const TWO_DAYS_AGO = { last_sent_at: new Date('2026-11-28T01:30:00Z'), recent: 0 };
const YESTERDAY = { last_sent_at: new Date('2026-11-29T01:30:00Z'), recent: 1 };

test('windowOf: from today to fourteen days ahead', () => {
    assert.equal(I.DAYS_BEFORE_ETA, 14);
    assert.deepEqual(I.windowOf('2026-11-30'), { from: '2026-11-30', to: '2026-12-14' });
    assert.deepEqual(I.windowOf('2026-12-24'), { from: '2026-12-24', to: '2027-01-07' });
    assert.equal(I.addDays('2028-02-28', 2), '2028-03-01');
});

test('the pace: every other day, with room for a run a little earlier than the last', () => {
    assert.equal(I.REPEAT_DAYS, 2);
    assert.ok(I.MIN_GAP_HOURS > 24 && I.MIN_GAP_HOURS < 48, 'tomorrow is too soon; the same hour two days on is not');
});

test('dueSql: attached forwarders only, ETA in the window, not arrived, no invoice on the portal; being asked before does not end it', () => {
    const sql = I.dueSql('`jportal`').replace(/\s+/g, ' ');
    assert.match(sql, /FROM portal_forwarder_containers_v c JOIN forwarders f ON f\.id = c\.forwarder_id AND f\.deleted_at IS NULL/);
    // Never a forwarder that sees the container for a payment only.
    assert.match(sql, /c\.link_source IN \('booking', 'container', 'duty'\)/);
    assert.match(sql, /c\.eta IS NOT NULL AND DATE\(c\.eta\) BETWEEN \? AND \?/);
    assert.match(sql, /c\.arrived_on IS NULL/);
    assert.match(sql, /AND NOT EXISTS \(SELECT 1 FROM `jportal`\.forwarder_uploads u WHERE u\.shipment_id = c\.shipment_id AND u\.forwarder_id = c\.forwarder_id AND u\.kind = 'invoice'/);
    assert.equal(sql.split('?').length - 1, 2);
    // A container stays due until its invoice is in: what was sent before is not asked.
    assert.doesNotMatch(sql, /forwarder_invoice_reminder/);
});

test('invoiceSentSql: an invoice that arrived and was not sent back; one taken back or rejected does not count', () => {
    const sql = I.invoiceSentSql('`jportal`', 'a.s', 'a.f').replace(/\s+/g, ' ');
    assert.match(sql, /u\.shipment_id = a\.s AND u\.forwarder_id = a\.f/);
    assert.match(sql, /u\.kind = 'invoice' AND u\.upload_status = 'sent' AND u\.final_key IS NOT NULL/);
    assert.match(sql, /COALESCE\(u\.review_status, 'open'\) <> 'rejected'/);
});

test('groupByForwarder: one group per forwarder, its containers by ETA', () => {
    const groups = I.groupByForwarder([
        due(12, 4, 'DCG', '340', '2026-12-10'),
        due(11, 4, 'DCG', '339', '2026-12-05', 'CSQU3054383'),
        due(13, 7, 'Haulier Ltd', '341', '2026-12-01'),
    ]);
    assert.equal(groups.length, 2);
    assert.deepEqual(groups[0].containers.map(c => [c.reference, c.eta, c.ecn]), [['339', '2026-12-05', 'CSQU3054383'], ['340', '2026-12-10', null]]);
    assert.deepEqual([groups[1].forwarderId, groups[1].forwarderName], [7, 'Haulier Ltd']);
});

test('reminderBlockHtml: one container links to its page, several to the list; a later email says which reminder it is', () => {
    const base = { portalBase: 'https://portal.example.com', registerUrl: 'https://portal.example.com/register' };
    const one = I.reminderBlockHtml({ ...base, containers: [{ shipmentId: 11, reference: '33<9>', ecn: 'CSQU3054383', vessel: 'EVER A', eta: '2026-12-05' }] });
    assert.match(one, /33&lt;9&gt;/);
    assert.match(one, /CSQU3054383 · EVER A · ETA \/ 预计到港 2026-12-05/);
    assert.equal(one.split('href="https://portal.example.com/freight-containers/11"').length - 1, 3, 'the line, the button and the address to copy');
    assert.doesNotMatch(one, /Reminder #/);
    assert.match(one, /sent every other working day until we have your invoice/);
    const two = I.reminderBlockHtml({ ...base, reminderNumber: 3, containers: [{ shipmentId: 11, reference: '339' }, { shipmentId: 12, reference: '340' }] });
    assert.match(two, /Reminder #3 · 第 3 次提醒/);
    assert.match(two, /href="https:\/\/portal\.example\.com\/freight-containers\/11"/);
    assert.match(two, /href="https:\/\/portal\.example\.com\/freight-containers\/12"/);
    assert.match(two, /href="https:\/\/portal\.example\.com\/freight-containers"/);
});

test('sweep: nothing at a weekend, and nothing without the portal address', async () => {
    const pool = fakePool({ rows: [due(11, 4, 'DCG', '339', '2026-12-05')] });
    assert.equal((await runner(pool, { today: '2026-11-28' }).run()).aborted, 'weekend');
    assert.equal((await runner(pool, { env: {} }).run()).aborted, 'no_portal_url');
    assert.equal(pool.queries.length, 0);
});

test('sweep: a first email per forwarder covers its due containers, claimed first and logged as a new Email Receipts row', async () => {
    const pool = fakePool({
        rows: [due(11, 4, 'DCG', '339', '2026-12-05'), due(12, 4, 'DCG', '340', '2026-12-10'), due(13, 7, 'Haulier Ltd', '341', '2026-12-01')],
        contacts: { 4: ['Mei@dcg.example', 'mei@dcg.example', 'bo@dcg.example'], 7: ['h@haulier.example'] },
    });
    const { sent, approved, run } = runner(pool);
    const summary = await run();
    assert.deepEqual([summary.containers, summary.forwarders, summary.sent, summary.failed], [3, 2, 2, 0]);
    assert.deepEqual(summary.window, { from: '2026-11-30', to: '2026-12-14' });
    assert.equal(sent.length, 2);
    assert.deepEqual(sent[0].to, ['mei@dcg.example', 'bo@dcg.example']);
    assert.equal(sent[0].subject, 'Invoice needed – container 339, 340 / 请上传发票');
    assert.match(sent[0].html, /freight-containers\/11/);
    assert.match(sent[0].html, /freight-containers\/12/);
    assert.doesNotMatch(sent[0].html, /freight-containers\/13|Reminder #/);
    assert.equal(sent[1].subject, 'Invoice needed – container 341 / 请上传发票');
    // The window is bound, not the server's day.
    assert.deepEqual(wrote(pool, /^SELECT c\.shipment_id, c\.forwarder_id/)[0].params, ['2026-11-30', '2026-12-14']);
    // The forwarder is claimed before its email goes; the recipients are pre-approved.
    assert.deepEqual(wrote(pool, /^INSERT INTO forwarder_invoice_reminder_claims/).map(q => q.params), [[4, 0], [7, 0]]);
    assert.deepEqual(approved[0].emails, ['mei@dcg.example', 'bo@dcg.example']);
    // The email's row, with every container it asked about.
    assert.deepEqual(wrote(pool, /^INSERT INTO forwarder_invoice_reminders /)[0].params.slice(0, 5), [4, 'DCG', 0, '["mei@dcg.example","bo@dcg.example"]', null]);
    assert.deepEqual(wrote(pool, /^INSERT INTO forwarder_invoice_reminder_containers/).map(q => q.params), [
        [100, 11, 4, 0, '339', '2026-12-05'], [100, 12, 4, 0, '340', '2026-12-10'], [101, 13, 7, 0, '341', '2026-12-01'],
    ]);
    assert.equal(wrote(pool, /^UPDATE forwarder_invoice_reminder_claims SET send_count = send_count \+ 1/).length, 2);
    // One receipt each: a portal email with no action_url, so the 48 hour sweep leaves it to this one.
    const receipts = wrote(pool, /^INSERT INTO email_receipts/);
    assert.equal(receipts.length, 2);
    assert.deepEqual(receipts[0].params.slice(1, 4), ['forwarder_invoice_reminder', 'forwarder_invoice_reminders', 100]);
    assert.deepEqual(receipts[0].params.slice(6), ['portal', null]);
});

test('sweep: two days on, the forwarder is emailed again about what it still owes, as a reminder under the same receipt', async () => {
    const pool = fakePool({
        // 339 has its invoice now and is no longer due; 340 is still owed, and 342 became due since.
        rows: [due(12, 4, 'DCG', '340', '2026-12-10'), due(14, 4, 'DCG', '342', '2026-12-14')],
        contacts: { 4: ['mei@dcg.example'] },
        claims: { 4: TWO_DAYS_AGO },
        asked: { 4: 2 },
        receipts: [{ id: 900, reminder_count: 1, forwarder_id: 4, shipment_id: 11 }, { id: 900, reminder_count: 1, forwarder_id: 4, shipment_id: 12 }],
    });
    const { sent, run } = runner(pool);
    const summary = await run();
    assert.equal(summary.sent, 1);
    assert.equal(sent[0].subject, 'Invoice needed – container 340, 342 / 请上传发票');
    assert.match(sent[0].html, /Reminder #2 · 第 2 次提醒/);
    assert.doesNotMatch(sent[0].html, /freight-containers\/11/);
    // Claimed by moving its last email forward, under the gap.
    assert.equal(wrote(pool, /^INSERT INTO forwarder_invoice_reminder_claims/).length, 0);
    assert.match(wrote(pool, /^UPDATE forwarder_invoice_reminder_claims SET last_sent_at = UTC_TIMESTAMP\(\)/)[0].sql, /last_sent_at <= UTC_TIMESTAMP\(\) - INTERVAL 44 HOUR/);
    // The receipt still has a container that is due (340): it stays open, and this email is a reminder under it.
    assert.equal(wrote(pool, /^UPDATE email_receipts SET confirmed_at/).length, 0);
    assert.equal(wrote(pool, /^INSERT INTO email_receipts/).length, 0);
    const reminder = wrote(pool, /^INSERT INTO email_receipt_reminders/)[0];
    assert.deepEqual(reminder.params.slice(0, 2), [900, 2]);
    assert.equal(reminder.params[6], null); // automatic
    // Both containers are on this email's own row.
    assert.deepEqual(wrote(pool, /^INSERT INTO forwarder_invoice_reminder_containers/).map(q => q.params[1]), [12, 14]);
});

test('sweep: a forwarder emailed yesterday waits for its turn; one another run took is left to it', async () => {
    const pool = fakePool({
        rows: [due(11, 4, 'DCG', '339', '2026-12-05'), due(13, 7, 'Haulier Ltd', '341', '2026-12-01'), due(14, 9, 'Broker', '342', '2026-12-02')],
        contacts: { 4: ['mei@dcg.example'], 7: ['h@haulier.example'], 9: ['b@broker.example'] },
        claims: { 4: YESTERDAY },
        claimLost: [7],
    });
    const { sent, run } = runner(pool);
    const summary = await run();
    assert.deepEqual(summary.skipped, { filedByUs: 0, noContacts: 0, emailedRecently: 2 });
    assert.equal(summary.sent, 1);
    assert.deepEqual(sent[0].to, ['b@broker.example']);
    assert.equal(wrote(pool, /^INSERT INTO forwarder_invoice_reminders /).length, 1);
});

test('sweep: once nothing a receipt asked about is due, it is closed, and the next email starts a new one', async () => {
    const pool = fakePool({
        rows: [due(14, 4, 'DCG', '342', '2026-12-14')],
        contacts: { 4: ['mei@dcg.example'] },
        claims: { 4: TWO_DAYS_AGO },
        receipts: [
            { id: 900, reminder_count: 3, forwarder_id: 4, shipment_id: 11 }, { id: 900, reminder_count: 3, forwarder_id: 4, shipment_id: 12 },
            { id: 901, reminder_count: 0, forwarder_id: 7, shipment_id: 13 }, // a forwarder with nothing due any more
        ],
    });
    const { sent, run } = runner(pool);
    await run();
    assert.deepEqual(wrote(pool, /^UPDATE email_receipts SET confirmed_at = NOW\(\)/)[0].params, [[900, 901]]);
    assert.equal(sent.length, 1);
    assert.doesNotMatch(sent[0].html, /Reminder #/);
    assert.equal(wrote(pool, /^INSERT INTO email_receipt_reminders/).length, 0);
    assert.equal(wrote(pool, /^INSERT INTO email_receipts/).length, 1);

    // With nothing due at all, the receipts are still closed, and nobody is emailed.
    const none = fakePool({ rows: [], receipts: [{ id: 902, reminder_count: 1, forwarder_id: 4, shipment_id: 11 }] });
    const out = runner(none);
    await out.run();
    assert.deepEqual(wrote(none, /^UPDATE email_receipts SET confirmed_at = NOW\(\)/)[0].params, [[902]]);
    assert.equal(out.sent.length, 0);
});

test('sweep: a forwarder with no contact is skipped', async () => {
    const pool = fakePool({ rows: [due(11, 4, 'DCG', '339', '2026-12-05'), due(13, 7, 'Haulier Ltd', '341', '2026-12-01')], contacts: { 4: ['mei@dcg.example'] } });
    const { sent, run } = runner(pool);
    const summary = await run();
    assert.deepEqual(summary.skipped, { filedByUs: 0, noContacts: 1, emailedRecently: 0 });
    assert.equal(sent.length, 1);
    assert.deepEqual(wrote(pool, /^INSERT INTO forwarder_invoice_reminder_claims/).map(q => q.params[0]), [4]);
});

test('sweep: a failed send gives the forwarder back; a configuration problem stops the run', async () => {
    const rows = [due(11, 4, 'DCG', '339', '2026-12-05'), due(13, 7, 'Haulier Ltd', '341', '2026-12-01')];
    const contacts = { 4: ['mei@dcg.example'], 7: ['h@haulier.example'] };
    const pool = fakePool({ rows, contacts, claims: { 7: TWO_DAYS_AGO } });
    const summary = await runner(pool, { sendEmail: async () => ({ ok: false, reason: 'ses_error', status: 500 }) }).run();
    assert.deepEqual([summary.sent, summary.failed], [0, 2]);
    // A first claim is removed; a later one is put back to when its last email went.
    assert.deepEqual(wrote(pool, /^DELETE FROM forwarder_invoice_reminder_claims WHERE forwarder_id = \? AND held = \? AND send_count = 0/)[0].params, [4, 0]);
    assert.deepEqual(wrote(pool, /^UPDATE forwarder_invoice_reminder_claims SET last_sent_at = \? WHERE/)[0].params, [TWO_DAYS_AGO.last_sent_at, 7, 0]);
    assert.equal(wrote(pool, /^INSERT INTO (email_receipts|forwarder_invoice_reminders) /).length, 0);

    const stopped = fakePool({ rows, contacts });
    const second = await runner(stopped, { sendEmail: async () => ({ ok: false, reason: 'ses_not_configured' }) }).run();
    assert.equal(second.failed, 1);

    // Recipients who cannot be pre-approved could not sign in: nothing is sent, and the claim goes back.
    const blocked = fakePool({ rows, contacts });
    const third = runner(blocked, { preapprove: async () => { throw new Error('deadlock'); } });
    const out = await third.run();
    assert.deepEqual([out.sent, out.failed, third.sent.length], [0, 2, 0]);
});

test('sweep: a dry run sends and writes nothing, says whose turn it is not, and works before the migration', async () => {
    const rows = [due(11, 4, 'DCG', '339', '2026-12-05', 'CSQU3054383'), due(13, 7, 'Haulier Ltd', '341', '2026-12-01')];
    const contacts = { 4: ['mei@dcg.example'], 7: ['h@haulier.example'] };
    const pool = fakePool({ rows, contacts, claims: { 7: YESTERDAY }, asked: { 4: 1 } });
    const { sent, approved, run } = runner(pool, { dryRun: true });
    const summary = await run();
    assert.equal(summary.skipped.emailedRecently, 1);
    assert.deepEqual(summary.emails, [{
        forwarder: 'DCG', forwarderId: 4, to: ['mei@dcg.example'], subject: 'Invoice needed – container 339 / 请上传发票', emailNumber: 2,
        containers: [{ shipmentId: 11, reference: '339', ecn: 'CSQU3054383', eta: '2026-12-05' }],
    }]);
    assert.equal(sent.length + approved.length, 0);
    assert.equal(wrote(pool, /^(INSERT|UPDATE|DELETE)/).length, 0);

    const before = fakePool({ rows, contacts, noClaims: true });
    const early = await runner(before, { dryRun: true }).run();
    assert.equal(early.notMigrated, true);
    assert.equal(early.emails.length, 2);
});

test('sameCompany / invoiceHeld: an invoice our team filed under one of the forwarder\'s names is held; a supplier keeps its own paper', () => {
    assert.equal(I.sameCompany('DCG', ' dcg '), true);
    assert.equal(I.sameCompany('DCG', 'DCG Logistics Ltd'), true);
    assert.equal(I.sameCompany('Quality Freight', 'DCG'), false);
    assert.equal(I.sameCompany('Suzhou Sunmed', 'Suzhou Kangli'), false);
    assert.equal(I.sameCompany('', 'DCG'), false);
    const held = (documents, extra = {}) => I.invoiceHeld({ forwarderId: 4, names: ['DCG'], documents, suppliersOnBoard: [], ...extra });
    assert.equal(held([{ supplier_name: 'DCG Logistics', forwarder_id: null }]), true);
    assert.equal(held([{ supplier_name: 'Suzhou Sunmed Co., Ltd', forwarder_id: null }]), false);
    // Accepted from the portal: its forwarder's, whatever name it was filed under.
    assert.equal(held([{ supplier_name: 'Anything', forwarder_id: 4 }]), true);
    assert.equal(held([{ supplier_name: 'DCG', forwarder_id: 9 }]), false);
    // Filed under a payee name of its payments there.
    assert.equal(held([{ supplier_name: 'Dragon Cargo', forwarder_id: null }], { names: ['DCG', 'Dragon Cargo Group'] }), true);
    // A supplier with goods on board keeps its own paper, even when its name resembles the forwarder's.
    assert.equal(held([{ supplier_name: 'DCG Medical', forwarder_id: null }], { suppliersOnBoard: ['DCG Medical Co., Ltd'] }), false);
    assert.equal(held([]), false);
});

test('sweep: once our team file a forwarder\'s invoice on a container, that forwarder is no longer asked for it', async () => {
    const pool = fakePool({
        rows: [due(11, 4, 'DCG', '339', '2026-12-05'), due(12, 4, 'DCG', '340', '2026-12-10'), due(11, 7, 'Quality Freight', '339', '2026-12-05'), due(13, 9, 'Broker', '341', '2026-12-08')],
        contacts: { 4: ['mei@dcg.example'], 7: ['k@quality.example'], 9: ['b@broker.example'] },
        // All three were emailed two days ago: it is their turn again.
        claims: { 4: TWO_DAYS_AGO, 7: TWO_DAYS_AGO, 9: TWO_DAYS_AGO },
        documents: [
            { shipment_id: 11, supplier_name: 'DCG', forwarder_id: null },             // DCG's, filed by hand on 339
            { shipment_id: 12, supplier_name: 'Suzhou Sunmed', forwarder_id: null },   // a supplier's, on 340
            { shipment_id: 13, supplier_name: 'Customs Agents', forwarder_id: null },  // the broker's, under its payee name
        ],
        payees: [{ shipment_id: 13, forwarder_id: 9, supplier_name: 'Customs Agents Ltd' }],
        onBoard: [{ shipment_id: 12, name: 'Suzhou Sunmed Co., Ltd' }],
        receipts: [{ id: 950, reminder_count: 0, forwarder_id: 9, shipment_id: 13 }],
    });
    const { sent, run } = runner(pool);
    const summary = await run();
    assert.equal(summary.skipped.filedByUs, 2);
    assert.deepEqual([summary.containers, summary.forwarders, summary.sent], [2, 2, 2]);
    // DCG is still asked for 340; the delivery company is still asked for 339, where only DCG's invoice is held.
    assert.equal(sent[0].subject, 'Invoice needed – container 340 / 请上传发票');
    assert.deepEqual(sent[1].to, ['k@quality.example']);
    assert.equal(sent[1].subject, 'Invoice needed – container 339 / 请上传发票');
    // The broker is not claimed or emailed, and its Email Receipts row is closed: we hold what it asked for.
    assert.deepEqual(wrote(pool, /^UPDATE forwarder_invoice_reminder_claims SET last_sent_at = UTC_TIMESTAMP\(\)/).map(q => q.params[0]), [4, 7]);
    assert.deepEqual(wrote(pool, /^UPDATE email_receipts SET confirmed_at = NOW\(\)/)[0].params, [[950]]);
});

test('sweep on hold: the email goes to the hold inbox only, names who it was for, and is paced apart from real sends', async () => {
    const pool = fakePool({
        rows: [due(11, 4, 'DCG', '339', '2026-12-05')],
        contacts: { 4: ['mei@dcg.example', 'bo@dcg.example'] },
    });
    const { sent, approved, run } = runner(pool, { holdTo: 'dev@inbox.example' });
    const summary = await run();
    assert.equal(summary.heldTo, 'dev@inbox.example');
    assert.equal(summary.sent, 1);
    assert.deepEqual(sent[0].to, ['dev@inbox.example']);
    assert.equal(sent[0].subject, '[for mei@dcg.example, bo@dcg.example] Invoice needed – container 339 / 请上传发票');
    assert.match(sent[0].html, /On hold: not sent to the forwarder\./);
    assert.match(sent[0].html, /would have gone to: mei@dcg\.example, bo@dcg\.example/);
    // Nobody of the forwarder's is pre-approved on the portal, and nothing is put on Email Receipts.
    assert.equal(approved.length, 0);
    assert.equal(wrote(pool, /^INSERT INTO (email_receipts|email_receipt_reminders)/).length, 0);
    // Paced and recorded as held, with who it was for: a real send has its own pace.
    assert.deepEqual(wrote(pool, /^SELECT last_sent_at, .* FROM forwarder_invoice_reminder_claims/)[0].params, [4, 1]);
    assert.deepEqual(wrote(pool, /^INSERT INTO forwarder_invoice_reminder_claims/)[0].params, [4, 1]);
    assert.deepEqual(wrote(pool, /^SELECT COUNT\(DISTINCT c\.reminder_id\) AS n/)[0].params.slice(0, 2), [4, 1]);
    assert.deepEqual(wrote(pool, /^INSERT INTO forwarder_invoice_reminders /)[0].params.slice(0, 5), [4, 'DCG', 1, '["dev@inbox.example"]', '["mei@dcg.example","bo@dcg.example"]']);
    assert.deepEqual(wrote(pool, /^INSERT INTO forwarder_invoice_reminder_containers/)[0].params, [100, 11, 4, 1, '339', '2026-12-05']);

    // A dry run on hold says both.
    const dry = fakePool({ rows: [due(11, 4, 'DCG', '339', '2026-12-05')], contacts: { 4: ['mei@dcg.example'] } });
    const out = await runner(dry, { holdTo: 'dev@inbox.example', dryRun: true }).run();
    assert.deepEqual([out.emails[0].to, out.emails[0].heldFor], [['dev@inbox.example'], ['mei@dcg.example']]);
});

test('the hold is on: by default every email goes to the hold inbox', async () => {
    assert.match(String(I.HOLD_INBOX), /^[^\s@]+@[^\s@]+$/);
    const pool = fakePool({ rows: [due(11, 4, 'DCG', '339', '2026-12-05')], contacts: { 4: ['mei@dcg.example'] } });
    const { sent, run } = runner(pool, { holdTo: undefined });
    await run();
    assert.deepEqual(sent[0].to, [I.HOLD_INBOX]);
});

test('sweep: without the portal\'s tables nobody is asked blind', async () => {
    const pool = fakePool({ noPortal: true });
    const { sent, run } = runner(pool);
    assert.equal((await run()).aborted, 'no_portal');
    assert.equal(sent.length, 0);
});

test('Email Receipts: confirmed once every container the email asked about has that forwarder\'s invoice', () => {
    const s = Object.fromEntries(portalSyncSteps('`jportal`')).forwarder_invoices_sent.replace(/\s+/g, ' ').trim();
    assert.match(s, /^UPDATE email_receipts r JOIN forwarder_invoice_reminders m ON m\.id = r\.send_id SET r\.confirmed_at = NOW\(\)/);
    assert.match(s, /r\.send_table = 'forwarder_invoice_reminders'/);
    // An email with no container on record confirms nothing.
    assert.match(s, /AND EXISTS \(SELECT 1 FROM forwarder_invoice_reminder_containers c WHERE c\.reminder_id = m\.id\)/);
    assert.match(s, /AND NOT EXISTS \(SELECT 1 FROM forwarder_invoice_reminder_containers c WHERE c\.reminder_id = m\.id AND NOT EXISTS \(SELECT 1 FROM `jportal`\.forwarder_uploads u WHERE u\.shipment_id = c\.shipment_id AND u\.forwarder_id = c\.forwarder_id AND u\.kind = 'invoice'/);
});
