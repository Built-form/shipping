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
 * A pool of one fake connection. `data`: rows (the due rows), contacts
 * (addresses by forwarder id), taken (shipment ids another run already holds:
 * their insert answers a duplicate key), noLedger (the feature's tables are
 * not migrated), noPortal (the portal's schema is not on this server);
 * documents (the containers' balance invoices), payees (payment_extras rows),
 * typed (the name typed on each container), onBoard (suppliers with goods).
 */
function fakePool(data = {}) {
    const queries = [];
    let nextId = 100;
    const conn = {
        release() {},
        async beginTransaction() { queries.push({ sql: 'BEGIN', params: [] }); },
        async commit() { queries.push({ sql: 'COMMIT', params: [] }); },
        async rollback() { queries.push({ sql: 'ROLLBACK', params: [] }); },
        async query(sql, params = []) {
            const text = String(sql).replace(/\s+/g, ' ').trim();
            queries.push({ sql: text, params });
            if (/^SELECT c\.shipment_id, c\.forwarder_id/.test(text)) {
                if (data.noPortal) throw Object.assign(new Error("Table 'jportal.forwarder_uploads' doesn't exist"), { errno: 1146 });
                if (data.noLedger && /forwarder_invoice_reminder_containers/.test(text)) {
                    throw Object.assign(new Error("Table 'jfa.forwarder_invoice_reminder_containers' doesn't exist"), { errno: 1146 });
                }
                return [data.rows || []];
            }
            // What our team filed themselves, and what says whose it is.
            if (/FROM shipment_payment_documents/.test(text)) return [data.documents || []];
            if (/FROM payment_extras/.test(text)) return [data.payees || []];
            if (/FROM shipments WHERE id IN/.test(text)) return [data.typed || []];
            if (/^SELECT o\.shipment_id, o\.supplier AS name/.test(text)) return [data.onBoard || []];
            if (/FROM email_templates/.test(text)) return [[]];
            if (/FROM forwarder_contacts/.test(text)) return [((data.contacts || {})[params[0]] || []).map(email => ({ email }))];
            if (/^INSERT INTO forwarder_invoice_reminders /.test(text)) return [{ insertId: nextId++ }];
            if (/^INSERT INTO forwarder_invoice_reminder_containers/.test(text)) {
                if ((data.taken || []).includes(params[1])) throw Object.assign(new Error('Duplicate entry'), { errno: 1062 });
                return [{ insertId: nextId++ }];
            }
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

test('windowOf: from today to fourteen days ahead', () => {
    assert.equal(I.DAYS_BEFORE_ETA, 14);
    assert.deepEqual(I.windowOf('2026-11-30'), { from: '2026-11-30', to: '2026-12-14' });
    assert.deepEqual(I.windowOf('2026-12-24'), { from: '2026-12-24', to: '2027-01-07' });
    assert.equal(I.addDays('2028-02-28', 2), '2028-03-01');
});

test('dueSql: attached forwarders only, ETA in the window, not arrived, no invoice on the portal, not asked before', () => {
    const sql = I.dueSql('`jportal`').replace(/\s+/g, ' ');
    assert.match(sql, /FROM portal_forwarder_containers_v c JOIN forwarders f ON f\.id = c\.forwarder_id AND f\.deleted_at IS NULL/);
    // Never a forwarder that sees the container for a payment only.
    assert.match(sql, /c\.link_source IN \('booking', 'container', 'duty'\)/);
    assert.match(sql, /c\.eta IS NOT NULL AND DATE\(c\.eta\) BETWEEN \? AND \?/);
    assert.match(sql, /c\.arrived_on IS NULL/);
    assert.match(sql, /AND NOT EXISTS \(SELECT 1 FROM `jportal`\.forwarder_uploads u WHERE u\.shipment_id = c\.shipment_id AND u\.forwarder_id = c\.forwarder_id AND u\.kind = 'invoice'/);
    assert.match(sql, /NOT EXISTS \(SELECT 1 FROM forwarder_invoice_reminder_containers x WHERE x\.shipment_id = c\.shipment_id AND x\.forwarder_id = c\.forwarder_id AND x\.held = 0\)/);
    // On hold, "asked before" is what the hold inbox was sent: the forwarder's one email is not used up.
    assert.match(I.dueSql('`jportal`', { held: true }), /x\.held = 1\)/);
    assert.equal(sql.split('?').length - 1, 2);
    assert.doesNotMatch(I.dueSql('`jportal`', { ledger: false }), /forwarder_invoice_reminder_containers/);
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

test('reminderBlockHtml: one container links to its page, several to the list', () => {
    const base = { portalBase: 'https://portal.example.com', registerUrl: 'https://portal.example.com/register' };
    const one = I.reminderBlockHtml({ ...base, containers: [{ shipmentId: 11, reference: '33<9>', ecn: 'CSQU3054383', vessel: 'EVER A', eta: '2026-12-05' }] });
    assert.match(one, /33&lt;9&gt;/);
    assert.match(one, /CSQU3054383 · EVER A · ETA \/ 预计到港 2026-12-05/);
    assert.equal(one.split('href="https://portal.example.com/freight-containers/11"').length - 1, 3, 'the line, the button and the address to copy');
    const two = I.reminderBlockHtml({ ...base, containers: [{ shipmentId: 11, reference: '339' }, { shipmentId: 12, reference: '340' }] });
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

test('sweep: one email per forwarder covers its due containers, claimed first and logged on Email Receipts', async () => {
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
    assert.doesNotMatch(sent[0].html, /freight-containers\/13/);
    assert.equal(sent[1].subject, 'Invoice needed – container 341 / 请上传发票');
    // The window is bound, not the server's day.
    assert.deepEqual(wrote(pool, /^SELECT c\.shipment_id, c\.forwarder_id/)[0].params, ['2026-11-30', '2026-12-14']);
    // Stale claims go before anyone is read.
    assert.match(pool.queries[0].sql, /^DELETE c FROM forwarder_invoice_reminder_containers c JOIN forwarder_invoice_reminders m/);
    assert.match(pool.queries[1].sql, /^DELETE m FROM forwarder_invoice_reminders m WHERE m\.sent_at IS NULL AND m\.claimed_at < UTC_TIMESTAMP\(\) - INTERVAL 30 MINUTE/);
    // Each container is claimed (and committed) before its email goes; the recipients are pre-approved.
    assert.equal(wrote(pool, /^INSERT INTO forwarder_invoice_reminder_containers/).length, 3);
    assert.deepEqual(wrote(pool, /^INSERT INTO forwarder_invoice_reminder_containers/)[0].params, [100, 11, 4, 0, '339', '2026-12-05']);
    assert.equal(wrote(pool, /^COMMIT$/).length, 2);
    assert.deepEqual(approved[0].emails, ['mei@dcg.example', 'bo@dcg.example']);
    // One receipt each: a portal email with no action_url, so the 48 hour sweep never repeats it.
    const receipts = wrote(pool, /^INSERT INTO email_receipts/);
    assert.equal(receipts.length, 2);
    assert.deepEqual(receipts[0].params.slice(1, 4), ['forwarder_invoice_reminder', 'forwarder_invoice_reminders', 100]);
    assert.deepEqual(receipts[0].params.slice(6), ['portal', null]);
    assert.match(wrote(pool, /^UPDATE forwarder_invoice_reminders SET sent_at = UTC_TIMESTAMP\(\), sent_to/)[0].params[0], /mei@dcg\.example/);
});

test('sweep: a forwarder with no contact is skipped; a container another run holds is left to it', async () => {
    const pool = fakePool({
        rows: [due(11, 4, 'DCG', '339', '2026-12-05'), due(12, 4, 'DCG', '340', '2026-12-10'), due(13, 7, 'Haulier Ltd', '341', '2026-12-01'), due(14, 9, 'Broker', '342', '2026-12-02')],
        contacts: { 4: ['mei@dcg.example'], 9: ['b@broker.example'] },
        taken: [11, 14],
    });
    const { sent, run } = runner(pool);
    const summary = await run();
    assert.deepEqual(summary.skipped, { filedByUs: 0, noContacts: 1, alreadyAsked: 1 });
    assert.equal(summary.sent, 1);
    // DCG is asked about the one container this run holds; the broker's only one was taken.
    assert.equal(sent[0].subject, 'Invoice needed – container 340 / 请上传发票');
    assert.doesNotMatch(sent[0].html, /freight-containers\/11/);
    assert.equal(wrote(pool, /^ROLLBACK$/).length, 1);
});

test('sweep: a failed send gives the containers back; a configuration problem stops the run', async () => {
    const rows = [due(11, 4, 'DCG', '339', '2026-12-05'), due(13, 7, 'Haulier Ltd', '341', '2026-12-01')];
    const contacts = { 4: ['mei@dcg.example'], 7: ['h@haulier.example'] };
    const pool = fakePool({ rows, contacts });
    const summary = await runner(pool, { sendEmail: async () => ({ ok: false, reason: 'ses_error', status: 500 }) }).run();
    assert.deepEqual([summary.sent, summary.failed], [0, 2]);
    assert.equal(wrote(pool, /^DELETE FROM forwarder_invoice_reminders WHERE id = \? AND sent_at IS NULL/).length, 2);
    assert.equal(wrote(pool, /^INSERT INTO email_receipts/).length, 0);

    const stopped = fakePool({ rows, contacts });
    const second = await runner(stopped, { sendEmail: async () => ({ ok: false, reason: 'ses_not_configured' }) }).run();
    assert.equal(second.failed, 1);

    // Recipients who cannot be pre-approved could not sign in: nothing is sent, and the claim goes back.
    const blocked = fakePool({ rows, contacts });
    const third = runner(blocked, { preapprove: async () => { throw new Error('deadlock'); } });
    const out = await third.run();
    assert.deepEqual([out.sent, out.failed, third.sent.length], [0, 2, 0]);
});

test('sweep: a dry run sends and writes nothing, and works before the migration', async () => {
    const pool = fakePool({ rows: [due(11, 4, 'DCG', '339', '2026-12-05', 'CSQU3054383')], contacts: { 4: ['mei@dcg.example'] }, noLedger: true });
    const { sent, approved, run } = runner(pool, { dryRun: true });
    const summary = await run();
    assert.equal(summary.notMigrated, true);
    assert.deepEqual(summary.emails, [{
        forwarder: 'DCG', forwarderId: 4, to: ['mei@dcg.example'], subject: 'Invoice needed – container 339 / 请上传发票',
        containers: [{ shipmentId: 11, reference: '339', ecn: 'CSQU3054383', eta: '2026-12-05' }],
    }]);
    assert.equal(sent.length + approved.length, 0);
    assert.equal(wrote(pool, /^(INSERT|UPDATE|DELETE|BEGIN)/).length, 0);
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

test('sweep: a forwarder whose invoice our team filed on the container is not asked for it', async () => {
    const pool = fakePool({
        rows: [due(11, 4, 'DCG', '339', '2026-12-05'), due(12, 4, 'DCG', '340', '2026-12-10'), due(11, 7, 'Quality Freight', '339', '2026-12-05'), due(13, 9, 'Broker', '341', '2026-12-08')],
        contacts: { 4: ['mei@dcg.example'], 7: ['k@quality.example'], 9: ['b@broker.example'] },
        documents: [
            { shipment_id: 11, supplier_name: 'DCG', forwarder_id: null },             // DCG's, filed by hand on 339
            { shipment_id: 12, supplier_name: 'Suzhou Sunmed', forwarder_id: null },   // a supplier's, on 340
            { shipment_id: 13, supplier_name: 'Customs Agents', forwarder_id: null },  // the broker's, under its payee name
        ],
        payees: [{ shipment_id: 13, forwarder_id: 9, supplier_name: 'Customs Agents Ltd' }],
        onBoard: [{ shipment_id: 12, name: 'Suzhou Sunmed Co., Ltd' }],
    });
    const { sent, run } = runner(pool);
    const summary = await run();
    assert.equal(summary.skipped.filedByUs, 2);
    assert.deepEqual([summary.containers, summary.forwarders, summary.sent], [2, 2, 2]);
    // DCG is still asked for 340; the delivery company is still asked for 339, where only DCG's invoice is held.
    assert.equal(sent[0].subject, 'Invoice needed – container 340 / 请上传发票');
    assert.deepEqual(sent[1].to, ['k@quality.example']);
    assert.equal(sent[1].subject, 'Invoice needed – container 339 / 请上传发票');
    // Nothing is claimed for an invoice we hold.
    assert.deepEqual(wrote(pool, /^INSERT INTO forwarder_invoice_reminder_containers/).map(q => q.params[1]), [12, 11]);
});

test('sweep on hold: the email goes to the hold inbox only, names who it was for, and leaves the forwarder its one email', async () => {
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
    assert.equal(wrote(pool, /^INSERT INTO email_receipts/).length, 0);
    // Recorded apart: read and claimed as held, with who it was for.
    assert.match(wrote(pool, /^SELECT c\.shipment_id, c\.forwarder_id/)[0].sql, /x\.held = 1\)/);
    assert.deepEqual(wrote(pool, /^INSERT INTO forwarder_invoice_reminders /)[0].params, [4, 'DCG', 1]);
    assert.deepEqual(wrote(pool, /^INSERT INTO forwarder_invoice_reminder_containers/)[0].params, [100, 11, 4, 1, '339', '2026-12-05']);
    const recorded = wrote(pool, /^UPDATE forwarder_invoice_reminders SET sent_at = UTC_TIMESTAMP\(\), sent_to/)[0].params;
    assert.deepEqual(recorded.slice(0, 2), ['["dev@inbox.example"]', '["mei@dcg.example","bo@dcg.example"]']);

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
