'use strict';

// The Files page's list (GET /api/v1/files; docs/files.md) against the TEST
// database: is every document that should be in it there, once, and nothing
// else?
//
//   node tools/check-files.js [--stage test]
//
// Runs the page's own loader in a READ ONLY session and WRITES NOTHING. It runs
// it under both session collations: the one a direct connection has, as TEST
// has, and the one production's sessions have behind the RDS Proxy. A query that
// mixes them fails on production only (README, "Views and the proxy's
// collation"), so a pass under one of them proves nothing about the other.
//
// For each source it compares the ids in the list with the ids a SECOND query
// gives, written apart from the page's own (EXPECTED, below). Totals alone would
// not do: one file missing and one listed twice add up to the right number.
//
// Prints counts only: no file names, references, storage keys or people.
// TEST only: production is read when somebody asks for it, not by a flag.
//
// Exit codes: 0 all as expected, 1 something is not, 2 refused.

const path = require('path');
const zlib = require('zlib');
require('dotenv').config({ path: path.join(__dirname, '..', '.env'), quiet: true });
const mysql = require('mysql2/promise');
const F = require('../src/lib/files');
const { jportalSchema } = require('../src/lib/jportal');
const { inSnapshot, loadIndex } = require('../src/services/file-routes');
// Never src/handlers/orders.js: it WRITES to the database as it loads, on a
// connection of its own that the READ ONLY session here does not cover.
const { loadSupplierPaymentTargets } = require('../src/services/supplier-payment-targets');

const COLLATIONS = ['utf8mb4_unicode_ci', 'utf8mb4_0900_ai_ci'];
const jp = jportalSchema();
const LIVE_POS = 'SELECT id FROM purchase_orders WHERE deleted_at IS NULL';
const ofPo = table => `SELECT id FROM ${table} WHERE deleted_at IS NULL AND purchase_order_id IN (${LIVE_POS})`;
const live = table => `SELECT id FROM ${table} WHERE deleted_at IS NULL`;
const undecided = table => `SELECT id FROM ${jp}.${table} WHERE status NOT IN ('draft', 'discarded', 'imported')`;
const TELEX_WAITING = `SELECT t.id, t.transfer_id FROM ${jp}.telex_submissions t
    INNER JOIN ${jp}.file_transfers x ON x.id = t.transfer_id
    WHERE t.status NOT IN ('received', 'void') AND x.direction = 'from_supplier' AND x.status = 'sent' AND LENGTH(x.final_s3_key) > 0`;

// [ids that must be listed, every row of the table]
const EXPECTED = {
    'po-pdf': [ofPo('purchase_order_documents'), 'purchase_order_documents'],
    pi: [ofPo('purchase_order_invoices'), 'purchase_order_invoices'],
    'signed-pi': [ofPo('purchase_order_signed_pis'), 'purchase_order_signed_pis'],
    'po-payment': [ofPo('purchase_order_payments'), 'purchase_order_payments'],
    'draft-doc': [live('draft_container_documents'), 'draft_container_documents'],
    'qa-doc': [live('quality_assurance_documents'), 'quality_assurance_documents'],
    'packing-list': [live('packing_lists'), 'packing_lists'],
    photo: [live('container_photos'), 'container_photos'],
    'payment-doc': [live('shipment_payment_documents'), 'shipment_payment_documents'],
    telex: [live('shipment_telex_releases'), 'shipment_telex_releases'],
    'forwarder-doc': [live('shipment_forwarder_documents'), 'shipment_forwarder_documents'],
    clearance: ["SELECT id FROM shipment_clearance_instructions WHERE notice_id IN (SELECT id FROM freight_container_notices WHERE status <> 'failed')", 'shipment_clearance_instructions'],
    'customs-file': ["SELECT MIN(id) AS id FROM customs_entry_checks WHERE source = 'staff' AND bucket = 'ours' GROUP BY s3_key", 'customs_entry_checks'],
    'qc-report': [`${live('qc_reports')} AND status <> 'awaiting_upload'`, 'qc_reports'],
    'visit-file': [live('qc_visit_attachments'), 'qc_visit_attachments'],
    'pi-sub': [undecided('pi_submissions'), `${jp}.pi_submissions`],
    'pl-sub': [undecided('pl_submissions'), `${jp}.pl_submissions`],
    'ci-sub': [undecided('ci_submissions'), `${jp}.ci_submissions`],
    'fwd-upload': [`SELECT id FROM ${jp}.forwarder_uploads WHERE LENGTH(final_key) > 0 AND (upload_status = 'withdrawn' OR (upload_status = 'sent' AND review_status IN ('open', 'rejected')))`, `${jp}.forwarder_uploads`],
    'telex-sub': [`SELECT id FROM (${TELEX_WAITING}) w`, `${jp}.telex_submissions`],
    transfer: [`SELECT id FROM ${jp}.file_transfers WHERE status NOT IN ('draft', 'discarded')
        AND id NOT IN (SELECT transfer_id FROM (${TELEX_WAITING}) w)
        AND id NOT IN (SELECT transfer_id FROM ${jp}.telex_submissions WHERE status = 'received' AND transfer_id IS NOT NULL)`, `${jp}.file_transfers`],
};

// Portal uploads we accepted: listed as our filed copy, never as the upload.
const ACCEPTED = {
    'pi-sub': `SELECT COUNT(*) AS n FROM ${jp}.pi_submissions WHERE status = 'imported'`,
    'pl-sub': `SELECT COUNT(*) AS n FROM ${jp}.pl_submissions WHERE status = 'imported'`,
    'ci-sub': `SELECT COUNT(*) AS n FROM ${jp}.ci_submissions WHERE status = 'imported'`,
    'fwd-upload': `SELECT COUNT(*) AS n FROM ${jp}.forwarder_uploads WHERE upload_status = 'sent' AND review_status = 'received'`,
    'telex-sub': `SELECT COUNT(*) AS n FROM ${jp}.telex_submissions WHERE status = 'received' AND transfer_id IS NOT NULL`,
    'customs-file': "SELECT COUNT(*) - COUNT(DISTINCT s3_key) AS n FROM customs_entry_checks WHERE source = 'staff' AND bucket = 'ours'",
};

function refuse(why) {
    console.error(`Refused: ${why}`);
    process.exit(2);
}

async function run(conn, collation) {
    await conn.query(`SET NAMES utf8mb4 COLLATE ${collation}`);
    const [[session]] = await conn.query('SELECT @@collation_connection AS collation, @@transaction_read_only AS readOnly');
    if (session.collation !== collation || !Number(session.readOnly)) throw new Error('the session is not as asked for');
    const problems = [];
    const out = await inSnapshot(conn, async () => {
        const started = Date.now();
        const index = await loadIndex(conn, { loadSupplierPaymentTargets, log: { error: (...a) => console.error(...a) } });
        const ms = Date.now() - started;
        const rows = [];
        for (const source of Object.keys(F.SOURCES)) {
            if (!EXPECTED[source]) { problems.push(`${source}: no expected query in this tool`); continue; }
            const sent = index.files.filter(f => f.source === source).map(f => f.id);
            let expected; let total; let accepted;
            try {
                expected = (await conn.query(EXPECTED[source][0]))[0].map(r => Number(r.id));
                total = Number((await conn.query(`SELECT COUNT(*) AS n FROM ${EXPECTED[source][1]}`))[0][0].n);
                accepted = ACCEPTED[source] ? Number((await conn.query(ACCEPTED[source]))[0][0].n) : 0;
            } catch (e) {
                problems.push(`${source}: the expected query failed (${e.code})`);
                continue;
            }
            const missing = expected.filter(id => !sent.includes(id)).length;
            const extra = sent.filter(id => !expected.includes(id)).length;
            const twice = sent.length - new Set(sent).size;
            rows.push({ source, expected: expected.length, sent: sent.length, missing, extra, twice, 'left out': total - expected.length, 'of which copies': accepted });
            if (missing || extra || twice) problems.push(`${source}: ${missing} missing, ${extra} extra, ${twice} listed twice`);
        }
        return { index, ms, rows };
    });
    for (const u of out.index.unavailable) problems.push(`${u.source} is unavailable: ${u.reason}`);
    return { ...out, problems };
}

async function main() {
    const at = process.argv.indexOf('--stage');
    if (at >= 0 && process.argv[at + 1] !== 'test') refuse('this tool reads TEST only.');
    if (!/tes/i.test(process.env.DB_HOST || '')) refuse('.env does not name the TEST database.');

    const conn = await mysql.createConnection({
        host: process.env.DB_HOST, user: process.env.DB_USER, password: process.env.DB_PASSWORD, database: process.env.DB_NAME,
        port: process.env.DB_PORT || 3306, ssl: { rejectUnauthorized: false }, dateStrings: ['DATE'],
    });
    const problems = [];
    let last;
    try {
        await conn.query('SET SESSION TRANSACTION READ ONLY');
        for (const collation of COLLATIONS) {
            const r = await run(conn, collation);
            const text = JSON.stringify(r.index);
            const gz = zlib.gzipSync(text).length;
            console.log(`\n${collation}: ${r.index.files.length} files in ${r.ms} ms; ${Buffer.byteLength(text)} bytes, ${gz} gzipped`);
            problems.push(...r.problems.map(p => `${collation}: ${p}`));
            const same = { ...r.index, generatedAt: null };
            if (last && JSON.stringify(last.same) !== JSON.stringify(same)) problems.push('the two collations do not give the same list');
            last = { ...r, same };
        }
    } finally {
        await conn.end();
    }

    console.table(last.rows);
    const { index } = last;
    const count = f => index.files.filter(f).length;
    console.log('No link of their own (the page adds more through POs and containers):',
        Object.fromEntries(['containers', 'pos', 'payments', 'suppliers', 'forwarders'].map(k => [k, count(f => !f.links[k].length)])));
    console.log('No link to anything:', count(f => Object.values(f.links).every(l => !l.length) && !index.payments.some(p => p.paidFiles.some(([key]) => key === `${f.source}:${f.id}`))));
    console.log('Guessed links:', Object.fromEntries(['read', 'suggested'].map(how => [how, count(f => Object.values(f.links).some(l => l.some(([, h]) => h === how)))])),
        'matched payments:', index.payments.reduce((n, p) => n + p.paidFiles.filter(([, how]) => how === 'matched').length, 0));
    console.log('With an MRN:', count(f => f.refs.some(r => r.kind === 'mrn')), '· older versions:', count(f => !f.current), '· may have expired:', count(f => f.mayHaveExpired));
    console.log('States:', index.files.reduce((m, f) => ({ ...m, [f.state]: (m[f.state] || 0) + 1 }), {}));
    console.log('Records:', { containers: index.containers.length, cancelled: index.containers.filter(c => c.cancelled).length, purchaseOrders: index.purchaseOrders.length, payments: index.payments.length, forwarders: index.forwarders.length, onBoard: index.onBoard.length });

    if (problems.length) {
        console.log('\nPROBLEMS');
        for (const p of problems) console.log(`  ${p}`);
        process.exit(1);
    }
    console.log('\nEvery source matches, under both collations.');
    process.exit(0);
}

main().catch((e) => {
    console.error('Failed:', e.code || e.message);
    process.exit(1);
});
