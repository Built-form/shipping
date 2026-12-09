'use strict';

// The year-end cut-off routes (src/services/year-end-routes.js;
// docs/year-end.md) through the real Express, compression and Lambda adapter,
// against a scripted connection. No database, no network.
//
//   npm run test:unit

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const path = require('path');
const express = require('express');
const compression = require('compression');
const serverless = require('serverless-http');
const Y = require('../src/lib/year-end');
const { recordAuditStrict } = require('../src/lib/audit');
const { registerYearEndRoutes } = require('../src/services/year-end-routes');

const ORDERS_JS = fs.readFileSync(path.join(__dirname, '..', 'src', 'handlers', 'orders.js'), 'utf8');
const ADAPTER = { binary: ['application/json', 'image/*', 'application/javascript'] };
const NOW = Date.parse('2026-12-09T12:00:00Z');

const sqlError = (errno, over = {}) => Object.assign(new Error(`SECRET-IN-MESSAGE ${errno}`), { errno, code: `ER_${errno}`, sqlState: '42000', ...over });
const flat = sql => String(sql).replace(/\s+/g, ' ').trim();
const NAMES = new Map([
    ...Object.entries(Y.SQL).map(([name, sql]) => [flat(sql), name]),
    ['INSERT INTO audit_log (entity_type, entity_id, action, before_json, after_json, user_email) VALUES (?, ?, ?, ?, ?, ?)', 'audit'],
]);
const READS = ['orders', 'receipts', 'containers', 'shipments', 'shipmentLines', 'airShipments', 'forwarderBls', 'archive', 'decisions'];

// One container at sea on 30 June, and one consignment nobody tracked.
const AT_SEA = { id: 1, jf_code: 'JF0001', asin: null, product_name: 'Thing', quantity: 100, status: 'RECEIVED', po_number: 'ACME-01', supplier: 'ACME', container_number: '280', external_container_number: 'MRSU0461267', awb_number: null, vessel_name: null, shipped_date: null, estimated_departure_date: null, actual_ready_date: null, delivery_date: null, unit_price: '1.5000', dates: null };
const UNTRACKED = { ...AT_SEA, id: 2, container_number: '292', external_container_number: null, po_number: 'EUROFARM-10', supplier: 'EUROFARM', actual_ready_date: '2026-06-17' };
const ROWS = {
    orders: [AT_SEA, UNTRACKED],
    receipts: [
        { order_id: 1, received: 100, quarantined: 0, not_received: 0, first_at: '2026-07-06T09:00:00Z', last_at: '2026-07-06T09:00:00Z', not_received_at: null },
        { order_id: 2, received: 100, quarantined: 0, not_received: 0, first_at: '2026-07-07T09:00:00Z', last_at: '2026-07-07T09:00:00Z', not_received_at: null },
    ],
    containers: [{ container_number: 'MRSU0461267', shipping_line: 'Maersk', vessel_name: 'PARIS EXPRESS', voyage: '623N', pol_name: 'NINGBO', pod_name: 'FELIXSTOWE', departure_date: null, departure_is_actual: null, arrival_date: null, arrival_is_actual: null, milestones: [{ event: 'LOAD', is_actual: true, timestamp: '2026-05-21 12:00:00' }] }],
    shipments: [], shipmentLines: [], airShipments: [], forwarderBls: [], archive: [], decisions: [],
};
const KEY = 'ref:292|';
const SAVED = { id: 7, consignment_key: KEY, decision: 'include', note: 'B/L dated 24 June', decided_by_email: 'old@us.example', decided_at: '2026-12-01T10:00:00Z' };

function build({ answers = {}, userType = 'admin', deps = {} } = {}) {
    const asked = [];
    const log = [];
    const state = { held: 0, tx: [] };
    const conn = {
        query: async (sql, params) => {
            const name = NAMES.get(flat(sql));
            if (!name) throw new Error(`unknown statement: ${flat(sql).slice(0, 160)}`);
            asked.push({ name, params });
            const a = Object.hasOwn(answers, name) ? answers[name] : Object.hasOwn(ROWS, name) ? ROWS[name] : name === 'decisionInsert' ? { insertId: 11 } : [];
            if (a instanceof Error) throw a;
            return [a];
        },
        beginTransaction: async () => { state.tx.push('begin'); },
        commit: async () => { state.tx.push('commit'); },
        rollback: async () => { state.tx.push('rollback'); },
    };
    const app = express();
    app.use(compression());
    app.use(express.json());
    app.use((req, res, next) => { req.userEmail = 'me@us.example'; req.userType = userType; next(); });
    registerYearEndRoutes(app, {
        withConnection: async (fn) => { state.held++; try { return await fn(conn); } finally { state.held--; } },
        recordAuditStrict,
        log: Object.fromEntries(['info', 'warn', 'error'].map(level => [level, (...args) => log.push({ level, text: args.map(a => (a instanceof Error ? a.stack : typeof a === 'string' ? a : JSON.stringify(a))).join(' ') })])),
        now: () => NOW,
        ...deps,
    });
    const handler = serverless(app, ADAPTER);
    const call = async (method, url, body) => {
        const [rawPath, rawQueryString = ''] = url.split('?');
        const r = await handler({
            version: '2.0', rawPath, rawQueryString, isBase64Encoded: false,
            headers: { host: 'x', ...(body === undefined ? {} : { 'content-type': 'application/json' }) },
            body: body === undefined ? undefined : JSON.stringify(body),
            requestContext: { http: { method, path: rawPath, sourceIp: '127.0.0.1' } },
        }, {});
        const text = Buffer.from(r.body, r.isBase64Encoded ? 'base64' : 'utf8').toString();
        return { status: r.statusCode, headers: r.headers, text, body: /json/.test(r.headers['content-type'] || '') ? JSON.parse(text) : text };
    };
    return { call, asked, names: () => asked.map(a => a.name), log, state };
}
const expected = (over = {}) => Y.buildYearEnd({ cutOff: '2026-06-30', now: NOW, ...ROWS, ...over });

// ── The lists ───────────────────────────────────────────────────────────

test('list: one read of each source, sorted by the rule, never stored', async () => {
    const t = build();
    const r = await t.call('GET', '/api/v1/year-end?cutOff=2026-06-30');
    assert.equal(r.status, 200);
    assert.equal(r.headers['cache-control'], 'no-store');
    assert.deepEqual(t.names(), READS);
    assert.deepEqual(t.asked.find(a => a.name === 'decisions').params, ['2026-06-30']);
    assert.deepEqual(r.body, { ...expected(), canDecide: true, decisionsReady: true });
    assert.deepEqual(r.body.consignments.map(c => [c.ref, c.list]), [['280', 'inTransit'], ['292', 'toCheck']]);
    assert.deepEqual(t.state.tx, []);
});

test('list: the cut-off must be a real date that has passed', async () => {
    for (const [query, code] of [['', 'BAD_CUT_OFF'], ['?cutOff=30/06/2026', 'BAD_CUT_OFF'], ['?cutOff=2026-02-30', 'BAD_CUT_OFF'], ['?cutOff=2026-12-10', 'CUT_OFF_IN_FUTURE']]) {
        const t = build();
        const r = await t.call('GET', `/api/v1/year-end${query}`);
        assert.deepEqual([r.status, r.body.code], [400, code], query);
        assert.ok(r.body.error);
        assert.deepEqual(t.names(), []);
    }
    // Today is allowed.
    assert.equal((await build().call('GET', '/api/v1/year-end?cutOff=2026-12-09')).status, 200);
});

test('list: for admin and accountant users only', async () => {
    for (const userType of ['standard', 'warehouse', 'exec', null]) {
        const t = build({ userType });
        const r = await t.call('GET', '/api/v1/year-end?cutOff=2026-06-30');
        assert.deepEqual([r.status, r.body.code], [403, 'NOT_ALLOWED'], String(userType));
        assert.deepEqual(t.names(), []);
    }
    assert.equal((await build({ userType: 'accountant' }).call('GET', '/api/v1/year-end?cutOff=2026-06-30')).status, 200);
});

test('list: before the migration has run the lists still come, with no decisions, and nothing is logged as wrong', async () => {
    const t = build({ answers: { decisions: sqlError(1146) } });
    const r = await t.call('GET', '/api/v1/year-end?cutOff=2026-06-30');
    assert.equal(r.status, 200);
    assert.deepEqual(r.body.unavailable, [{ source: 'decisions', reason: 'NOT_SET_UP' }]);
    assert.equal(r.body.decisionsReady, false);
    assert.equal(r.body.consignments.length, 2);
    assert.deepEqual(t.log.filter(l => l.level === 'error'), []);
});

test('list: a side source that cannot be read is said; one the rule needs fails the request', async () => {
    const side = build({ answers: { archive: sqlError(1142) } });
    const a = await side.call('GET', '/api/v1/year-end?cutOff=2026-06-30');
    assert.equal(a.status, 200);
    assert.deepEqual(a.body.unavailable, [{ source: 'archive', reason: 'NO_ACCESS' }]);
    assert.equal(side.log.filter(l => l.level === 'error').length, 1);
    assert.ok(!JSON.stringify(side.log).includes('SECRET-IN-MESSAGE'));

    const needed = build({ answers: { receipts: sqlError(1146) } });
    const b = await needed.call('GET', '/api/v1/year-end?cutOff=2026-06-30');
    assert.deepEqual([b.status, b.body], [500, { error: 'An internal error occurred.', code: 'INTERNAL' }]);
    assert.ok(!b.text.includes('SECRET-IN-MESSAGE'));
});

test('list: a saved decision comes back on its consignment', async () => {
    const t = build({ answers: { decisions: [SAVED] } });
    const r = await t.call('GET', '/api/v1/year-end?cutOff=2026-06-30');
    assert.deepEqual(r.body.consignments.find(c => c.key === KEY).decision, { decision: 'include', note: 'B/L dated 24 June', by: 'old@us.example', at: '2026-12-01T10:00:00Z' });
});

// ── A decision ──────────────────────────────────────────────────────────

const put = (t, body) => t.call('PUT', '/api/v1/year-end/decision', body);
const writes = t => t.names().filter(n => !READS.includes(n));

test('decide: a first decision is stored with who and why, and logged, in one transaction', async () => {
    const t = build();
    const r = await put(t, { cutOff: '2026-06-30', key: KEY, decision: 'include', note: ' B/L dated 24 June ' });
    assert.equal(r.status, 200);
    assert.deepEqual(r.body, { key: KEY, decision: { decision: 'include', note: 'B/L dated 24 June', by: 'me@us.example', at: '2026-12-09T12:00:00.000Z' } });
    assert.deepEqual(writes(t), ['decisionOne', 'decisionInsert', 'audit']);
    assert.deepEqual(t.asked.find(a => a.name === 'decisionOne').params, ['2026-06-30', KEY]);
    assert.deepEqual(t.asked.find(a => a.name === 'decisionInsert').params, ['2026-06-30', KEY, '292', null, 'include', 'B/L dated 24 June', 'me@us.example']);
    assert.deepEqual(t.asked.find(a => a.name === 'audit').params, ['year_end_decision', 11, 'create', null, JSON.stringify({ cutOff: '2026-06-30', key: KEY, reference: '292', decision: 'include', note: 'B/L dated 24 June' }), 'me@us.example']);
    assert.deepEqual(t.state.tx, ['begin', 'commit']);
});

test('decide: changing one keeps what it was in the log', async () => {
    const t = build({ answers: { decisions: [SAVED], decisionOne: [{ id: 7, decision: 'include', note: 'B/L dated 24 June', decided_by_email: 'old@us.example' }] } });
    const r = await put(t, { cutOff: '2026-06-30', key: KEY, decision: 'exclude', note: 'B/L dated 2 July' });
    assert.equal(r.status, 200);
    assert.equal(r.body.decision.decision, 'exclude');
    assert.deepEqual(writes(t), ['decisionOne', 'decisionUpdate', 'audit']);
    assert.deepEqual(t.asked.find(a => a.name === 'decisionUpdate').params, ['exclude', 'B/L dated 2 July', 'me@us.example', 7]);
    assert.deepEqual(t.asked.find(a => a.name === 'audit').params, ['year_end_decision', 7, 'update', JSON.stringify({ decision: 'include', note: 'B/L dated 24 June' }), JSON.stringify({ decision: 'exclude', note: 'B/L dated 2 July' }), 'me@us.example']);
    assert.deepEqual(t.state.tx, ['begin', 'commit']);
});

test('decide: taking one back removes it and logs what it was; with none saved nothing is written', async () => {
    const t = build({ answers: { decisions: [SAVED], decisionOne: [{ id: 7, decision: 'include', note: 'B/L dated 24 June', decided_by_email: 'old@us.example' }] } });
    const r = await put(t, { cutOff: '2026-06-30', key: KEY, decision: null });
    assert.deepEqual([r.status, r.body], [200, { key: KEY, decision: null }]);
    assert.deepEqual(writes(t), ['decisionOne', 'decisionDelete', 'audit']);
    assert.deepEqual(t.asked.find(a => a.name === 'decisionDelete').params, [7]);
    assert.equal(t.asked.find(a => a.name === 'audit').params[2], 'delete');

    const none = build();
    const again = await put(none, { cutOff: '2026-06-30', key: KEY, decision: null });
    assert.deepEqual([again.status, again.body], [200, { key: KEY, decision: null }]);
    assert.deepEqual(writes(none), ['decisionOne']);
});

test('decide: only a consignment the rule could not sort takes a decision', async () => {
    const t = build();
    const r = await put(t, { cutOff: '2026-06-30', key: 'ref:280|MRSU0461267', decision: 'exclude', note: 'no' });
    assert.deepEqual([r.status, r.body.code, r.body.list], [409, 'NOT_TO_CHECK', 'inTransit']);
    assert.ok(r.body.error);
    assert.deepEqual(writes(t), []);
    assert.deepEqual(t.state.tx, ['begin', 'rollback']);

    const unknown = build();
    const u = await put(unknown, { cutOff: '2026-06-30', key: 'ref:999|', decision: 'exclude', note: 'no' });
    assert.deepEqual([u.status, u.body.code], [404, 'UNKNOWN_CONSIGNMENT']);
    assert.deepEqual(writes(unknown), []);
});

test('decide: a body that is not a decision is refused before anything is read', async () => {
    for (const [body, code] of [
        [{ cutOff: 'x', key: KEY, decision: 'include', note: 'y' }, 'BAD_CUT_OFF'],
        [{ cutOff: '2026-06-30', decision: 'include', note: 'y' }, 'BAD_KEY'],
        [{ cutOff: '2026-06-30', key: 'k'.repeat(191), decision: 'include', note: 'y' }, 'BAD_KEY'],
        [{ cutOff: '2026-06-30', key: KEY, decision: 'maybe', note: 'y' }, 'BAD_DECISION'],
        [{ cutOff: '2026-06-30', key: KEY, decision: 'include', note: '  ' }, 'BAD_DECISION'],
    ]) {
        const t = build();
        const r = await put(t, body);
        assert.deepEqual([r.status, r.body.code], [400, code], JSON.stringify(body));
        assert.ok(r.body.error);
        assert.deepEqual(t.names(), []);
    }
});

test('decide: for admin and accountant users only', async () => {
    const t = build({ userType: 'standard' });
    const r = await put(t, { cutOff: '2026-06-30', key: KEY, decision: 'include', note: 'y' });
    assert.deepEqual([r.status, r.body.code], [403, 'NOT_ALLOWED']);
    assert.deepEqual(t.names(), []);
    assert.equal((await put(build({ userType: 'accountant' }), { cutOff: '2026-06-30', key: KEY, decision: 'include', note: 'y' })).status, 200);
});

test('decide: before the migration has run it says so, and writes nothing', async () => {
    const t = build({ answers: { decisions: sqlError(1146), decisionOne: sqlError(1146) } });
    const r = await put(t, { cutOff: '2026-06-30', key: KEY, decision: 'include', note: 'y' });
    assert.deepEqual([r.status, r.body.code], [503, 'NOT_SET_UP']);
    assert.ok(r.body.error);
    assert.deepEqual(t.state.tx, ['begin', 'rollback']);
});

test('decide: a failed log entry undoes the decision', async () => {
    const t = build({ answers: { audit: sqlError(1205) } });
    const r = await put(t, { cutOff: '2026-06-30', key: KEY, decision: 'include', note: 'y' });
    assert.deepEqual([r.status, r.body.code], [500, 'INTERNAL']);
    assert.deepEqual(t.state.tx, ['begin', 'rollback']);
});

// ── Wiring ──────────────────────────────────────────────────────────────

test('orders.js registers the routes with the strict audit helper', () => {
    assert.match(ORDERS_JS, /require\('\.\.\/services\/year-end-routes'\)/);
    assert.match(ORDERS_JS, /registerYearEndRoutes\(app, \{[^}]*recordAuditStrict[^}]*\}\)/);
});

test('the routes load nothing that connects to a database', () => {
    const loaded = Object.keys(require.cache).map(f => f.replace(/\\/g, '/'));
    for (const file of ['src/handlers/orders.js', 'src/db/index.js', 'src/lib/portal-code.js']) {
        assert.ok(!loaded.some(f => f.endsWith(file)), file);
    }
});
