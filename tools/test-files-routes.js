'use strict';

// The Files routes (src/services/file-routes.js; docs/files.md) through the
// real Express, compression and Lambda adapter, against a scripted connection
// and S3: one snapshot on one connection, what a failing query costs, what the
// answer weighs, and what may be opened and how. No database, no network.
//
//   npm run test:unit

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const { execFileSync } = require('child_process');
const express = require('express');
const compression = require('compression');
const serverless = require('serverless-http');
const { S3Client } = require('@aws-sdk/client-s3');
const F = require('../src/lib/files');
const { registerFileRoutes } = require('../src/services/file-routes');

const ORDERS_JS = fs.readFileSync(path.join(__dirname, '..', 'src', 'handlers', 'orders.js'), 'utf8');
const ADAPTER = { binary: ['application/json', 'image/*', 'application/javascript'] };
const LAMBDA_LIMIT = 6 * 1024 * 1024;
const NOW = Date.parse('2026-11-30T12:00:00Z');
const AT = '2026-11-01T09:00:00Z';
const UUID = '00000000-0000-4000-8000-000000000001';

const sqlError = (errno, over = {}) => Object.assign(new Error(`SECRET-IN-MESSAGE ${errno}`), { errno, code: `ER_${errno}`, sqlState: '42000', ...over });
const flat = sql => String(sql).replace(/\s+/g, ' ').trim();

// Which query of the index a statement is.
const NAMES = new Map([
    ...Object.entries(F.RECORD_SQL).map(([k, sql]) => [flat(sql), `records.${k}`]),
    ...Object.entries(F.PAYMENT_SQL).map(([k, sql]) => [flat(sql), `payments.${k}`]),
    [flat(F.CHECKS_SQL), 'customs-checks'],
    [flat(F.photoForwarderSql('`jportal`')), 'photo-forwarders'],
    ...Object.keys(F.SOURCES).map(s => [flat(F.listSql(s, '`jportal`')), s]),
    ...Object.keys(F.SOURCES).map(s => [flat(F.oneSql(s, '`jportal`')), `one:${s}`]),
    ...Object.entries(F.SOURCES).filter(([, d]) => d.also).map(([s, d]) => [flat(d.also), `also:${s}`]),
    ['START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY', 'start'],
    ['SELECT @@transaction_isolation AS level', 'isolation'],
    ['ROLLBACK', 'rollback'],
    // What src/lib/audit.js writes: the real helper runs here, not a copy of it.
    ['INSERT INTO audit_log (entity_type, entity_id, action, before_json, after_json, user_email) VALUES (?, ?, ?, ?, ?, ?)', 'audit'],
]);

function build({ answers = {}, head = {}, deps = {}, env = { PI_UPLOADS_BUCKET: 'portal-bucket' } } = {}) {
    const asked = [];
    const log = [];
    const s3Calls = [];
    const audits = [];
    const state = { held: 0, most: 0, opened: 0, destroyed: 0, targetsAskedOn: null, targetLines: null };
    const conn = {
        query: async (sql, params) => {
            const name = NAMES.get(flat(sql));
            if (!name) throw new Error(`unknown statement: ${flat(sql).slice(0, 160)}`);
            asked.push({ name, params });
            const a = Object.hasOwn(answers, name) ? answers[name] : name === 'isolation' ? [{ level: 'REPEATABLE-READ' }] : [];
            if (a instanceof Error) throw a;
            if (name === 'audit') {
                const [entityType, entityId, action, before, after, userEmail] = params;
                audits.push({ entityType, entityId, action, before, after: JSON.parse(after), userEmail, s3Before: s3Calls.map(x => x.name) });
            }
            return [typeof a === 'function' ? a(params) : a];
        },
        destroy: () => { state.destroyed++; },
    };
    const s3 = new S3Client({ region: 'eu-north-1', credentials: { accessKeyId: 'AKIDTEST', secretAccessKey: 'test' } });
    s3.send = async (cmd) => {
        s3Calls.push({ name: cmd.constructor.name, held: state.held, ...cmd.input });
        const a = head[cmd.constructor.name] ?? {};
        if (a instanceof Error) throw a;
        return a;
    };
    const app = express();
    app.use(compression());
    app.use((req, res, next) => { req.userType = req.get('x-test-user') || 'standard'; req.userEmail = `${req.userType}@us.example`; next(); });
    registerFileRoutes(app, {
        withConnection: async (fn) => {
            state.held++; state.opened++; state.most = Math.max(state.most, state.held);
            try { return await fn(conn); } finally { state.held--; }
        },
        ready: async () => {},
        s3, poBucket: 'po-bucket', env,
        loadSupplierPaymentTargets: async (c, lines) => { state.targetsAskedOn = c; state.targetLines = lines; return new Map(); },
        log: Object.fromEntries(['info', 'warn', 'error'].map(level => [level, (...args) => log.push({ level, text: args.map(a => (a instanceof Error ? a.stack : typeof a === 'string' ? a : JSON.stringify(a))).join(' ') })])),
        now: () => NOW,
        ...deps,
    });
    const handler = serverless(app, ADAPTER);
    const raw = async (url, headers = {}) => {
        const [rawPath, rawQueryString = ''] = url.split('?');
        return handler({
            version: '2.0', rawPath, rawQueryString, headers: { host: 'x', ...headers }, isBase64Encoded: false,
            requestContext: { http: { method: 'GET', path: rawPath, sourceIp: '127.0.0.1' } },
        }, {});
    };
    const call = async (url, headers) => {
        const r = await raw(url, headers);
        const text = Buffer.from(r.body, r.isBase64Encoded ? 'base64' : 'utf8').toString();
        return { status: r.statusCode, headers: r.headers, body: /json/.test(r.headers['content-type'] || '') ? JSON.parse(text) : text };
    };
    return { call, raw, asked, names: () => asked.map(a => a.name), log, s3Calls, audits, state, conn };
}

const PI = { id: 2, purchase_order_id: 1, filename: 'PI-PRIVATE.pdf', s3_key: 'pi/k/PI.pdf', content_type: 'application/pdf', file_size: 11, uploaded_by_email: 'a@us.com', at_iso: AT };
const CUSTOMS = { id: 11, shipment_id: 319, kind: null, filename: 'cds.pdf', s3_key: 'customs-checks/u/cds.pdf', content_type: 'application/pdf', file_size: 19, at_iso: AT };
const PORTAL = ['pi-sub', 'pl-sub', 'ci-sub', 'fwd-upload', 'telex-sub', 'transfer'];

// ── The index ───────────────────────────────────────────────────────────

test('index: one connection, one read-only snapshot, every query once, ended by ROLLBACK', async () => {
    const t = build({ answers: { pi: [PI], 'payments.lines': [{ payment_id: 5, target_kind: 'pi', target_id: 70, paid_with_json: null }] } });
    const r = await t.call('/api/v1/files');
    assert.equal(r.status, 200);
    assert.deepEqual(t.names().slice(0, 2), ['start', 'isolation']);
    assert.equal(t.names().at(-1), 'rollback');
    const reads = t.names().slice(2, -1);
    assert.deepEqual([...reads].sort(), [
        ...Object.keys(F.RECORD_SQL).map(k => `records.${k}`), ...Object.keys(F.PAYMENT_SQL).map(k => `payments.${k}`),
        'customs-checks', 'photo-forwarders', ...Object.keys(F.SOURCES), 'also:qc-report', 'also:visit-file',
    ].sort());
    assert.equal(reads[0], 'records.shipments');
    assert.ok(reads.indexOf('customs-checks') < reads.indexOf('po-pdf'));
    assert.deepEqual([t.state.opened, t.state.most, t.state.destroyed, t.s3Calls.length], [1, 1, 0, 0]);
    assert.equal(t.state.targetsAskedOn, t.conn);
    assert.deepEqual(t.state.targetLines, [{ kind: 'pi', id: 70 }]);
    assert.deepEqual([r.body.generatedAt, r.body.files.map(f => f.name), r.body.unavailable], ['2026-11-30T12:00:00.000Z', ['PI-PRIVATE.pdf'], []]);
});

test('index: JSON, never stored, the same for every role', async () => {
    const seen = [];
    for (const user of ['admin', 'standard', 'accountant']) {
        const r = await build({ answers: { pi: [PI], 'fwd-upload': [] } }).call('/api/v1/files', { 'x-test-user': user });
        assert.equal(r.headers['content-type'], 'application/json; charset=utf-8');
        assert.equal(r.headers['cache-control'], 'no-store');
        seen.push(JSON.stringify(r.body));
    }
    assert.equal(new Set(seen).size, 1);
});

test('index: any isolation but REPEATABLE-READ is refused before anything is read', async () => {
    for (const level of ['READ-COMMITTED', 'READ-UNCOMMITTED', 'SERIALIZABLE', null]) {
        const t = build({ answers: { isolation: [{ level }] } });
        const r = await t.call('/api/v1/files');
        assert.deepEqual([r.status, r.body.code, t.names()], [500, 'NO_SNAPSHOT', ['start', 'isolation', 'rollback']], String(level));
        assert.ok(r.body.error);
    }
});

test('index: a portal that is not set up costs the portal alone, and says so', async () => {
    const answers = { pi: [PI], 'customs-file': [CUSTOMS] };
    for (const s of [...PORTAL, 'photo-forwarders']) answers[s] = sqlError(s === 'transfer' ? 1146 : 1049);
    const t = build({ answers });
    const r = await t.call('/api/v1/files');
    assert.equal(r.status, 200);
    assert.deepEqual(r.body.unavailable.map(u => `${u.source} ${u.reason}`).sort(), [...PORTAL, 'photo-forwarders'].map(s => `${s} NOT_SET_UP`).sort());
    assert.deepEqual(r.body.files.map(f => f.source), ['pi', 'customs-file']);
    assert.equal(t.log.filter(l => l.level === 'error').length, 0);
});

test('index: a refused or failing source is named and logged, without what the error says', async () => {
    const t = build({ answers: { pi: sqlError(1142), telex: sqlError(1267), 'customs-checks': sqlError(1054), 'customs-file': [CUSTOMS] } });
    const r = await t.call('/api/v1/files');
    assert.equal(r.status, 200);
    assert.deepEqual(r.body.unavailable, [{ source: 'customs-checks', reason: 'FAILED' }, { source: 'pi', reason: 'NO_ACCESS' }, { source: 'telex', reason: 'FAILED' }]);
    // The staff customs file is still there: only what was read off it is missing.
    assert.deepEqual(r.body.files.map(f => [f.source, f.refs]), [['customs-file', []]]);
    const errors = t.log.filter(l => l.level === 'error').map(l => l.text);
    assert.equal(errors.length, 3);
    assert.ok(errors.some(l => l.includes('"pi"') && l.includes('1142')));
    assert.equal(errors.some(l => l.includes('SECRET')), false);
});

test('index: a source whose second query fails is left out whole, never half linked', async () => {
    const report = { id: 12, filename: 'qc.pdf', content_type: 'application/pdf', file_size: 1, supplier: 'A', at_iso: AT };
    const r = await build({ answers: { 'qc-report': [report], 'also:qc-report': sqlError(1146) } }).call('/api/v1/files');
    assert.deepEqual([r.status, r.body.files, r.body.unavailable], [200, [], [{ source: 'qc-report', reason: 'NOT_SET_UP' }]]);
});

test('index: without the records, or the snapshot, there is no list', async () => {
    for (const name of [...Object.keys(F.RECORD_SQL).map(k => `records.${k}`), ...Object.keys(F.PAYMENT_SQL).map(k => `payments.${k}`)]) {
        for (const errno of [1146, 1142, 1054]) {
            const t = build({ answers: { [name]: sqlError(errno) } });
            const r = await t.call('/api/v1/files');
            assert.deepEqual([r.status, r.body.code, t.names().at(-1)], [500, 'INTERNAL', 'rollback'], `${name} ${errno}`);
        }
    }
    const lost = [sqlError(1213), sqlError(1205), sqlError(1412), sqlError(1146, { fatal: true }), Object.assign(new Error('gone'), { code: 'PROTOCOL_CONNECTION_LOST', fatal: true }), new TypeError('a bug')];
    for (const e of lost) {
        for (const name of ['pi', 'customs-checks', 'photo-forwarders', 'also:qc-report', 'ci-sub']) {
            const t = build({ answers: { [name]: e } });
            const r = await t.call('/api/v1/files');
            assert.deepEqual([r.status, r.body.code, t.names().at(-1)], [500, 'INTERNAL', 'rollback'], `${name} ${e.message}`);
        }
    }
    const t = build({ answers: { start: sqlError(1064) } });
    assert.equal((await t.call('/api/v1/files')).status, 500);
    assert.deepEqual(t.names(), ['start', 'rollback']);
});

test('index: a connection that cannot be rolled back is never given back for reuse', async () => {
    const ok = build({ answers: { rollback: sqlError(2013) } });
    assert.equal((await ok.call('/api/v1/files')).status, 200);
    assert.equal(ok.state.destroyed, 1);
    const failed = build({ answers: { pi: sqlError(2013, { fatal: true }), rollback: sqlError(2013, { fatal: true }) } });
    assert.equal((await failed.call('/api/v1/files')).status, 500);
    assert.equal(failed.state.destroyed, 1);
});

test('index: the size and time are logged first, with counts and nothing from a document', async () => {
    const t = build({ answers: { pi: [PI], 'customs-file': [CUSTOMS] } });
    const r = await t.raw('/api/v1/files');
    const bytes = Buffer.from(r.body, 'base64').length;
    const [line, ...more] = t.log;
    assert.equal(more.length, 0);
    assert.equal(line.level, 'info');
    const said = JSON.parse(line.text.slice(line.text.indexOf('{')));
    assert.deepEqual(said, { bytes, ms: 0, files: 2, sources: { pi: 1, 'customs-file': 1 }, unavailable: [] });
    assert.equal(line.text.includes('PRIVATE'), false);
});

test('index: at the limit it is sent, one byte over it is refused in a few words, still logged', async () => {
    const answers = { pi: [{ ...PI, filename: 'PI-é.pdf' }] };
    const bytes = Buffer.from((await build({ answers }).raw('/api/v1/files')).body, 'base64').length;
    assert.equal((await build({ answers, deps: { maxBytes: bytes } }).call('/api/v1/files')).status, 200);
    const t = build({ answers, deps: { maxBytes: bytes - 1 } });
    const r = await t.call('/api/v1/files');
    assert.deepEqual([r.status, r.body.code, Object.keys(r.body)], [503, 'INDEX_TOO_LARGE', ['error', 'code']]);
    assert.ok(t.log.some(l => l.text.includes(`"bytes":${bytes}`)));
});

test('index: the largest list allowed fits Lambda, gzipped or not, and arrives intact', async () => {
    // The worst text for JSON: quotes and backslashes, each escaped once.
    const nasty = '"\\'.repeat(100);
    const row = i => ({ ...PI, id: i + 1, filename: `${nasty}${i}.pdf` });
    const bytesOf = async n => Buffer.from((await build({ answers: { pi: Array.from({ length: n }, (_, i) => row(i)) } }).raw('/api/v1/files')).body, 'base64').length;
    const each = (await bytesOf(1200) - await bytesOf(1000)) / 200;
    const n = Math.floor((F.MAX_INDEX_BYTES - 5000) / (each + 2));
    const rows = Array.from({ length: n }, (_, i) => row(i));
    for (const headers of [{}, { 'accept-encoding': 'gzip' }]) {
        const r = await build({ answers: { pi: rows } }).raw('/api/v1/files', headers);
        assert.deepEqual([r.statusCode, r.isBase64Encoded, r.headers['content-type']], [200, true, 'application/json; charset=utf-8']);
        assert.ok(JSON.stringify(r).length < LAMBDA_LIMIT, `${JSON.stringify(r).length}`);
        let body = Buffer.from(r.body, 'base64');
        assert.equal(r.headers['content-encoding'], headers['accept-encoding']);
        if (headers['accept-encoding']) body = zlib.gunzipSync(body);
        assert.ok(body.length > F.MAX_INDEX_BYTES * 0.95 && body.length <= F.MAX_INDEX_BYTES, String(body.length));
        assert.deepEqual(JSON.parse(body).files.map(f => f.name), rows.map(x => x.filename));
    }
});

test('the app sends answers the way these tests do', () => {
    assert.ok(ORDERS_JS.replace(/\s+/g, ' ').includes(`serverless(app, { binary: [${ADAPTER.binary.map(b => `'${b}'`).join(', ')}],`));
    assert.ok(ORDERS_JS.includes('app.use(compression());'));
    assert.equal((ORDERS_JS.match(/registerFileRoutes\(app, \{/g) || []).length, 1);
    assert.match(ORDERS_JS.replace(/\s+/g, ' '), /registerFileRoutes\(app, \{[^}]*\}, s3, poBucket: PO_BUCKET, loadSupplierPaymentTargets, log, \}\);/);
});

test('the checking tool loads nothing that opens a connection of the app: orders.js writes as it loads', () => {
    // In a process of its own, so what the other tests load does not count. The
    // tool runs when it is loaded, so its own requires are loaded instead.
    const tool = fs.readFileSync(path.join(__dirname, 'check-files.js'), 'utf8');
    const wanted = [...tool.matchAll(/require\('(\.\.\/[^']+)'\)/g)].map(m => m[1]);
    assert.ok(wanted.includes('../src/services/file-routes') && wanted.includes('../src/services/supplier-payment-targets'));
    const script = `${wanted.map(w => `require(${JSON.stringify(path.join(__dirname, w))});`).join('')}
        process.stdout.write(JSON.stringify(Object.keys(require.cache)));`;
    const loaded = JSON.parse(execFileSync(process.execPath, ['-e', script], { encoding: 'utf8' })).map(f => f.replace(/\\/g, '/'));
    assert.ok(loaded.some(f => f.endsWith('src/services/supplier-payment-targets.js')));
    for (const never of ['src/handlers/orders.js', 'src/db/index.js', 'src/lib/portal-code.js']) {
        assert.equal(loaded.some(f => f.endsWith(never)), false, never);
    }
});

// ── Opening a file ──────────────────────────────────────────────────────

const KEYED = (folder, ext = 'pdf') => `${folder}/${UUID}.${ext}`;
const plain = (id, over = {}) => ({ id, filename: 'a.pdf', s3_key: `k/${id}/a.pdf`, content_type: 'application/pdf', ...over });
const portalRow = (id, folder, status) => ({ ...plain(id, { s3_key: KEYED(folder), s3_etag: '"e1"' }), status });
const OPENABLE = {
    'po-pdf': [{ id: 1, s3_key: 'po/PO_1-v1.pdf' }], pi: [plain(1)], 'signed-pi': [plain(1)], 'po-payment': [plain(1)],
    'draft-doc': [{ id: 1, s3_key: 'd/a.pdf', csv_s3_key: 'd/a.csv' }], 'qa-doc': [{ id: 1, s3_key: 'q/a.pdf', csv_s3_key: null }],
    photo: [plain(1, { content_type: 'image/jpeg' })], 'payment-doc': [plain(1)], telex: [plain(1)], 'forwarder-doc': [plain(1)],
    clearance: [{ id: 1, filename: 'c.csv', status: 'sent', csv: 'a,b\r\n1,2' }, { id: 1, filename: 'c.csv', status: 'sending', csv: 'x' }],
    'customs-file': [plain(1)], 'visit-file': [plain(1)],
    'pi-sub': ['submitted', 'rejected', 'withdrawn'].map(s => portalRow(1, 'pi', s)),
    'pl-sub': ['submitted', 'rejected', 'withdrawn'].map(s => portalRow(1, 'pl', s)),
    'ci-sub': ['submitted', 'rejected', 'withdrawn'].map(s => portalRow(1, 'ci', s)),
    'fwd-upload': [['sent', 'open'], ['sent', 'rejected'], ['withdrawn', 'open']].map(([upload_status, review_status]) => ({
        id: 1, kind: 'invoice', filename: 'f.pdf', content_type: 'application/pdf', final_key: 'files/fwd/1/t.pdf', s3_etag: '"staging"', upload_status, review_status,
    })),
    'telex-sub': ['open', 'rejected'].map(status => ({ id: 1, status, filename: 't.pdf', content_type: 'application/pdf', final_s3_key: `files/sup/9/${UUID}.pdf`, final_etag: '"e1"' })),
};
const IN_PORTAL = ['pi-sub', 'pl-sub', 'ci-sub', 'fwd-upload', 'telex-sub'];
const open = (source, row, { query = '', head, env, user, deps } = {}) => {
    const t = build({ answers: { [`one:${source}`]: row ? [row] : [] }, head: head || { HeadObjectCommand: { ETag: '"e1"' } }, ...(env ? { env } : {}), deps });
    return t.call(`/api/v1/files/${source}/1/link${query}`, user ? { 'x-test-user': user } : {}).then(r => ({ ...r, t }));
};
const signed = url => { const u = new URL(url); return { bucket: u.hostname.split('.')[0], key: decodeURIComponent(u.pathname.slice(1)), q: u.searchParams }; };

test('link: every source and status opens, for every role, with the connection given back first', async () => {
    assert.deepEqual(Object.keys(OPENABLE).sort(), Object.keys(F.SOURCES).filter(F.isLinkSource).sort());
    for (const [source, rows] of Object.entries(OPENABLE)) for (const row of rows) for (const user of ['admin', 'standard', 'accountant']) {
        const r = await open(source, row, { user });
        const label = `${source} ${row.status || row.upload_status || ''} ${row.review_status || ''} ${user}`;
        assert.equal(r.status, 200, label);
        assert.deepEqual(r.t.asked, [{ name: `one:${source}`, params: [1] }], label);
        assert.equal(r.headers['cache-control'], 'no-store');
        if (source === 'clearance') {
            assert.deepEqual([r.body, r.t.s3Calls], [{ text: row.csv, filename: 'c.csv', contentType: 'text/csv' }, []], label);
            continue;
        }
        assert.deepEqual(Object.keys(r.body), ['url', 'filename', 'contentType', 'expiresAt', 'changed'], label);
        const at = signed(r.body.url);
        assert.equal(at.bucket, IN_PORTAL.includes(source) ? 'portal-bucket' : 'po-bucket', label);
        assert.equal(at.key, row.final_key || row.final_s3_key || row.s3_key, label);
        assert.equal(at.q.get('X-Amz-Expires'), '300');
        assert.equal(at.q.get('response-cache-control'), 'private, no-store');
        assert.equal(r.body.changed, false, label);
        assert.equal(r.body.expiresAt, '2026-11-30T12:05:00.000Z');
        assert.deepEqual(r.t.s3Calls.map(c => [c.name, c.Bucket, c.Key, c.held]), [['HeadObjectCommand', at.bucket, at.key, 0]], label);
    }
});

test('link: a recorded or unknown source, and anything malformed, is refused before the database', async () => {
    for (const source of [...F.OWN_ROUTE, 'nope', '__proto__', 'constructor', 'toString']) {
        const t = build();
        const r = await t.call(`/api/v1/files/${source}/1/link`);
        assert.deepEqual([r.status, r.body.code, Boolean(r.body.error), t.asked], [400, 'BAD_SOURCE', true, []], source);
    }
    const bad = async (url, code) => {
        const t = build();
        const r = await t.call(url);
        assert.deepEqual([r.status, r.body.code, Boolean(r.body.error), t.asked], [400, code, true, []], url);
    };
    for (const id of ['0', '-1', '1.5', 'abc', '1e3', '99999999999999999999', '%201']) await bad(`/api/v1/files/pi/${id}/link`, 'BAD_ID');
    for (const q of ['part=pdf', 'part=', 'part=csv&part=csv', 'part=CSV']) await bad(`/api/v1/files/draft-doc/1/link?${q}`, 'BAD_PART');
    for (const q of ['disposition=', 'disposition=INLINE', 'disposition=inline&disposition=inline']) await bad(`/api/v1/files/pi/1/link?${q}`, 'BAD_DISPOSITION');
});

test('link: what the list hides is not found, and the refusal says so in JSON', async () => {
    const hidden = [
        ['pi', null], ['fwd-upload', { ...OPENABLE['fwd-upload'][0], review_status: 'received' }], ['pi-sub', portalRow(1, 'pi', 'imported')],
        ['pi-sub', { ...portalRow(1, 'pi', 'submitted'), s3_key: 'files/help/x.pdf' }], ['pi', plain(1, { s3_key: null })],
        ['clearance', { id: 1, status: 'failed', csv: 'x' }], ['telex-sub', { ...OPENABLE['telex-sub'][0], final_s3_key: 'files/staff/x.pdf' }],
    ];
    for (const [source, row] of hidden) {
        const r = await open(source, row);
        assert.deepEqual([r.status, r.body.code, Boolean(r.body.error), r.t.s3Calls], [404, 'NOT_FOUND', true, []], source);
    }
});

test('link: the CSV of a file that has one, and no other', async () => {
    const r = await open('draft-doc', OPENABLE['draft-doc'][0], { query: '?part=csv' });
    assert.deepEqual([r.status, signed(r.body.url).key, r.body.filename, r.body.contentType], [200, 'd/a.csv', 'a.csv', 'text/csv']);
    assert.match(signed(r.body.url).q.get('response-content-disposition'), /^attachment; filename="a\.csv"/);
    for (const [source, row] of [['qa-doc', OPENABLE['qa-doc'][0]], ['pi', plain(1)], ['clearance', OPENABLE.clearance[0]]]) {
        const no = await open(source, row, { query: '?part=csv' });
        assert.deepEqual([no.status, no.body.code], [400, 'BAD_PART'], source);
    }
});

test('link: only safe types open in the browser, as that type whatever S3 holds; the rest download', async () => {
    const how = async (over, query = '') => {
        // What S3 holds as its type is never asked: HEAD's answer does not count.
        const r = await open('pi', plain(1, over), { query, head: { HeadObjectCommand: { ContentType: 'text/html', ETag: '"x"' } } });
        const { q } = signed(r.body.url);
        return [q.get('response-content-type'), q.get('response-content-disposition').split(';')[0]];
    };
    for (const type of ['application/pdf', 'image/jpeg', 'image/png', 'image/gif', 'image/webp', 'video/mp4']) {
        assert.deepEqual(await how({ content_type: type }), [type, 'inline'], type);
        assert.deepEqual(await how({ content_type: type }, '?disposition=attachment'), [type, 'attachment'], type);
    }
    // A page named like a picture and said to be one is served as a picture.
    assert.deepEqual(await how({ filename: 'page.html', content_type: 'image/png' }), ['image/png', 'inline']);
    for (const over of [
        { filename: 'invoice.pdf', content_type: 'text/html' }, { filename: 'invoice.png', content_type: 'image/svg+xml' },
        { filename: 'x.pdf', content_type: null }, { filename: 'x.pdf', content_type: 'text/html; charset=utf-8' }, { filename: 'x.xls', content_type: 'application/vnd.ms-excel' },
    ]) {
        for (const query of ['', '?disposition=inline', '?disposition=attachment']) {
            assert.deepEqual(await how(over, query), ['application/octet-stream', 'attachment'], `${over.content_type} ${query}`);
        }
    }
    const odd = await open('pi', plain(1, { filename: 'a"\r\nSet-Cookie: x.pdf' }));
    assert.equal(/[\r\n]/.test(signed(odd.body.url).q.get('response-content-disposition')), false);
});

// ── In a ZIP of a record's files ────────────────────────────────────────

const REPORT = plain(1, { filename: 'QC report.pdf', s3_key: 'qc-reports/u/r.pdf' });

test('bundle: a QC report is recorded as a bulk download, and never as the view that opens the QC sign-off', async () => {
    for (const user of ['admin', 'standard', 'accountant']) for (const query of ['?purpose=bundle', '?purpose=bundle&disposition=inline', '?disposition=attachment&purpose=bundle']) {
        const r = await open('qc-report', REPORT, { query, user });
        assert.equal(r.status, 200, `${user} ${query}`);
        // Always a download: shown in the browser it would be a view.
        assert.match(signed(r.body.url).q.get('response-content-disposition'), /^attachment;/);
        assert.deepEqual(signed(r.body.url).key, 'qc-reports/u/r.pdf');
        // One row, written once the file was found and before the link was made.
        assert.deepEqual(r.t.audits, [{
            entityType: 'qc_report', entityId: 1, action: 'qc_report_bulk_downloaded', before: null,
            after: { filename: 'QC report.pdf' }, userEmail: `${user}@us.example`, s3Before: ['HeadObjectCommand'],
        }]);
        assert.equal(r.t.state.most, 1);
        assert.equal(r.t.s3Calls[0].held, 0);
    }
});

test('bundle: with no record of it there is no link, and nothing is recorded for a file that is not given', async () => {
    const unaudited = build({ answers: { 'one:qc-report': [REPORT], audit: sqlError(1146) }, head: { HeadObjectCommand: {} } });
    const r = await unaudited.call('/api/v1/files/qc-report/1/link?purpose=bundle');
    assert.deepEqual([r.status, r.body.code, 'url' in r.body], [500, 'INTERNAL', false]);
    const gone = await open('qc-report', REPORT, { query: '?purpose=bundle', head: { HeadObjectCommand: Object.assign(new Error('x'), { name: 'NotFound' }) } });
    assert.deepEqual([gone.status, gone.body.code, gone.t.audits], [410, 'GONE', []]);
    const hidden = await open('qc-report', null, { query: '?purpose=bundle' });
    assert.deepEqual([hidden.status, hidden.body.code, hidden.t.audits], [404, 'NOT_FOUND', []]);
    const down = await open('qc-report', REPORT, { query: '?purpose=bundle', head: { HeadObjectCommand: Object.assign(new Error('x'), { name: 'SlowDown', $metadata: { httpStatusCode: 503 } }) } });
    assert.deepEqual([down.status, down.t.audits], [502, []]);
});

test('bundle: packing lists and suppliers\' files keep their own routes; a QC report asked for on its own does too', async () => {
    for (const url of ['packing-list/1/link?purpose=bundle', 'transfer/1/link?purpose=bundle', 'nope/1/link?purpose=bundle', 'qc-report/1/link', 'qc-report/1/link?disposition=attachment']) {
        const t = build();
        const r = await t.call(`/api/v1/files/${url}`);
        assert.deepEqual([r.status, r.body.code, t.asked, t.audits], [400, 'BAD_SOURCE', [], []], url);
    }
    for (const q of ['purpose=', 'purpose=BUNDLE', 'purpose=view', 'purpose=bundle&purpose=bundle']) {
        for (const source of ['pi', 'qc-report']) {
            const t = build();
            const r = await t.call(`/api/v1/files/${source}/1/link?${q}`);
            assert.deepEqual([r.status, r.body.code, t.asked], [400, 'BAD_PURPOSE', []], `${source} ${q}`);
        }
    }
});

test('bundle: any other file is a plain download, and is recorded no more than it is today', async () => {
    const r = await open('pi', plain(1), { query: '?purpose=bundle' });
    assert.deepEqual([r.status, r.t.audits], [200, []]);
    assert.match(signed(r.body.url).q.get('response-content-disposition'), /^attachment;/);
    const csv = await open('draft-doc', OPENABLE['draft-doc'][0], { query: '?part=csv&purpose=bundle' });
    assert.deepEqual([csv.status, signed(csv.body.url).key], [200, 'd/a.csv']);
    const sheet = await open('clearance', OPENABLE.clearance[0], { query: '?purpose=bundle' });
    assert.deepEqual([sheet.body.text, sheet.t.audits], [OPENABLE.clearance[0].csv, []]);
});

test('link: a portal file that changed says so; a forwarder file is not compared with its staging copy', async () => {
    const other = { head: { HeadObjectCommand: { ETag: '"e2"' } } };
    assert.deepEqual([(await open('ci-sub', portalRow(1, 'ci', 'submitted'), other)).body.changed, (await open('telex-sub', OPENABLE['telex-sub'][0], other)).body.changed], [true, true]);
    assert.equal((await open('fwd-upload', OPENABLE['fwd-upload'][0], other)).body.changed, false);
    assert.equal((await open('pi', plain(1), other)).body.changed, false);
});

test('link: a file that is gone, still being scanned, or cannot be checked is never given a link', async () => {
    const s3Error = (name, status) => Object.assign(new Error(`SECRET ${name}`), { name, $metadata: { httpStatusCode: status } });
    for (const e of [s3Error('NotFound', 404), s3Error('NoSuchKey', 404)]) {
        for (const [source, row] of [['pi', plain(1)], ['ci-sub', portalRow(1, 'ci', 'withdrawn')]]) {
            const r = await open(source, row, { head: { HeadObjectCommand: e } });
            assert.deepEqual([r.status, r.body.code, 'url' in r.body], [410, 'GONE', false], source);
        }
    }
    const denied = s3Error('Forbidden', 403);
    const scan = tag => ({ HeadObjectCommand: denied, GetObjectTaggingCommand: { TagSet: tag ? [{ Key: 'GuardDutyMalwareScanStatus', Value: tag }] : [] } });
    const pending = await open('pi-sub', portalRow(1, 'pi', 'submitted'), { head: scan(null) });
    assert.deepEqual([pending.status, pending.body.code, 'url' in pending.body], [409, 'SCAN_PENDING', false]);
    const blocked = await open('fwd-upload', OPENABLE['fwd-upload'][0], { head: scan('THREATS_FOUND') });
    assert.deepEqual([blocked.status, blocked.body.code], [409, 'SCAN_BLOCKED']);
    // Our own bucket has no scan: the same refusal there is a fault, not a scan.
    for (const [source, row, e] of [['pi', plain(1), denied], ['pi', plain(1), s3Error('InternalError', 500)], ['ci-sub', portalRow(1, 'ci', 'submitted'), s3Error('SlowDown', 503)]]) {
        const r = await open(source, row, { head: { HeadObjectCommand: e } });
        assert.deepEqual([r.status, r.body.code, 'url' in r.body], [502, 'STORAGE_ERROR', false], `${source} ${e.name}`);
        assert.equal(r.t.log.filter(l => l.level === 'error').length, 1);
        assert.equal(r.t.log.some(l => l.text.includes('a.pdf') || l.text.includes('SECRET')), false);
    }
});

test('link: a bucket or a table this server does not have is said, not guessed at', async () => {
    const noPortal = await open('ci-sub', portalRow(1, 'ci', 'submitted'), { env: {} });
    assert.deepEqual([noPortal.status, noPortal.body.code], [500, 'NOT_CONFIGURED']);
    const noOurs = await open('pi', plain(1), { deps: { poBucket: undefined } });
    assert.deepEqual([noOurs.status, noOurs.body.code], [500, 'NOT_CONFIGURED']);
    for (const errno of [1049, 1146, 1142]) {
        const r = await build({ answers: { 'one:ci-sub': sqlError(errno) } }).call('/api/v1/files/ci-sub/1/link');
        assert.deepEqual([r.status, r.body.code, Boolean(r.body.error)], [503, 'SOURCE_UNAVAILABLE', true], String(errno));
    }
    const broken = build({ answers: { 'one:pi': sqlError(1054) } });
    const r = await broken.call('/api/v1/files/pi/1/link');
    assert.deepEqual([r.status, r.body.code], [500, 'INTERNAL']);
});
