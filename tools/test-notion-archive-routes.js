'use strict';

// The Notion archive routes (src/services/notion-archive-routes.js;
// docs/notion-archive.md) through the real Express, compression and Lambda
// adapter, beside the Files routes as orders.js registers them, against a
// scripted connection and S3. No database, no network.
//
//   npm run test:unit

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const path = require('path');
const express = require('express');
const compression = require('compression');
const serverless = require('serverless-http');
const { S3Client } = require('@aws-sdk/client-s3');
const A = require('../src/lib/notion-archive');
const F = require('../src/lib/files');
const { registerNotionArchiveRoutes } = require('../src/services/notion-archive-routes');
const { registerFileRoutes } = require('../src/services/file-routes');

const ORDERS_JS = fs.readFileSync(path.join(__dirname, '..', 'src', 'handlers', 'orders.js'), 'utf8');
const ADAPTER = { binary: ['application/json', 'image/*', 'application/javascript'] };
const NOW = Date.parse('2026-12-02T12:00:00Z');
const KEY = 'notion-archive/312/abcdef12/BL.pdf';

const sqlError = (errno, over = {}) => Object.assign(new Error(`SECRET-IN-MESSAGE ${errno}`), { errno, code: `ER_${errno}`, sqlState: '42000', ...over });
const flat = sql => String(sql).replace(/\s+/g, ' ').trim();
const NAMES = new Map([
    [flat(A.CONTAINERS_SQL), 'containers'],
    [flat(A.FILES_SQL), 'files'],
    [flat(A.ONE_SQL), 'one'],
    [flat(F.oneSql('pi', '`jportal`')), 'files-route:pi'],
]);

const CONTAINER = { id: 1, internal_number: 312, container_number: 'CSGU2205870', entity: 'JFA', port_date: '2026-11-01', notes: null };
const FILE = { id: 5, container_id: 1, type: 'bill_of_lading', section_label: 'BOLs', filename: 'BL.pdf', content_type: 'application/pdf', file_size: 1000, mrn: null, at_iso: '2026-11-01T09:00:00Z' };
const ONE = { id: 5, filename: 'BL.pdf', content_type: 'application/pdf', s3_key: KEY };

function build({ answers = {}, head = {}, deps = {}, withFiles = true } = {}) {
    const asked = [];
    const log = [];
    const s3Calls = [];
    const state = { held: 0 };
    const conn = {
        query: async (sql, params) => {
            const name = NAMES.get(flat(sql));
            if (!name) throw new Error(`unknown statement: ${flat(sql).slice(0, 160)}`);
            asked.push({ name, params });
            const a = Object.hasOwn(answers, name) ? answers[name] : [];
            if (a instanceof Error) throw a;
            return [a];
        },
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
    app.use((req, res, next) => { req.userEmail = 'standard@us.example'; next(); });
    const shared = {
        withConnection: async (fn) => { state.held++; try { return await fn(conn); } finally { state.held--; } },
        ready: async () => {},
        s3, poBucket: 'po-bucket',
        log: Object.fromEntries(['info', 'warn', 'error'].map(level => [level, (...args) => log.push({ level, text: args.map(a => (a instanceof Error ? a.stack : typeof a === 'string' ? a : JSON.stringify(a))).join(' ') })])),
        now: () => NOW,
    };
    // In the order orders.js registers them.
    registerNotionArchiveRoutes(app, { ...shared, ...deps });
    if (withFiles) registerFileRoutes(app, { ...shared, env: { PI_UPLOADS_BUCKET: 'portal-bucket' }, loadSupplierPaymentTargets: async () => new Map() });
    const handler = serverless(app, ADAPTER);
    const call = async (url) => {
        const [rawPath, rawQueryString = ''] = url.split('?');
        const r = await handler({
            version: '2.0', rawPath, rawQueryString, headers: { host: 'x' }, isBase64Encoded: false,
            requestContext: { http: { method: 'GET', path: rawPath, sourceIp: '127.0.0.1' } },
        }, {});
        const text = Buffer.from(r.body, r.isBase64Encoded ? 'base64' : 'utf8').toString();
        return { status: r.statusCode, headers: r.headers, text, body: /json/.test(r.headers['content-type'] || '') ? JSON.parse(text) : text };
    };
    return { call, asked, names: () => asked.map(a => a.name), log, s3Calls };
}
const signed = url => Object.fromEntries(new URL(url).searchParams);

// ── The list ────────────────────────────────────────────────────────────

test('list: the containers and the files, as JSON that is never stored', async () => {
    const t = build({ answers: { containers: [CONTAINER], files: [FILE] } });
    const r = await t.call('/api/v1/files/archive');
    assert.equal(r.status, 200);
    assert.equal(r.headers['content-type'], 'application/json; charset=utf-8');
    assert.equal(r.headers['cache-control'], 'no-store');
    assert.deepEqual(t.names(), ['containers', 'files']);
    assert.deepEqual(r.body, A.buildArchive({ containers: [CONTAINER], files: [FILE], now: NOW }));
    assert.deepEqual([r.body.archive.length, r.body.files.length, r.body.files[0].links.archive], [1, 1, [[1, null]]]);
    assert.equal(t.s3Calls.length, 0);
});

test('list: before the migration has run it is empty and says so, with nothing logged as wrong', async () => {
    for (const errno of [1146, 1049]) {
        const t = build({ answers: { containers: sqlError(errno) } });
        const r = await t.call('/api/v1/files/archive');
        assert.equal(r.status, 200);
        assert.deepEqual([r.body.archive, r.body.files, r.body.unavailable], [[], [], [{ source: 'notion', reason: 'NOT_SET_UP' }]]);
        assert.deepEqual(t.log.filter(l => l.level === 'error'), []);
    }
});

test('list: a table the server may not read is said, and logged without the message', async () => {
    const t = build({ answers: { files: sqlError(1142) } });
    const r = await t.call('/api/v1/files/archive');
    assert.equal(r.status, 200);
    assert.deepEqual([r.body.archive, r.body.files, r.body.unavailable], [[], [], [{ source: 'notion', reason: 'NO_ACCESS' }]]);
    assert.equal(t.log.filter(l => l.level === 'error').length, 1);
    assert.ok(!JSON.stringify(t.log).includes('SECRET-IN-MESSAGE'));
});

test('list: a lost connection fails the request, and the answer quotes nothing', async () => {
    const t = build({ answers: { containers: sqlError(2013, { fatal: true }) } });
    const r = await t.call('/api/v1/files/archive');
    assert.deepEqual([r.status, r.body], [500, { error: 'An internal error occurred.', code: 'INTERNAL' }]);
    assert.ok(!r.text.includes('SECRET-IN-MESSAGE'));
});

test('list: an answer too large for Lambda is refused in words, not lost', async () => {
    const t = build({ answers: { containers: [CONTAINER], files: [FILE] }, deps: { maxBytes: 100 } });
    const r = await t.call('/api/v1/files/archive');
    assert.deepEqual([r.status, r.body.code], [503, 'INDEX_TOO_LARGE']);
    assert.ok(r.body.error);
});

test('list: where a file is kept is not in the answer', async () => {
    const t = build({ answers: { containers: [CONTAINER], files: [{ ...FILE, s3_key: KEY }] } });
    const r = await t.call('/api/v1/files/archive');
    assert.ok(!r.text.includes('notion-archive/'));
    assert.ok(!flat(A.FILES_SQL).includes('s3_key'));
});

// ── A link ──────────────────────────────────────────────────────────────

test('link: a five-minute link to the file in our bucket, shown in the page', async () => {
    const t = build({ answers: { one: [ONE] } });
    const r = await t.call('/api/v1/files/notion/5/link');
    assert.equal(r.status, 200);
    assert.deepEqual(t.asked, [{ name: 'one', params: [5] }]);
    assert.deepEqual(t.s3Calls.map(c => [c.name, c.Bucket, c.Key, c.held]), [['HeadObjectCommand', 'po-bucket', KEY, 0]]);
    assert.deepEqual([r.body.filename, r.body.contentType, r.body.changed, r.body.expiresAt], ['BL.pdf', 'application/pdf', false, '2026-12-02T12:05:00.000Z']);
    const url = new URL(r.body.url);
    assert.ok(url.hostname.startsWith('po-bucket.'));
    assert.equal(decodeURIComponent(url.pathname), `/${KEY}`);
    const q = signed(r.body.url);
    assert.deepEqual([q['X-Amz-Expires'], q['response-content-type'], q['response-cache-control']], ['300', 'application/pdf', 'private, no-store']);
    assert.match(q['response-content-disposition'], /^inline; filename="BL\.pdf"/);
});

test('link: a download when asked for one, and always for a ZIP', async () => {
    for (const qs of ['disposition=attachment', 'purpose=bundle', 'purpose=bundle&disposition=inline']) {
        const r = await build({ answers: { one: [ONE] } }).call(`/api/v1/files/notion/5/link?${qs}`);
        assert.equal(r.status, 200, qs);
        assert.match(signed(r.body.url)['response-content-disposition'], /^attachment; filename="BL\.pdf"/, qs);
    }
});

test('link: a spreadsheet is never shown in the page, whatever is asked', async () => {
    const xlsx = { ...ONE, filename: 'CI.xlsx', content_type: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet', s3_key: 'notion-archive/312/b2/CI.xlsx' };
    const r = await build({ answers: { one: [xlsx] } }).call('/api/v1/files/notion/5/link?disposition=inline');
    const q = signed(r.body.url);
    assert.equal(q['response-content-type'], 'application/octet-stream');
    assert.match(q['response-content-disposition'], /^attachment; filename="CI\.xlsx"/);
});

test('link: what is asked wrongly is refused before anything is read', async () => {
    const cases = [
        ['/api/v1/files/notion/0/link', 'BAD_ID'], ['/api/v1/files/notion/abc/link', 'BAD_ID'], ['/api/v1/files/notion/1.5/link', 'BAD_ID'],
        ['/api/v1/files/notion/5/link?part=csv', 'BAD_PART'], ['/api/v1/files/notion/5/link?purpose=look', 'BAD_PURPOSE'],
        ['/api/v1/files/notion/5/link?disposition=show', 'BAD_DISPOSITION'],
    ];
    for (const [url, code] of cases) {
        const t = build({ answers: { one: [ONE] } });
        const r = await t.call(url);
        assert.deepEqual([r.status, r.body.code, t.asked.length, t.s3Calls.length], [400, code, 0, 0], url);
        assert.ok(r.body.error, url);
    }
});

test('link: no such file, or one kept outside the archive folder, is not found', async () => {
    for (const rows of [[], [{ ...ONE, s3_key: 'purchase-orders/1/PO_1.pdf' }], [{ ...ONE, s3_key: null }]]) {
        const t = build({ answers: { one: rows } });
        const r = await t.call('/api/v1/files/notion/5/link');
        assert.deepEqual([r.status, r.body.code, t.s3Calls.length], [404, 'NOT_FOUND', 0]);
        assert.ok(r.body.error);
    }
});

test('link: a file that is no longer stored is gone, and a store that cannot be reached says so', async () => {
    const missing = Object.assign(new Error('nope'), { name: 'NotFound', $metadata: { httpStatusCode: 404 } });
    const gone = await build({ answers: { one: [ONE] }, head: { HeadObjectCommand: missing } }).call('/api/v1/files/notion/5/link');
    assert.deepEqual([gone.status, gone.body.code], [410, 'GONE']);
    const down = await build({ answers: { one: [ONE] }, head: { HeadObjectCommand: Object.assign(new Error('boom'), { name: 'ServiceUnavailable' }) } }).call('/api/v1/files/notion/5/link');
    assert.deepEqual([down.status, down.body.code], [502, 'STORAGE_ERROR']);
    assert.ok(!down.text.includes('boom'));
});

test('link: before the migration has run there is nothing to open', async () => {
    const r = await build({ answers: { one: sqlError(1146) } }).call('/api/v1/files/notion/5/link');
    assert.deepEqual([r.status, r.body.code], [503, 'SOURCE_UNAVAILABLE']);
});

test('link: with no bucket configured it says which setting', async () => {
    const r = await build({ answers: { one: [ONE] }, deps: { poBucket: '' } }).call('/api/v1/files/notion/5/link');
    assert.deepEqual([r.status, r.body.code], [500, 'NOT_CONFIGURED']);
    assert.match(r.body.error, /PO_DOCS_BUCKET/);
});

// ── Beside the Files routes ─────────────────────────────────────────────

test('the archive answers its own addresses, and every other file still goes to the Files routes', async () => {
    const t = build({ answers: { one: [ONE], 'files-route:pi': [] } });
    assert.equal((await t.call('/api/v1/files/notion/5/link')).status, 200);
    assert.deepEqual(t.names(), ['one']);
    const other = await t.call('/api/v1/files/pi/2/link');
    assert.deepEqual([other.status, other.body.code], [404, 'NOT_FOUND']);
    assert.deepEqual(t.names(), ['one', 'files-route:pi']);
});

test('the Files routes alone do not know the archive, so orders.js registers the archive first', async () => {
    assert.ok(!F.isSource('notion'));
    assert.ok(!F.isSource('archive'));
    const at = name => ORDERS_JS.indexOf(`${name}(app, {`);
    assert.ok(at('registerNotionArchiveRoutes') > 0);
    assert.ok(at('registerNotionArchiveRoutes') < at('registerFileRoutes'));
    assert.equal((ORDERS_JS.match(/registerNotionArchiveRoutes\(app, \{/g) || []).length, 1);
    assert.match(ORDERS_JS.replace(/\s+/g, ' '), /registerNotionArchiveRoutes\(app, \{ withConnection, s3, poBucket: PO_BUCKET, log, \}\);/);
});
