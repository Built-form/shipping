'use strict';

// Customs-entry checks (docs/customs-entry-check.md): what starts one, and that
// nothing starts two. The routes, an accepted upload, and the portal's virus
// scan result (src/services/customs-entry-upload.js) against a small database
// in memory whose shipment row really locks, and a scripted bucket. The check
// itself (the AI) is a stand-in. No database, no network.
//
//   npm run test:unit

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { registerCustomsEntryRoutes } = require('../src/services/customs-entry-routes');
// Not here until the trigger is built: the tests of the routes above still run without it.
const upload = () => require('../src/services/customs-entry-upload');
const runs = () => require('../src/services/customs-entry-runs');

const BUCKET = 'jportal-pi-uploads-test';
const KEY = `files/fwd/70/${'a'.repeat(32)}.pdf`;
const NOW = Date.parse('2026-11-30T18:00:00Z');
const tick = () => new Promise(resolve => setImmediate(resolve));
const settle = async () => { for (let i = 0; i < 60; i++) await tick(); };

const UPLOAD = (over = {}) => ({
    id: 70, shipment_id: 1214, kind: 'customs_draft', filename: 'draft entry.pdf', content_type: 'application/pdf', file_size: 900,
    final_key: KEY, note: null, upload_status: 'sent', review_status: 'open', forwarder_name: 'DCG', at_iso: '2026-11-30T17:00:00Z', ...over,
});
const CHECK = (over = {}) => ({
    id: 1, shipment_id: 1214, source: 'upload', forwarder_upload_id: 70, forwarder_document_id: null, kind: 'customs_draft', filename: 'draft entry.pdf',
    bucket: 'portal', s3_key: KEY, content_type: 'application/pdf', file_size: 900, status: 'succeeded', verdict: 'match', stuck: 0,
    error_code: null, error_message: null, ...over,
});
const REFUSED = (over = {}) => CHECK({ status: 'failed', verdict: null, error_code: 'FILE_REFUSED', error_message: 'not cleared', ...over });
const DOCUMENT = (over = {}) => ({
    id: 902, kind: 'customs_draft', filename: 'draft entry.pdf', content_type: 'application/pdf', file_size: 900,
    s3_key: 'forwarder-documents/x/draft.pdf', reference: null, forwarder_upload_id: 70, forwarder_name: 'DCG', at_iso: '2026-11-30T17:30:00Z', ...over,
});

/** `tag`: the scan's tag on the portal's file (null: no result yet). `gate`: the bucket refuses a file that is not clean. */
function world({ uploads = [UPLOAD()], documents = [], checks = [], shipment = true, tag = 'NO_THREATS_FOUND', gate = true, onQuery = null } = {}) {
    const db = { uploads, documents, checks: [...checks], audits: [], asked: [], tag, gate };
    let lock = Promise.resolve();
    const connection = () => {
        let held = null;
        const end = async () => { if (held) { held(); held = null; } };
        return {
            beginTransaction: async () => {},
            commit: end,
            rollback: end,
            release() {},
            query: async (sql, params = []) => {
                const text = String(sql).replace(/\s+/g, ' ').trim();
                db.asked.push(text);
                // Every statement lets whoever runs beside it go first.
                await tick();
                if (onQuery) { const out = onQuery(text, db, params); if (out instanceof Error) throw out; }
                if (/FROM shipments WHERE id = \?/.test(text)) {
                    if (/FOR UPDATE/.test(text)) {
                        const before = lock;
                        lock = new Promise((resolve) => { held = resolve; });
                        await before;
                    }
                    return [shipment ? [{ id: params[0], reference: '339' }] : []];
                }
                if (/FROM `jportal`\.forwarder_uploads u .*WHERE u\.shipment_id = \?/.test(text)) return [db.uploads.map(u => ({ ...u }))];
                if (/FROM `jportal`\.forwarder_uploads u WHERE u\.id = \?/.test(text)) return [db.uploads.filter(u => u.id === params[0]).map(u => ({ ...u }))];
                if (/FROM shipment_forwarder_documents d WHERE/.test(text)) return [db.documents];
                if (/^INSERT INTO customs_entry_checks/.test(text)) {
                    const id = Math.max(0, ...db.checks.map(c => c.id)) + 1;
                    const [shipment_id, source, forwarder_upload_id, forwarder_document_id, kind, filename, bucket, s3_key, content_type, file_size, requested_by_email] = params;
                    db.checks.push(CHECK({ id, shipment_id, source, forwarder_upload_id, forwarder_document_id, kind, filename, bucket, s3_key, content_type, file_size, requested_by_email, status: 'processing', verdict: null }));
                    return [{ insertId: id }];
                }
                if (/^UPDATE customs_entry_checks SET status = 'failed'/.test(text)) {
                    const row = db.checks.find(c => c.id === params[2]);
                    Object.assign(row, { status: 'failed', error_code: params[0], error_message: params[1] });
                    return [{ affectedRows: 1 }];
                }
                if (/FROM customs_entry_checks c WHERE c\.id IN \(SELECT MAX\(/.test(text)) {
                    const newest = new Map();
                    for (const c of db.checks) if (params[0].includes(c.forwarder_upload_id)) newest.set(c.forwarder_upload_id, c);
                    return [[...newest.values()]];
                }
                if (/FROM customs_entry_checks c WHERE c\.shipment_id = \?/.test(text)) return [[...db.checks].sort((a, b) => b.id - a.id).map(c => ({ ...c }))];
                if (/FROM customs_entry_checks c WHERE c\.id = \?/.test(text)) return [db.checks.filter(c => c.id === params[0]).map(c => ({ ...c }))];
                if (/^INSERT INTO audit_log/.test(text)) { db.audits.push(params); return [{ insertId: 1 }]; }
                if (/FROM customs_entry_checks WHERE id = \? AND shipment_id = \?/.test(text)) return [db.checks.filter(c => c.id === params[0])];
                throw new Error(`unscripted statement: ${text.slice(0, 160)}`);
            },
        };
    };
    const denied = () => Object.assign(new Error('Access Denied'), { name: 'AccessDenied', $metadata: { httpStatusCode: 403 } });
    const reads = [];
    const s3 = {
        send: async (cmd) => {
            const kind = cmd.constructor.name;
            const { Bucket, Key } = cmd.input;
            await tick();
            if (kind === 'GetObjectTaggingCommand') return { TagSet: db.tag ? [{ Key: 'GuardDutyMalwareScanStatus', Value: db.tag }] : [] };
            if (Bucket === BUCKET && db.gate && db.tag !== 'NO_THREATS_FOUND') throw denied();
            if (kind === 'HeadObjectCommand') return {};
            if (kind === 'GetObjectCommand') { reads.push(`${Bucket}/${Key}`); return { Body: { transformToByteArray: async () => Buffer.from('%PDF-1.7') } }; }
            throw new Error(`unexpected ${kind}`);
        },
    };
    const ran = [];
    // The check: it reads its file as the real one does, and finishes.
    const runCheck = async (pool, { id, fetchFile, deadline }) => {
        const row = db.checks.find(c => c.id === id);
        ran.push({ id, deadline });
        try { await fetchFile(row); } catch (e) {
            Object.assign(row, { status: 'failed', error_code: e.code, error_message: e.message });
            return { failed: e.code };
        }
        await tick();
        Object.assign(row, { status: 'succeeded', verdict: 'match' });
        return { ok: true, verdict: 'match' };
    };
    const pool = { getConnection: async () => connection() };
    const withConnection = fn => fn(connection());
    const common = {
        pool, withConnection, s3, poBucket: 'po-bucket', runCheck, now: () => NOW, wait: tick,
        log: { info() {}, warn() {}, error() {} }, env: { PI_UPLOADS_BUCKET: BUCKET },
    };
    const routes = {};
    const app = Object.fromEntries(['get', 'post'].map(m => [m, (path, fn) => { routes[`${m.toUpperCase()} ${path}`] = fn; }]));
    const hooks = registerCustomsEntryRoutes(app, common);
    const call = async (method, body = {}) => {
        const out = { status: 200, body: null };
        const res = { headersSent: false, status(s) { out.status = s; return this; }, json(b) { out.body = b; this.headersSent = true; return this; } };
        await routes[`${method} /api/v1/shipments/:id(\\d+)/customs-checks`]({ params: { id: '1214' }, body, userEmail: 'ops@us.com' }, res);
        return out;
    };
    return { db, ran, reads, call, hooks, common };
}

const scan = (over = {}, result = 'NO_THREATS_FOUND') => ({
    source: 'aws.guardduty',
    'detail-type': 'GuardDuty Malware Protection Object Scan Result',
    detail: { s3ObjectDetails: { bucketName: BUCKET, objectKey: KEY, ...over }, scanResultDetails: { scanResultStatus: result } },
});
const scanned = (w, event = scan(), opts = { deadline: 123456 }) => upload().createCustomsUploadChecker(w.common).run(event, opts);

// ── the page's "every document never checked" ────────────────────────────

test('missing: a document with no report has one started, once; one that has a report is left alone', async () => {
    const w = world();
    assert.equal((await w.call('GET')).body.unchecked, 1);
    const r = await w.call('POST', { missing: true });
    assert.equal(r.status, 202);
    assert.equal(r.body.started.length, 1);
    await settle();
    assert.equal(w.ran.length, 1);
    assert.equal((await w.call('GET')).body.unchecked, 0);
    assert.equal((await w.call('POST', { missing: true })).body.started.length, 0);
    assert.equal(w.db.checks.length, 1);
});

test('missing: a check the virus scan held up (FILE_REFUSED) counts as never made, and is made again once the file is clean', async () => {
    const w = world({ checks: [REFUSED()] });
    assert.equal((await w.call('GET')).body.unchecked, 1);
    assert.equal((await w.call('POST', { missing: true })).body.started.length, 1);
    await settle();
    assert.deepEqual(w.db.checks.map(c => c.status), ['failed', 'succeeded']);
});

test('missing: any other failure is not tried again by itself', async () => {
    for (const code of ['MODEL_CALL_FAILED', 'FILE_SCAN_FAILED', 'FILE_UNAVAILABLE']) {
        const w = world({ checks: [REFUSED({ error_code: code })] });
        assert.equal((await w.call('GET')).body.unchecked, 0, code);
        assert.equal((await w.call('POST', { missing: true })).body.started.length, 0, code);
    }
});

test('missing: a file still being scanned is waited for: no report is made, however often it is asked', async () => {
    for (const checks of [[], [REFUSED()]]) {
        const w = world({ tag: null, checks });
        for (let i = 0; i < 3; i++) {
            const r = await w.call('POST', { missing: true });
            assert.deepEqual([r.body.started.length, r.body.waitingForScan], [0, 1]);
        }
        await settle();
        assert.equal(w.db.checks.length, checks.length);
        assert.deepEqual(w.ran, []);
    }
});

test('missing: with the portal\'s gate off, a file just sent still waits for its scan; an old one never scanned is read', async () => {
    const fresh = world({ tag: null, gate: false, uploads: [UPLOAD({ at_iso: '2026-11-30T17:55:00Z' })] });
    assert.deepEqual((await fresh.call('POST', { missing: true })).body.waitingForScan, 1);
    assert.equal(fresh.db.checks.length, 0);
    const old = world({ tag: null, gate: false, uploads: [UPLOAD({ at_iso: '2026-10-01T09:00:00Z' })] });
    assert.equal((await old.call('POST', { missing: true })).body.started.length, 1);
});

test('missing: a file tagged clean that the bucket still refuses is waited for, not failed again and again', async () => {
    const w = world({ checks: [REFUSED()] });
    const send = w.common.s3.send;
    w.common.s3.send = async (cmd) => {
        if (cmd.constructor.name === 'HeadObjectCommand') throw Object.assign(new Error('Forbidden'), { name: 'Forbidden' });
        return send(cmd);
    };
    assert.equal((await w.call('POST', { missing: true })).body.waitingForScan, 1);
    assert.equal(w.db.checks.length, 1);
});

test('missing: one checked, or accepted into our own bucket, between asking about its file and taking the lock is not started', async () => {
    const checked = world({ onQuery: (text, db) => { if (/FOR UPDATE/.test(text)) db.checks.push(CHECK()); } });
    assert.equal((await checked.call('POST', { missing: true })).body.started.length, 0);
    assert.equal(checked.db.checks.length, 1);
    // Its accept starts the report, on our own copy: this call asked about the portal's.
    const accepted = world({ onQuery: (text, db) => { if (/FOR UPDATE/.test(text)) db.documents = [DOCUMENT()]; } });
    assert.equal((await accepted.call('POST', { missing: true })).body.started.length, 0);
    assert.equal(accepted.db.checks.length, 0);
});

test('missing: files that wait for their scan do not use up the four a call may start, and no more than four start', async () => {
    const uploads = [1, 2, 3, 4, 5, 6, 7].map(n => UPLOAD({ id: 70 + n, final_key: `files/fwd/${70 + n}/${'b'.repeat(32)}.pdf` }));
    const w = world({ uploads });
    const send = w.common.s3.send;
    const waiting = new Set(uploads.slice(0, 2).map(u => u.final_key));
    w.common.s3.send = async (cmd) => {
        if (waiting.has(cmd.input.Key) && cmd.constructor.name === 'GetObjectTaggingCommand') return { TagSet: [] };
        if (waiting.has(cmd.input.Key)) throw Object.assign(new Error('Access Denied'), { name: 'AccessDenied' });
        return send(cmd);
    };
    const r = await w.call('POST', { missing: true });
    assert.deepEqual([r.body.started.map(c => c.uploadId), r.body.waitingForScan], [[73, 74, 75, 76], 2]);
});

test('missing: a file the scan blocked is never read: its report says why, once', async () => {
    for (const gate of [true, false]) {
        const w = world({ tag: 'THREATS_FOUND', gate });
        const r = await w.call('POST', { missing: true });
        assert.equal(r.body.started.length, 0);
        await settle();
        assert.deepEqual(w.db.checks.map(c => [c.status, c.error_code]), [['failed', 'FILE_SCAN_FAILED']]);
        assert.match(w.db.checks[0].error_message, /malware/);
        await w.call('POST', { missing: true });
        assert.equal(w.db.checks.length, 1);
        assert.deepEqual([w.ran, w.reads], [[], []]);
    }
});

// ── a person asking ──────────────────────────────────────────────────────

test('"Check again" makes a new report beside the old one, but not while one is being made', async () => {
    const w = world({ checks: [CHECK()] });
    assert.equal((await w.call('POST', { checkId: 1 })).body.started.length, 1);
    await settle();
    assert.equal(w.db.checks.length, 2);
    const busy = world({ checks: [CHECK({ status: 'processing', verdict: null })] });
    const r = await busy.call('POST', { checkId: 1 });
    assert.deepEqual([r.body.started.length, r.body.alreadyRunning.length], [0, 1]);
    // One cut short is not being made any more.
    const stuck = world({ checks: [CHECK({ status: 'processing', verdict: null, stuck: 1 })] });
    assert.equal((await stuck.call('POST', { checkId: 1 })).body.started.length, 1);
});

test('a person asking about a blocked file: it is not read even where the bucket would let it be', async () => {
    const w = world({ tag: 'THREATS_FOUND', gate: false });
    await w.call('POST', { uploadId: 70 });
    await settle();
    assert.deepEqual(w.db.checks.map(c => c.error_code), ['FILE_SCAN_FAILED']);
    assert.deepEqual(w.reads, []);
});

test('two requests at once start one report', async () => {
    const w = world();
    const both = await Promise.all([w.call('POST', { missing: true }), w.call('POST', { uploadId: 70 })]);
    assert.equal(both.reduce((n, r) => n + r.body.started.length, 0), 1);
    assert.equal(w.db.checks.length, 1);
});

// ── an accepted upload ───────────────────────────────────────────────────

test('accepting starts a report when there is none, or only one the scan held up; not when there is one', async () => {
    for (const [checks, expected] of [[[], 1], [[REFUSED()], 2], [[CHECK()], 1], [[CHECK({ status: 'processing', verdict: null })], 1]]) {
        const w = world({ checks, documents: [DOCUMENT()], uploads: [UPLOAD({ review_status: 'received' })] });
        w.hooks.startForUpload({ userEmail: 'ops@us.com' }, { shipmentId: 1214, uploadId: 70 });
        await settle();
        assert.equal(w.db.checks.length, expected, JSON.stringify(checks.map(c => c.status)));
    }
});

// ── the scan's result ────────────────────────────────────────────────────

test('a clean scan of a customs draft or entry makes its report, with nobody asking', async () => {
    for (const kind of ['customs_draft', 'customs_entry']) {
        const w = world({ uploads: [UPLOAD({ kind, note: kind === 'customs_entry' ? '26GB12345678901234' : null })] });
        const out = await scanned(w);
        assert.equal(out.outcome, 'checked');
        assert.deepEqual(w.ran, [{ id: 1, deadline: 123456 }]);
        const [c] = w.db.checks;
        assert.deepEqual([c.status, c.forwarder_upload_id, c.shipment_id, c.kind, c.bucket, c.s3_key, c.requested_by_email], ['succeeded', 70, 1214, kind, 'portal', KEY, null]);
        // Audited in the same transaction, as nobody's.
        assert.deepEqual(w.db.audits.map(a => [a[0], a[1], a[2], a[5]]), [['customs_entry_check', 1, 'create', null]]);
    }
});

test('a scan result starts the report of its own file only, not of another on the same container', async () => {
    const w = world({ uploads: [UPLOAD({ id: 71, final_key: `files/fwd/71/${'b'.repeat(32)}.pdf` }), UPLOAD()] });
    assert.equal((await scanned(w)).outcome, 'checked');
    assert.deepEqual(w.db.checks.map(c => c.forwarder_upload_id), [70]);
});

test('the same scan result twice, one after the other or at once, makes one report', async () => {
    const one = world();
    await scanned(one);
    assert.equal((await scanned(one)).outcome, 'skipped');
    assert.equal(one.db.checks.length, 1);
    const both = world();
    const out = await Promise.all([scanned(both), scanned(both)]);
    assert.deepEqual(out.map(o => o.outcome).sort(), ['checked', 'skipped']);
    assert.deepEqual([both.db.checks.length, both.ran.length], [1, 1]);
});

test('the scan result beside the page opening, and beside an accept, makes one report', async () => {
    const page = world();
    await Promise.all([scanned(page), page.call('POST', { missing: true })]);
    await settle();
    assert.deepEqual([page.db.checks.length, page.ran.length], [1, 1]);
    const accept = world();
    accept.hooks.startForUpload({}, { shipmentId: 1214, uploadId: 70 });
    await scanned(accept);
    await settle();
    assert.deepEqual([accept.db.checks.length, accept.ran.length], [1, 1]);
});

test('a clean scan makes the report that was refused before it, or that an earlier scan result failed', async () => {
    for (const error_code of ['FILE_REFUSED', 'FILE_SCAN_FAILED']) {
        const w = world({ checks: [REFUSED({ error_code })] });
        assert.equal((await scanned(w)).outcome, 'checked', error_code);
        assert.equal(w.db.checks.length, 2);
    }
    const other = world({ checks: [REFUSED({ error_code: 'MODEL_CALL_FAILED' })] });
    assert.equal((await scanned(other)).outcome, 'skipped');
});

test('a file that did not pass the scan is never read: its report says why, once', async () => {
    for (const result of ['THREATS_FOUND', 'UNSUPPORTED', 'ACCESS_DENIED', 'FAILED', 'SOMETHING_NEW']) {
        const w = world({ tag: result });
        assert.equal((await scanned(w, scan({}, result))).outcome, 'scan_failed', result);
        await scanned(w, scan({}, result));
        assert.deepEqual(w.db.checks.map(c => [c.status, c.error_code]), [['failed', 'FILE_SCAN_FAILED']]);
        assert.deepEqual([w.ran, w.reads], [[], []]);
    }
});

test('any other file is left alone: an invoice, a photo, a bill of lading, one taken back, one that is gone', async () => {
    const cases = [
        ...['invoice', 'loading_photo', 'bill_of_lading'].map(kind => [[UPLOAD({ kind })], 'not_customs']),
        [[UPLOAD({ upload_status: 'withdrawn' })], 'withdrawn'],
        [[], 'no_such_upload'],
        // A copy of an attempt that lost its turn: the upload's file is another.
        [[UPLOAD({ final_key: `files/fwd/70/${'c'.repeat(32)}.pdf` })], 'not_its_file'],
    ];
    for (const [uploads, reason] of cases) {
        for (const result of ['NO_THREATS_FOUND', 'THREATS_FOUND']) {
            const w = world({ uploads });
            assert.deepEqual(await scanned(w, scan({}, result)), { outcome: 'skipped', reason, uploadId: 70 });
            assert.equal(w.db.checks.length, 0, reason);
        }
    }
    // A container deleted since.
    const gone = world({ shipment: false });
    assert.equal((await scanned(gone)).reason, 'no_such_shipment');
    assert.equal(gone.db.checks.length, 0);
});

test('taken back while the report was about to start: none is made', async () => {
    const w = world({ onQuery: (text, db) => { if (/FOR UPDATE/.test(text)) db.uploads[0].upload_status = 'withdrawn'; } });
    assert.equal((await scanned(w)).outcome, 'skipped');
    assert.equal(w.db.checks.length, 0);
});

test('an event that is not a scan of a forwarder\'s file reads nothing', async () => {
    const events = [
        {}, null, { uploadId: 70 }, { ...scan(), source: 'aws.s3' }, scan({ bucketName: 'another-bucket' }),
        ...['files/fwd/70/x.pdf', `files/sup/70/${'a'.repeat(32)}.pdf`, `files/fwd/0/${'a'.repeat(32)}.pdf`, `files/fwd/70/${'a'.repeat(32)}.pdf/more`, undefined]
            .map(objectKey => scan({ objectKey })),
    ];
    for (const event of events) {
        const w = world();
        assert.equal((await scanned(w, event)).outcome, 'skipped', JSON.stringify(event));
        assert.deepEqual(w.db.asked, []);
    }
});

test('a scan result ahead of the portal marking the file sent is waited for; one never sent is given up on', async () => {
    let reads = 0;
    const late = world({
        uploads: [UPLOAD({ upload_status: 'draft', final_key: null })],
        onQuery: (text, db) => { if (/WHERE u\.id = \?/.test(text) && ++reads === 3) Object.assign(db.uploads[0], { upload_status: 'sent', final_key: KEY }); },
    });
    assert.equal((await scanned(late)).outcome, 'checked');
    assert.equal(reads, 3);
    const never = world({ uploads: [UPLOAD({ upload_status: 'draft', final_key: null })] });
    assert.deepEqual(await scanned(never), { outcome: 'skipped', reason: 'not_sent', uploadId: 70 });
    assert.equal(never.db.checks.length, 0);
});

test('a database error is thrown, so the Lambda is run again; an audit that fails starts nothing', async () => {
    const down = world({ onQuery: () => new Error('connection lost') });
    await assert.rejects(scanned(down), /connection lost/);
    const audit = world({ onQuery: text => (/^INSERT INTO audit_log/.test(text) ? new Error('audit down') : undefined) });
    await assert.rejects(scanned(audit), /audit down/);
    assert.deepEqual(audit.ran, []);
});

test('a deadlock is tried once more; the first thing a start reads is the shipment, locked', async () => {
    let failed = 0;
    const w = world({ onQuery: text => (/FOR UPDATE/.test(text) && failed++ === 0 ? Object.assign(new Error('deadlock'), { errno: 1213 }) : undefined) });
    assert.equal((await scanned(w)).outcome, 'checked');
    assert.equal(w.db.checks.length, 1);
    const asked = w.db.asked;
    const locks = asked.findIndex(s => /FOR UPDATE/.test(s));
    assert.match(asked[locks], /^SELECT id, reference FROM shipments WHERE id = \? AND deleted_at IS NULL FOR UPDATE$/);
});

// ── the FROM FORWARDERS list ─────────────────────────────────────────────

test('each upload\'s newest report, and only the uploads asked about; a server without the table has none', async () => {
    const w = world({ checks: [REFUSED({ id: 1 }), CHECK({ id: 2, verdict: 'differences' }), CHECK({ id: 3, forwarder_upload_id: 71, verdict: 'same_result' }), CHECK({ id: 4, forwarder_upload_id: 99 })] });
    const found = await w.common.withConnection(conn => runs().newestChecks(conn, [70, 71, 72]));
    assert.deepEqual([...found].map(([id, c]) => [id, c.id, c.verdict]), [[70, 2, 'differences'], [71, 3, 'same_result']]);
    assert.equal((await runs().newestChecks({ query: async () => { throw new Error('asked'); } }, [])).size, 0);
    const none = { query: async () => { throw Object.assign(new Error('no table'), { errno: 1146, sqlMessage: "Table 'jfa.customs_entry_checks' doesn't exist" }); } };
    assert.equal((await runs().newestChecks(none, [70])).size, 0);
    await assert.rejects(runs().newestChecks({ query: async () => { throw new Error('lost'); } }, [70]), /lost/);
});

// ── the check itself: why a file was not read ────────────────────────────

test('the real check keeps why its file was not read: the scan\'s reasons as they are, anything else as unavailable', async () => {
    const { runCustomsEntryCheck } = require('../src/services/customs-entry-check');
    for (const [code, kept] of [['FILE_REFUSED', 'FILE_REFUSED'], ['FILE_SCAN_FAILED', 'FILE_SCAN_FAILED'], ['NoSuchKey', 'FILE_UNAVAILABLE'], [undefined, 'FILE_UNAVAILABLE']]) {
        const failed = [];
        const conn = {
            release() {},
            query: async (sql, params) => {
                if (/^\s*SELECT \* FROM customs_entry_checks WHERE id = \?/.test(sql)) return [[CHECK({ status: 'processing' })]];
                if (/FROM shipments WHERE id = \?/.test(sql)) return [[{ id: 1214, reference: '339' }]];
                if (/UPDATE customs_entry_checks/.test(sql)) { failed.push(params); return [{ affectedRows: 1 }]; }
                return [[]];
            },
        };
        const out = await runCustomsEntryCheck({ getConnection: async () => conn }, { id: 1, fetchFile: async () => { throw Object.assign(new Error('why'), { code }); } });
        assert.deepEqual(out, { failed: kept });
        assert.deepEqual(failed, [[kept, 'why', 1]]);
    }
});

// ── the wiring ───────────────────────────────────────────────────────────

test('serverless.yml runs it on every scan result under files/fwd/, for less time than a run is given before it is shown as cut short', () => {
    const yml = require('fs').readFileSync(require('path').join(__dirname, '..', 'serverless.yml'), 'utf8').replace(/\r\n/g, '\n');
    const block = /\n {2}customsUploadCheck:\n([\s\S]*?)\n\n/.exec(yml);
    assert.ok(block, 'the function is declared');
    assert.match(block[1], /handler: src\/handlers\/customs-upload-check\.handler/);
    assert.match(block[1], /- GuardDuty Malware Protection Object Scan Result/);
    assert.match(block[1], /- jportal-pi-uploads-\$\{self:custom\.envName\}/);
    assert.match(block[1], /- prefix: 'files\/fwd\/'/);
    const timeout = Number(/timeout: (\d+)/.exec(block[1])[1]);
    assert.ok(timeout < runs().STUCK_MINUTES * 60, `${timeout} s`);
    assert.equal(typeof require('../src/handlers/customs-upload-check').handler, 'function');
});
