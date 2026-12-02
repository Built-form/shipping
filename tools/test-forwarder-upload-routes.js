'use strict';

// A forwarder's files (docs/forwarder-containers.md, slice C): the routes that
// accept or send back an invoice, a loading photo or a bill of lading a
// forwarder uploaded on the supplier portal (src/services/forwarder-upload-routes.js),
// against a scripted connection and a scripted S3: what is read and written
// where, in which order, and what is never written when a request is refused.
// No database, no network.
//
//   npm run test:unit

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { registerForwarderUploadRoutes, UPLOAD_REFUSAL_TEXT } = require('../src/services/forwarder-upload-routes');

process.env.PI_UPLOADS_BUCKET = 'portal-bucket';
const PDF = Buffer.from('%PDF-1.7\ninvoice');
const JPG = Buffer.from([0xff, 0xd8, 0xff, 0xe0, 0, 0x10, 1, 2, 3]);
const FINAL_KEY = `files/fwd/70/${'a'.repeat(32)}.pdf`;
const UUID_KEY = /^[a-z-]+\/[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\/[A-Za-z0-9._-]+$/;
const err = (errno) => Object.assign(new Error(`errno ${errno}`), { errno });

function scripted(rules) {
    const asked = [];
    const conn = {
        query: async (sql, params = []) => {
            const text = String(sql).replace(/\s+/g, ' ').trim();
            asked.push({ sql: text, params });
            for (const [pattern, answer] of rules) {
                if (pattern.test(text)) {
                    const out = typeof answer === 'function' ? answer(params, text) : answer;
                    if (out instanceof Error) throw out;
                    return out;
                }
            }
            throw new Error(`unscripted statement: ${text.slice(0, 150)}`);
        },
        beginTransaction: async () => { asked.push({ sql: 'BEGIN', params: [] }); },
        commit: async () => { asked.push({ sql: 'COMMIT', params: [] }); },
        rollback: async () => { asked.push({ sql: 'ROLLBACK', params: [] }); },
    };
    return { conn, asked, wrote: pattern => asked.filter(a => pattern.test(a.sql)) };
}

const UPLOAD = (over = {}) => ({
    id: 70, shipment_id: 1214, container_ref: '339', forwarder_id: 4, kind: 'invoice', user_email: 'mei@fwd.example', user_name: 'Mei',
    filename: 'invoice 339.pdf', content_type: 'application/pdf', file_size: PDF.length, final_key: FINAL_KEY, s3_etag: '"e1"', note: null,
    upload_status: 'sent', review_status: 'open', decided_note: null, decided_by: null, filed_key: null, filed_id: null,
    sent_at_iso: '2026-11-23T09:01:00Z', decided_at_iso: null, withdrawn_at_iso: null, forwarder_name: 'test2forwarder', theirs: 1,
    // What the portal's view says its forwarder holds on the container (2026-11-24): the freight.
    does_freight: 1, does_delivery: 0, does_customs: 0,
    ...over,
});
const SHIPMENT = (over = {}) => ({
    id: 1214, reference: '339', mode: 'SEA', stage: 'BOOKED', deleted_at: null, merged_into_id: null, forwarder_id: 4, forwarder: 'test2forwarder',
    delivery_forwarder_id: null, customs_forwarder_id: null, ...over,
});

// `row`: the upload as it stands; a decision's own writes change it, so a later read sees them.
function build({ row = UPLOAD(), shipment = SHIPMENT(), bookings = [], forwarders = [{ id: 3, name: 'DCG', deleted_at: null }, { id: 4, name: 'test2forwarder', deleted_at: null }],
    payees = [], onBoard = ['Ningbo Medical Co'], duplicates = [], object = { bytes: PDF }, insertError = null, filed = null, userType = 'standard', documents = [], rules = [] } = {}) {
    const routes = {};
    const app = Object.fromEntries(['get', 'post', 'delete', 'patch'].map(m => [m, (path, fn) => { routes[`${m.toUpperCase()} ${path}`] = fn; }]));
    const state = { row: row ? { ...row } : null };
    const db = scripted([
        ...rules,
        [/FROM `jportal`\.forwarder_uploads u .*WHERE u\.id = \? FOR UPDATE/, () => [state.row ? [{ ...state.row }] : []]],
        [/FROM `jportal`\.forwarder_uploads u .*WHERE u\.id = \?$/, () => [state.row ? [{ ...state.row }] : []]],
        [/^UPDATE `jportal`\.forwarder_uploads SET filed_key = \?/, (p) => { if (state.row && state.row.filed_key == null) state.row.filed_key = p[0]; return [{ affectedRows: 1 }]; }],
        [/^UPDATE `jportal`\.forwarder_uploads SET review_status = 'received'/, (p) => { Object.assign(state.row, { review_status: 'received', decided_by: p[0], decided_note: p[1], filed_id: p[2], decided_at_iso: '2026-11-23T12:00:00Z' }); return [{ affectedRows: 1 }]; }],
        [/^UPDATE `jportal`\.forwarder_uploads SET review_status = 'rejected'/, (p) => { Object.assign(state.row, { review_status: 'rejected', decided_note: p[0], decided_by: p[1], decided_at_iso: '2026-11-23T12:00:00Z' }); return [{ affectedRows: 1 }]; }],
        [/FROM shipments WHERE id = \? FOR UPDATE/, () => [shipment ? [shipment] : []]],
        [/FROM freight_bookings fb JOIN freight_quote_requests fr .* FOR UPDATE OF fb/, () => [bookings]],
        [/FROM forwarders WHERE id IN/, () => [forwarders]],
        [/FROM payment_extras ex WHERE ex\.shipment_id = \? AND ex\.forwarder_id = \?/, () => [payees.map(supplier_name => ({ supplier_name }))]],
        [/^SELECT DISTINCT o\.supplier AS name FROM orders o/, () => [onBoard.map(name => ({ name }))]],
        [/^SELECT id FROM shipment_payment_documents WHERE deleted_at IS NULL AND filename = \? AND file_size = \? AND shipment_id = \?/, () => [duplicates.map(id => ({ id }))]],
        [/^INSERT INTO shipment_payment_documents/, () => (insertError || [{ insertId: 900 }])],
        [/^INSERT INTO container_photos/, () => (insertError || [{ insertId: 901 }])],
        [/^INSERT INTO shipment_forwarder_documents/, () => (insertError || [{ insertId: 902 }])],
        [/^SELECT \* FROM shipment_payment_documents WHERE (id|forwarder_upload_id) = \?/, () => [filed === 'deleted' ? [] : [{ id: 900, filename: 'invoice 339.pdf', deleted_at: null }]]],
        [/^SELECT id, filename, deleted_at FROM container_photos WHERE (id|forwarder_upload_id) = \?/, () => [[{ id: 901, filename: 'door.jpg', deleted_at: null }]]],
        [/FROM shipment_forwarder_documents d WHERE d\.(id|forwarder_upload_id) = \?/, () => [documents.length ? documents : [{ id: 902, shipment_id: 1214, filename: 'bl.pdf', accepted_by_email: 'ops@us.com', deleted_at: null }]]],
        [/^UPDATE shipment_forwarder_documents SET deleted_at/, () => [{ affectedRows: 1 }]],
    ]);
    const s3Calls = [];
    const s3 = {
        send: async (cmd) => {
            const kind = cmd.constructor.name;
            s3Calls.push({ kind, input: cmd.input });
            if (kind === 'GetObjectCommand') {
                if (!object) throw Object.assign(new Error('NoSuchKey'), { name: 'NoSuchKey' });
                if (object.error) throw object.error;
                return { ContentLength: object.length ?? object.bytes.length, ContentType: object.type, Body: { transformToByteArray: async () => object.bytes, destroy() {} } };
            }
            if (kind === 'PutObjectCommand') return {};
            throw new Error(`unexpected S3 command ${kind}`);
        },
    };
    const audits = [];
    const extracted = [];
    const signedFor = [];
    registerForwarderUploadRoutes(app, {
        withConnection: fn => fn(db.conn),
        ready: async () => {},
        s3, poBucket: 'po-bucket', publicS3Url: key => `https://po.example/${key}`,
        recordAudit: async (conn, entry) => { audits.push(entry); },
        startExtraction: (req, documentId) => { extracted.push(documentId); },
        getSignedUrl: async (client, cmd) => { signedFor.push(cmd.input); return `https://signed.example/${cmd.input.Key}`; },
        documentJson: d => ({ id: d.id, filename: d.filename }),
        log: { error() {}, warn() {} },
        env: {},
    });
    const call = async (route, req = {}) => {
        let status = 200;
        let body = null;
        const res = { headersSent: false, status(s) { status = s; return this; }, json(b) { body = b; this.headersSent = true; return this; } };
        await routes[route]({ query: {}, params: { id: '70' }, body: {}, userEmail: 'ops@us.com', userType, ...req }, res);
        return { status, body };
    };
    return { call, db, s3Calls, audits, extracted, signedFor, state };
}

const ACCEPT = 'POST /api/v1/forwarder-uploads/:id(\\d+)/accept';
const REJECT = 'POST /api/v1/forwarder-uploads/:id(\\d+)/reject';
const FILE = 'GET /api/v1/forwarder-uploads/:id(\\d+)/file';
const DELETE_DOC = 'DELETE /api/v1/forwarder-documents/:id(\\d+)';
const sqlOf = t => t.db.asked.map(a => a.sql);
const refusal = (code, allowedNext, extra = {}) => ({ error: UPLOAD_REFUSAL_TEXT[code], code, allowedNext, ...extra });

// ── accept ───────────────────────────────────────────────────────────────

test('accept: a role that may not decide is refused before anything is read', async () => {
    for (const route of [ACCEPT, REJECT]) {
        const t = build({ userType: 'accountant' });
        const r = await t.call(route, { body: { note: 'Wrong container' } });
        assert.equal(r.status, 403, route);
        assert.equal(r.body.code, 'CANNOT_DECIDE');
        assert.equal(t.db.asked.length, 0);
        assert.deepEqual(t.s3Calls, []);
    }
});

test('accept an invoice: copied to our bucket at a key made once, filed under the forwarder\'s name with its id, the upload marked, and then read', async () => {
    const t = build({ payees: ['DCG Logistics Ltd'] });
    const r = await t.call(ACCEPT);
    assert.equal(r.status, 200);
    assert.deepEqual(r.body.filed, { as: 'invoice', id: 900, document: { id: 900, filename: 'invoice 339.pdf' } });
    assert.equal(r.body.replayed, false);
    assert.deepEqual([r.body.upload.id, r.body.upload.state, r.body.upload.decidedBy, r.body.upload.filedId], [70, 'received', 'ops@us.com', 900]);
    // The file: read from the portal's bucket BY ITS KEY, with no ETag condition, and written to ours.
    assert.deepEqual(t.s3Calls.map(c => c.kind), ['GetObjectCommand', 'PutObjectCommand']);
    assert.deepEqual(t.s3Calls[0].input, { Bucket: 'portal-bucket', Key: FINAL_KEY });
    const put = t.s3Calls[1].input;
    assert.equal(put.Bucket, 'po-bucket');
    assert.match(put.Key, /^shipment-payments\/[0-9a-f-]{36}\/invoice_339\.pdf$/);
    assert.match(put.Key, UUID_KEY);
    assert.equal(put.ContentType, 'application/pdf');
    assert.ok(put.Body.equals(PDF));
    assert.equal(t.state.row.filed_key, put.Key);
    // Filed as a balance invoice on the shipment, under the name the forwarder is paid under, with its id.
    const ins = t.db.wrote(/^INSERT INTO shipment_payment_documents/)[0];
    assert.match(ins.sql, /\(shipment_id, shipment_reference, supplier_name, supplier_key, payment_id, doc_kind, filename, s3_key, public_url, content_type, file_size, notes, extract_status, uploaded_by_email, forwarder_upload_id, forwarder_id\)/);
    assert.deepEqual(ins.params.slice(0, 4), [1214, '339', 'DCG Logistics Ltd', 'dcg logistics ltd']);
    assert.deepEqual(ins.params.slice(4), ['invoice 339.pdf', put.Key, `https://po.example/${put.Key}`, 'application/pdf', PDF.length,
        'Uploaded by the forwarder on the supplier portal (forwarder upload 70).', 'mei@fwd.example', 70, 4]);
    const mark = t.db.wrote(/SET review_status = 'received'/)[0];
    // Who, our words beside an approval (none: only a customs draft or entry carries any), what it was filed as, which upload.
    assert.deepEqual(mark.params, ['ops@us.com', null, 900, 70]);
    assert.match(mark.sql, /WHERE id = \? AND upload_status = 'sent' AND review_status = 'open'$/);
    assert.deepEqual(t.audits.map(a => [a.entityType, a.entityId, a.action]), [['shipment_payment_document', 900, 'create'], ['forwarder_upload', 70, 'accept']]);
    // Its reading starts only once everything is committed.
    assert.deepEqual(t.extracted, [900]);
    assert.ok(sqlOf(t).lastIndexOf('COMMIT') > sqlOf(t).findIndex(s => /^INSERT INTO shipment_payment_documents/.test(s)));
});

test('accept an invoice: with no payment to that forwarder on the container, it is filed under its name on the Forwarders list', async () => {
    const t = build();
    await t.call(ACCEPT);
    assert.deepEqual(t.db.wrote(/^INSERT INTO shipment_payment_documents/)[0].params.slice(2, 4), ['test2forwarder', 'test2forwarder']);
});

test('accept: the decision is made under the locks, and whose container it is, is read there', async () => {
    const t = build();
    await t.call(ACCEPT);
    const sql = sqlOf(t);
    const begin = sql.lastIndexOf('BEGIN');
    const order = sql.slice(begin + 1, begin + 5).map(s => (/FROM (?:`jportal`\.)?(\w+)/.exec(s) || [])[1]);
    assert.deepEqual(order, ['shipments', 'freight_bookings', 'forwarders', 'forwarder_uploads']);
    for (const s of sql.slice(begin + 1, begin + 5)) assert.match(s, /FOR (UPDATE|SHARE)/);
    // The copy is made before that transaction, never inside it.
    assert.equal(t.s3Calls.length, 2);
});

test('accept: refused, with nothing filed, when the container is no longer that forwarder\'s', async () => {
    for (const shipment of [SHIPMENT({ forwarder_id: 3, forwarder: 'DCG' }), SHIPMENT({ deleted_at: new Date() }), SHIPMENT({ forwarder_id: null, forwarder: null })]) {
        const t = build({ shipment });
        const r = await t.call(ACCEPT);
        assert.deepEqual(r, { status: 409, body: refusal('NOT_THEIR_CONTAINER', ['reject']) });
        assert.equal(t.db.wrote(/^INSERT INTO/).length, 0);
        assert.equal(t.db.wrote(/SET review_status/).length, 0);
        assert.deepEqual(t.extracted, []);
    }
    // Said by the portal's own view before anything is copied: it has no row for that forwarder.
    const t = build({ row: UPLOAD({ theirs: 0, does_freight: null, does_delivery: null, does_customs: null }) });
    assert.equal((await t.call(ACCEPT)).body.code, 'NOT_THEIR_CONTAINER');
    assert.deepEqual(t.s3Calls, []);
});

// ── several forwarders on one container, by duty (2026-11-24) ────────────

test('accept: a file is taken only from the company that holds its kind\'s duty; the delivery company\'s loading photo is refused', async () => {
    // Freight is forwarder 4's (picked), delivery is forwarder 3's.
    const shipment = SHIPMENT({ delivery_forwarder_id: 3 });
    const photo = UPLOAD({ forwarder_id: 3, forwarder_name: 'DCG', kind: 'loading_photo', filename: 'door.jpg', content_type: 'image/jpeg', file_size: JPG.length });
    // The view already says it: nothing is copied.
    let t = build({ shipment, row: { ...photo, does_freight: 0, does_delivery: 1 } });
    let r = await t.call(ACCEPT);
    assert.deepEqual(r, { status: 409, body: refusal('NOT_THEIR_DUTY', ['reject'], { kind: 'loading_photo' }) });
    assert.deepEqual(t.s3Calls, []);
    // The view said freight when the page was read, and the pick moved since: refused under the locks, nothing filed.
    t = build({ shipment, row: { ...photo, does_freight: 1 }, object: { bytes: JPG } });
    r = await t.call(ACCEPT);
    assert.deepEqual(r, { status: 409, body: refusal('NOT_THEIR_DUTY', ['reject'], { kind: 'loading_photo' }) });
    assert.equal(t.db.wrote(/^INSERT INTO/).length, 0);
    assert.equal(t.db.wrote(/SET review_status/).length, 0);
    // It can still be sent back.
    r = await build({ shipment, row: photo }).call(REJECT, { body: { note: 'Not yours to send' } });
    assert.equal(r.status, 200);
});

// ── the draft customs entry (2026-11-24) ─────────────────────────────────
//
// Forwarder 4 carries the freight; forwarder 3 (DCG) handles customs.

const CUSTOMS_SHIPMENT = (over = {}) => SHIPMENT({ customs_forwarder_id: 3, ...over });
const DRAFT = (over = {}) => UPLOAD({
    id: 70, forwarder_id: 3, forwarder_name: 'DCG', kind: 'customs_draft', filename: 'entry draft.pdf',
    does_freight: 0, does_delivery: 0, does_customs: 1, ...over,
});

test('accept a draft customs entry: approved, it is kept with the container\'s forwarder documents as its own kind', async () => {
    const t = build({ shipment: CUSTOMS_SHIPMENT(), row: DRAFT() });
    const r = await t.call(ACCEPT, { body: { kind: 'customs_draft' } });
    assert.equal(r.status, 200);
    assert.deepEqual(r.body.filed.as, 'document');
    const [insert] = t.db.wrote(/^INSERT INTO shipment_forwarder_documents/);
    // shipment, reference, forwarder id, forwarder name, kind, filename, key, ...
    assert.deepEqual(insert.params.slice(0, 6), [1214, '339', 3, 'DCG', 'customs_draft', 'entry draft.pdf']);
    assert.match(insert.params[6], /^forwarder-documents\/[0-9a-f-]{36}\/entry_draft\.pdf$/);
    assert.equal(t.db.wrote(/SET review_status = 'received'/).length, 1);
    const audit = t.audits.find(a => a.entityType === 'shipment_forwarder_document');
    assert.equal(audit.after.kind, 'customs_draft');
    assert.equal(audit.after.forwarderId, 3);
    // A bill of lading is still filed as a bill of lading.
    const bl = build({ row: UPLOAD({ kind: 'bill_of_lading' }) });
    await bl.call(ACCEPT);
    assert.equal(bl.db.wrote(/^INSERT INTO shipment_forwarder_documents/)[0].params[4], 'bill_of_lading');
});

test('a draft customs entry is decided only by a ShipLine that names its kind: an older build can neither accept it nor send it back', async () => {
    for (const body of [{}, { kind: 'bill_of_lading' }, { preset: 'Proof of loading' }]) {
        const t = build({ shipment: CUSTOMS_SHIPMENT(), row: DRAFT() });
        const r = await t.call(ACCEPT, { body });
        assert.deepEqual(r, { status: 409, body: refusal('CLIENT_TOO_OLD', ['reload']) }, JSON.stringify(body));
        assert.deepEqual(t.s3Calls, [], 'nothing is copied');
        assert.equal(t.db.wrote(/^INSERT INTO|^UPDATE/).length, 0);
    }
    let t = build({ shipment: CUSTOMS_SHIPMENT(), row: DRAFT() });
    let r = await t.call(REJECT, { body: { note: 'The commodity code is wrong' } });
    assert.deepEqual(r, { status: 409, body: refusal('CLIENT_TOO_OLD', ['reload']) });
    assert.equal(t.db.wrote(/SET review_status/).length, 0);
    t = build({ shipment: CUSTOMS_SHIPMENT(), row: DRAFT() });
    r = await t.call(REJECT, { body: { note: 'The commodity code is wrong', kind: 'customs_draft' } });
    assert.equal(r.status, 200);
    assert.equal(t.state.row.review_status, 'rejected');
    // The original three kinds are decided exactly as before, with no kind named.
    assert.equal((await build().call(REJECT, { body: { note: 'Wrong container' } })).status, 200);
});

test('a draft customs entry is taken only from the company that handles customs', async () => {
    // Sent by the freight forwarder: it does not handle customs here.
    let t = build({ shipment: CUSTOMS_SHIPMENT(), row: DRAFT({ forwarder_id: 4, forwarder_name: 'test2forwarder', does_freight: 1, does_customs: 0 }) });
    let r = await t.call(ACCEPT, { body: { kind: 'customs_draft' } });
    assert.deepEqual(r, { status: 409, body: refusal('NOT_THEIR_DUTY', ['reject'], { kind: 'customs_draft' }) });
    assert.deepEqual(t.s3Calls, []);
    // Customs was handed to another company after the page was read: refused under the locks, nothing filed.
    t = build({ shipment: SHIPMENT({ customs_forwarder_id: 4 }), row: DRAFT() });
    r = await t.call(ACCEPT, { body: { kind: 'customs_draft' } });
    assert.deepEqual(r, { status: 409, body: refusal('NOT_THEIR_CONTAINER', ['reject']) });
    assert.equal(t.db.wrote(/^INSERT INTO/).length, 0);
});

test('accept an invoice from the company that delivers: filed under ITS name and id, not the freight forwarder\'s', async () => {
    const shipment = SHIPMENT({ delivery_forwarder_id: 3 });
    const t = build({ shipment, row: UPLOAD({ forwarder_id: 3, forwarder_name: 'DCG', does_freight: 0, does_delivery: 1 }) });
    const r = await t.call(ACCEPT);
    assert.equal(r.status, 200);
    const [insert] = t.db.wrote(/^INSERT INTO shipment_payment_documents/);
    assert.equal(insert.params[2], 'DCG', 'the name it is filed under');
    assert.equal(insert.params[insert.params.length - 1], 3, 'the forwarder id on the document');
    // The payee names looked up are that forwarder's on that container.
    assert.deepEqual(t.db.wrote(/FROM payment_extras ex WHERE ex\.shipment_id = \? AND ex\.forwarder_id = \?/)[0].params, [1214, 3]);
    // Every forwarder the container's rows name is locked with the decision: both picks.
    const locked = t.db.wrote(/FROM forwarders WHERE id IN \(\?\) ORDER BY id FOR SHARE/).pop();
    assert.deepEqual([...locked.params[0]].sort(), [3, 4]);
});

test('accept: an upload that was withdrawn, never sent, or already sent back is refused before anything is copied', async () => {
    const cases = [
        [UPLOAD({ upload_status: 'withdrawn' }), 'WITHDRAWN'],
        [UPLOAD({ upload_status: 'draft', final_key: null }), 'NOT_SENT'],
        [UPLOAD({ review_status: 'rejected' }), 'ALREADY_DECIDED'],
    ];
    for (const [row, code] of cases) {
        const t = build({ row });
        const r = await t.call(ACCEPT);
        assert.deepEqual(r, { status: 409, body: refusal(code, ['reload']) }, code);
        assert.deepEqual(t.s3Calls, []);
        assert.equal(t.db.wrote(/^(INSERT|UPDATE)/).length, 0);
    }
    const none = build({ row: null });
    assert.deepEqual(await none.call(ACCEPT), { status: 404, body: refusal('NO_SUCH_UPLOAD', ['reload']) });
});

test('accept: asked again for one already received, it answers what was filed and touches nothing', async () => {
    const t = build({ row: UPLOAD({ review_status: 'received', decided_by: 'kim@us.com', filed_id: 900, filed_key: 'shipment-payments/x/invoice_339.pdf' }) });
    const r = await t.call(ACCEPT);
    assert.equal(r.status, 200);
    assert.equal(r.body.replayed, true);
    assert.deepEqual(r.body.filed, { as: 'invoice', id: 900, document: { id: 900, filename: 'invoice 339.pdf' } });
    assert.deepEqual(t.s3Calls, []);
    assert.equal(t.db.wrote(/^(INSERT|UPDATE)/).length, 0);
    assert.deepEqual(t.extracted, []);
    // What it was filed as has been deleted since: said, not hidden.
    const gone = build({ row: UPLOAD({ review_status: 'received', filed_id: 900 }), filed: 'deleted' });
    const again = await gone.call(ACCEPT);
    assert.deepEqual([again.status, again.body.filed, again.body.replayed], [200, null, true]);
});

test('accept: the bytes must be the file the portal recorded', async () => {
    const cases = [
        ['a picture where the row says PDF', { bytes: Buffer.concat([JPG, Buffer.alloc(PDF.length - JPG.length)]) }, 'FILE_NOT_ITS_TYPE'],
        ['another size', { bytes: Buffer.concat([PDF, Buffer.from('x')]) }, 'FILE_SIZE_CHANGED'],
        ['gone from the portal', null, 'FILE_UNAVAILABLE'],
    ];
    for (const [name, object, code] of cases) {
        const t = build({ object });
        const r = await t.call(ACCEPT);
        assert.deepEqual(r, { status: 409, body: refusal(code, ['reject']) }, name);
        assert.equal(t.s3Calls.some(c => c.kind === 'PutObjectCommand'), false, name);
        assert.equal(t.db.wrote(/^INSERT INTO/).length, 0, name);
        assert.equal(t.db.wrote(/SET review_status/).length, 0, name);
    }
    // Far too large: refused on its length, without reading it.
    let read = false;
    const big = build({ object: { length: 11 * 1024 * 1024, get bytes() { read = true; return PDF; } } });
    assert.equal((await big.call(ACCEPT)).body.code, 'FILE_TOO_LARGE');
    assert.equal(read, false);
});

test('accept: the key of our copy is made once and kept, so a second try writes over its own copy', async () => {
    const kept = 'shipment-payments/3f2c9a40-1b7d-4c1e-9f51-0a2b3c4d5e6f/invoice_339.pdf';
    const t = build({ row: UPLOAD({ filed_key: kept }) });
    await t.call(ACCEPT);
    assert.equal(t.s3Calls[1].input.Key, kept);
    assert.equal(t.db.wrote(/SET filed_key = \?/).length, 0);
    assert.equal(t.db.wrote(/^INSERT INTO shipment_payment_documents/)[0].params[5], kept);
});

test('accept: a file replaced on the portal\'s row between the copy and the decision is refused', async () => {
    let n = 0;
    const moved = [/FROM `jportal`\.forwarder_uploads u .*WHERE u\.id = \? FOR UPDATE/, () => { n += 1; return [[UPLOAD({ filed_key: 'shipment-payments/3f2c9a40-1b7d-4c1e-9f51-0a2b3c4d5e6f/invoice_339.pdf', ...(n >= 2 ? { final_key: `files/fwd/70/${'b'.repeat(32)}.pdf` } : {}) })]]; }];
    const t = build({ rules: [moved] });
    const r = await t.call(ACCEPT);
    assert.deepEqual(r, { status: 409, body: refusal('FILE_CHANGED', ['reload']) });
    assert.equal(t.db.wrote(/^INSERT INTO shipment_payment_documents/).length, 0);
    assert.equal(sqlOf(t).at(-1), 'ROLLBACK');
});

test('accept an invoice: refused under a name that is a supplier\'s with goods on board, and when the same file is on the shipment already', async () => {
    let t = build({ payees: ['Ningbo Medical Co'], onBoard: ['Ningbo Medical Co'] });
    let r = await t.call(ACCEPT);
    assert.deepEqual(r, { status: 409, body: refusal('FILING_NAME_CLASH', ['reject'], { name: 'Ningbo Medical Co' }) });
    assert.equal(t.db.wrote(/^INSERT INTO/).length, 0);
    assert.deepEqual(t.extracted, []);
    t = build({ duplicates: [55] });
    r = await t.call(ACCEPT);
    assert.deepEqual(r, { status: 409, body: refusal('DUPLICATE_DOCUMENT', ['reject'], { existingId: 55 }) });
    assert.equal(t.db.wrote(/^INSERT INTO/).length, 0);
    assert.equal(sqlOf(t).at(-1), 'ROLLBACK');
});

test('accept: filed by a request that ran beside this one: theirs stands, and both are told the same', async () => {
    const t = build({ insertError: err(1062) });
    const r = await t.call(ACCEPT);
    assert.equal(r.status, 200);
    assert.equal(r.body.replayed, true);
    assert.deepEqual(r.body.filed, { as: 'invoice', id: 900, document: { id: 900, filename: 'invoice 339.pdf' } });
    assert.equal(t.db.wrote(/SET review_status = 'received'/).length, 0);
    assert.deepEqual(t.extracted, []);
});

test('accept: received by a request that held the locks first: this one is told what that one filed, and files nothing', async () => {
    // On a real server the row's lock serialises two accepts: the second never meets a
    // duplicate key, it meets the row already received once it has the locks.
    let t = null;
    t = build({ rules: [[/FROM shipments WHERE id = \? FOR UPDATE/, () => {
        Object.assign(t.state.row, { review_status: 'received', decided_by: 'someone.else@us.com', filed_id: 900, decided_at_iso: '2026-11-23T12:00:00Z' });
        return [[SHIPMENT()]];
    }]] });
    const r = await t.call(ACCEPT);
    assert.equal(r.status, 200);
    assert.equal(r.body.replayed, true);
    assert.deepEqual(r.body.filed, { as: 'invoice', id: 900, document: { id: 900, filename: 'invoice 339.pdf' } });
    assert.equal(r.body.upload.state, 'received');
    assert.equal(t.db.wrote(/^INSERT INTO/).length, 0);
    assert.equal(t.db.wrote(/SET review_status = 'received'/).length, 0);
    assert.deepEqual(t.audits, []);
    assert.deepEqual(t.extracted, []);
});

test('accept: taken back, or received by another request, between the first read and the copy: nothing is copied for it', async () => {
    // The first read is a plain one; the row is read again, locked, before our copy is made.
    const UNDER_LOCK = /FROM `jportal`\.forwarder_uploads u .*WHERE u\.id = \? FOR UPDATE/;
    let t = null;
    t = build({ rules: [[UNDER_LOCK, () => { Object.assign(t.state.row, { upload_status: 'withdrawn', withdrawn_at_iso: '2026-11-23T12:00:00Z' }); return [[{ ...t.state.row }]]; }]] });
    let r = await t.call(ACCEPT);
    assert.equal(r.status, 409);
    assert.deepEqual(r.body, refusal('WITHDRAWN', ['reload']));
    assert.deepEqual(t.s3Calls, []);
    assert.equal(t.db.wrote(/SET filed_key/).length, 0);

    t = build({ rules: [[UNDER_LOCK, () => { Object.assign(t.state.row, { review_status: 'received', decided_by: 'someone.else@us.com', filed_id: 900 }); return [[{ ...t.state.row }]]; }]] });
    r = await t.call(ACCEPT);
    assert.equal(r.status, 200);
    assert.equal(r.body.replayed, true);
    assert.deepEqual(r.body.filed, { as: 'invoice', id: 900, document: { id: 900, filename: 'invoice 339.pdf' } });
    assert.deepEqual(t.s3Calls, []);
    assert.equal(t.db.wrote(/^INSERT INTO/).length, 0);
    assert.deepEqual(t.audits, []);
});

test('accept a loading photo: with the container\'s photos, under its present number, as proof of loading', async () => {
    const photo = UPLOAD({ kind: 'loading_photo', filename: 'door.jpg', content_type: 'image/jpeg', file_size: JPG.length, final_key: `files/fwd/70/${'a'.repeat(32)}.jpg`, container_ref: '338', note: 'Left door' });
    const t = build({ row: photo, object: { bytes: JPG }, shipment: SHIPMENT({ reference: '339' }) });
    const r = await t.call(ACCEPT);
    assert.equal(r.status, 200);
    assert.deepEqual(r.body.filed, { as: 'photo', id: 901 });
    const put = t.s3Calls[1].input;
    assert.match(put.Key, /^container-photos\/[0-9a-f-]{36}\/door\.jpg$/);
    const ins = t.db.wrote(/^INSERT INTO container_photos/)[0];
    assert.match(ins.sql, /\(container_kind, container_number, draft_container_id, container_name, filename, s3_key, content_type, file_size, preset, description, uploaded_by_email, forwarder_upload_id\)/);
    // The number it has NOW (339), not the one it was sent for (338).
    assert.deepEqual(ins.params, ['booked', '339', null, null, 'door.jpg', put.Key, 'image/jpeg', JPG.length, 'Proof of loading', 'Left door', 'mei@fwd.example', 70]);
    assert.deepEqual(t.extracted, []);
    assert.deepEqual(t.audits.map(a => [a.entityType, a.action]), [['container_photo', 'create'], ['forwarder_upload', 'accept']]);
    // The number it was sent for stays in the audit.
    assert.equal(t.audits[1].after.containerRefWhenSent, '338');
});

test('accept a loading photo: another preset can be named, and its description is the preset when the forwarder wrote no note', async () => {
    const photo = UPLOAD({ kind: 'loading_photo', filename: 'door.jpg', content_type: 'image/jpeg', file_size: JPG.length });
    const t = build({ row: photo, object: { bytes: JPG } });
    await t.call(ACCEPT, { body: { preset: '  Seal number  ' } });
    assert.deepEqual(t.db.wrote(/^INSERT INTO container_photos/)[0].params.slice(8, 10), ['Seal number', 'Seal number']);
});

test('accept a bill of lading: kept with the container\'s forwarder documents', async () => {
    const bl = UPLOAD({ kind: 'bill_of_lading', filename: 'B/L 339.pdf' });
    const t = build({ row: bl });
    const r = await t.call(ACCEPT);
    assert.equal(r.status, 200);
    assert.equal(r.body.filed.as, 'document');
    assert.equal(r.body.filed.id, 902);
    const put = t.s3Calls[1].input;
    assert.match(put.Key, /^forwarder-documents\/[0-9a-f-]{36}\/B_L_339\.pdf$/);
    const ins = t.db.wrote(/^INSERT INTO shipment_forwarder_documents/)[0];
    assert.match(ins.sql, /\(shipment_id, shipment_reference, forwarder_id, forwarder_name, kind, filename, s3_key, public_url, content_type, file_size, forwarder_upload_id, uploaded_by_email, accepted_by_email, reference\)/);
    // The last one is a customs file's MRN, confirmed at its approval: a bill of lading has none.
    assert.deepEqual(ins.params, [1214, '339', 4, 'test2forwarder', 'bill_of_lading', 'B/L 339.pdf', put.Key, `https://po.example/${put.Key}`, 'application/pdf', PDF.length, 70, 'mei@fwd.example', 'ops@us.com', null]);
    // Never the B/L number on the shipment: that drives a payment flag.
    assert.equal(sqlOf(t).some(s => /bl_number/.test(s)), false);
});

// ── send back ────────────────────────────────────────────────────────────

test('send back: needs a note the forwarder can read', async () => {
    for (const note of [undefined, '', ' no ', 'x'.repeat(501)]) {
        const t = build();
        const r = await t.call(REJECT, { body: { note } });
        assert.equal(r.status, 400);
        assert.equal(r.body.code, 'NOTE_REQUIRED');
        assert.equal(t.db.asked.length, 0);
    }
});

test('send back: the note goes on the upload, with who decided; nothing is copied or filed', async () => {
    const t = build();
    const r = await t.call(REJECT, { body: { note: '  It is for another container.  ' } });
    assert.equal(r.status, 200);
    assert.deepEqual([r.body.upload.state, r.body.upload.decidedNote, r.body.upload.decidedBy], ['rejected', 'It is for another container.', 'ops@us.com']);
    const w = t.db.wrote(/SET review_status = 'rejected'/)[0];
    assert.deepEqual(w.params, ['It is for another container.', 'ops@us.com', 70]);
    assert.match(w.sql, /WHERE id = \? AND upload_status = 'sent' AND review_status = 'open'$/);
    assert.deepEqual(t.s3Calls, []);
    assert.deepEqual(t.audits.map(a => [a.entityType, a.entityId, a.action, a.after.note]), [['forwarder_upload', 70, 'reject', 'It is for another container.']]);
});

test('send back: one whose container is no longer its forwarder\'s can still be dismissed; one decided or withdrawn cannot', async () => {
    const stray = build({ row: UPLOAD({ theirs: 0 }), shipment: SHIPMENT({ forwarder_id: 3 }) });
    assert.equal((await stray.call(REJECT, { body: { note: 'No longer yours' } })).status, 200);
    assert.equal(stray.db.wrote(/FROM shipments WHERE id = \? FOR UPDATE/).length, 0);
    for (const [row, code] of [[UPLOAD({ review_status: 'received' }), 'ALREADY_DECIDED'], [UPLOAD({ upload_status: 'withdrawn' }), 'WITHDRAWN']]) {
        const t = build({ row });
        assert.deepEqual(await t.call(REJECT, { body: { note: 'Wrong file' } }), { status: 409, body: refusal(code, ['reload']) });
        assert.equal(t.db.wrote(/SET review_status/).length, 0);
    }
});

// ── the file, and a filed bill of lading ─────────────────────────────────

test('file: a five-minute link to the forwarder\'s own file in the portal\'s bucket', async () => {
    const t = build();
    const r = await t.call(FILE);
    assert.deepEqual(r, { status: 200, body: { url: `https://signed.example/${FINAL_KEY}`, filename: 'invoice 339.pdf', contentType: 'application/pdf', expiresIn: 300 } });
    assert.deepEqual([t.signedFor[0].Bucket, t.signedFor[0].Key, t.signedFor[0].ResponseContentType], ['portal-bucket', FINAL_KEY, 'application/pdf']);
    for (const row of [UPLOAD({ upload_status: 'draft', final_key: null }), null]) {
        assert.equal((await build({ row }).call(FILE)).status, 404);
    }
});

test('a filed bill of lading is removed by any admin or standard user; a customs entry by an admin or whoever accepted it', async () => {
    const doc = { id: 902, shipment_id: 1214, kind: 'bill_of_lading', filename: 'bl.pdf', accepted_by_email: 'kim@us.com', deleted_at: null };
    const entry = { ...doc, kind: 'customs_entry', filename: 'entry.pdf' };
    let t = build({ documents: [doc], userType: 'admin' });
    let r = await t.call(DELETE_DOC, { params: { id: '902' } });
    assert.deepEqual(r, { status: 200, body: { ok: true, id: 902 } });
    assert.deepEqual(t.db.wrote(/^UPDATE shipment_forwarder_documents SET deleted_at/)[0].params, ['ops@us.com', 902]);
    assert.deepEqual(t.audits.map(a => [a.entityType, a.entityId, a.action]), [['shipment_forwarder_document', 902, 'delete']]);

    // A bill of lading a colleague accepted.
    t = build({ documents: [doc] });
    assert.equal((await t.call(DELETE_DOC, { params: { id: '902' } })).status, 200);

    t = build({ documents: [doc], userType: 'accountant' });
    r = await t.call(DELETE_DOC, { params: { id: '902' } });
    assert.deepEqual([r.status, r.body.code], [403, 'CANNOT_DECIDE']);
    assert.equal(t.db.wrote(/^UPDATE shipment_forwarder_documents/).length, 0);

    t = build({ documents: [{ ...entry, accepted_by_email: 'ops@us.com' }] });
    assert.equal((await t.call(DELETE_DOC, { params: { id: '902' } })).status, 200);

    t = build({ documents: [entry] });
    r = await t.call(DELETE_DOC, { params: { id: '902' } });
    assert.deepEqual([r.status, r.body.code], [409, 'NOT_YOURS_TO_REMOVE']);
    assert.equal(t.db.wrote(/^UPDATE shipment_forwarder_documents/).length, 0);

    t = build({ documents: [{ ...doc, deleted_at: new Date() }], userType: 'admin' });
    assert.equal((await t.call(DELETE_DOC, { params: { id: '902' } })).status, 404);
});

test('the same goes for what our team added: a bill of lading by anyone who may decide, any other by an admin or whoever added it', async () => {
    const added = (kind, by) => ({ id: 903, shipment_id: 1214, kind, filename: 'paper.pdf', forwarder_upload_id: null, uploaded_by_email: by, accepted_by_email: by, deleted_at: null });
    const remove = async (row, userType) => {
        const t = build({ documents: [row], ...(userType ? { userType } : {}) });
        const r = await t.call(DELETE_DOC, { params: { id: '903' } });
        return [r.status, r.body.code ?? null, t.db.wrote(/^UPDATE shipment_forwarder_documents/).length];
    };
    assert.deepEqual(await remove(added('bill_of_lading', 'kim@us.com')), [200, null, 1]);
    assert.deepEqual(await remove(added('bill_of_lading', 'kim@us.com'), 'accountant'), [403, 'CANNOT_DECIDE', 0]);
    for (const kind of ['customs_draft', 'customs_entry', 'other']) {
        assert.deepEqual(await remove(added(kind, 'kim@us.com')), [409, 'NOT_YOURS_TO_REMOVE', 0], kind);
        assert.deepEqual(await remove(added(kind, 'ops@us.com')), [200, null, 1], kind);
        assert.deepEqual(await remove(added(kind, 'kim@us.com'), 'admin'), [200, null, 1], kind);
    }
});

test('where the portal\'s table is not on this server, a decision says so', async () => {
    const t = build({ rules: [[/FROM `jportal`\.forwarder_uploads u/, () => err(1146)]] });
    const r = await t.call(ACCEPT);
    assert.deepEqual([r.status, r.body.code], [503, 'PORTAL_UNAVAILABLE']);
});

// ── the customs entry itself (2026-11-24), and its MRN (2026-12-02) ──────
//
// Nobody types the MRN with the file any more: the check reads it off the
// document, and whoever approves the file confirms or corrects it (`reference`
// on the accept). An entry sent while the portal still asked has it in its note.

const MRN = '26GB1A2B3C4D5E6F7G';
const OTHER_MRN = '26GB9Z8Y7X6W5V4U3T';
// As the portal sends one now: no note.
const ENTRY = (over = {}) => UPLOAD({
    id: 71, forwarder_id: 3, forwarder_name: 'DCG', kind: 'customs_entry', filename: 'entry.pdf', note: null,
    does_freight: 0, does_delivery: 0, does_customs: 1, ...over,
});

test('accept a customs entry: kept with the forwarder documents as its own kind, under the MRN the approval confirmed, and no draft is needed first', async () => {
    const t = build({ shipment: CUSTOMS_SHIPMENT(), row: ENTRY() });
    const r = await t.call(ACCEPT, { body: { kind: 'customs_entry', reference: ' 26gb1a2b-3c4d5e6f7g ' } });
    assert.equal(r.status, 200);
    assert.deepEqual(r.body.filed.as, 'document');
    const [insert] = t.db.wrote(/^INSERT INTO shipment_forwarder_documents/);
    assert.match(insert.sql, /accepted_by_email, reference\)/);
    assert.deepEqual(insert.params.slice(0, 6), [1214, '339', 3, 'DCG', 'customs_entry', 'entry.pdf']);
    assert.equal(insert.params.at(-1), MRN, 'the MRN is kept in its one form');
    assert.match(insert.params[6], /^forwarder-documents\/[0-9a-f-]{36}\/entry\.pdf$/);
    const audit = t.audits.find(a => a.entityType === 'shipment_forwarder_document');
    assert.equal(audit.after.kind, 'customs_entry');
    assert.equal(audit.after.reference, MRN);
});

test('accept a customs entry sent when the portal still asked for its MRN: the one typed stands unless the approval corrects it', async () => {
    // An approval that says nothing of it (a ShipLine from before 2026-12-02) keeps the one the forwarder typed.
    const old = build({ shipment: CUSTOMS_SHIPMENT(), row: ENTRY({ note: ' 26gb1a2b3c4d5e6f7g ' }) });
    assert.equal((await old.call(ACCEPT, { body: { kind: 'customs_entry' } })).status, 200);
    assert.equal(old.db.wrote(/^INSERT INTO shipment_forwarder_documents/)[0].params.at(-1), MRN);
    // What the person approving confirmed wins over what was typed.
    const amended = build({ shipment: CUSTOMS_SHIPMENT(), row: ENTRY({ note: MRN }) });
    assert.equal((await amended.call(ACCEPT, { body: { kind: 'customs_entry', reference: OTHER_MRN } })).status, 200);
    assert.equal(amended.db.wrote(/^INSERT INTO shipment_forwarder_documents/)[0].params.at(-1), OTHER_MRN);
});

test('accept a customs draft: its MRN is kept when the approval confirms one, and none is owed', async () => {
    for (const body of [{ kind: 'customs_draft' }, { kind: 'customs_draft', reference: '' }, { kind: 'customs_draft', reference: null }]) {
        const t = build({ shipment: CUSTOMS_SHIPMENT(), row: DRAFT({ note: 'Please check box 33' }) });
        assert.equal((await t.call(ACCEPT, { body })).status, 200, JSON.stringify(body));
        assert.equal(t.db.wrote(/^INSERT INTO shipment_forwarder_documents/)[0].params.at(-1), null);
        assert.ok(!('reference' in t.audits.find(a => a.entityType === 'shipment_forwarder_document').after));
    }
    const t = build({ shipment: CUSTOMS_SHIPMENT(), row: DRAFT() });
    assert.equal((await t.call(ACCEPT, { body: { kind: 'customs_draft', reference: MRN } })).status, 200);
    assert.equal(t.db.wrote(/^INSERT INTO shipment_forwarder_documents/)[0].params.at(-1), MRN);
    // A bill of lading never keeps one, whatever is sent.
    const bl = build({ row: UPLOAD({ kind: 'bill_of_lading', filename: 'bl.pdf' }) });
    assert.equal((await bl.call(ACCEPT, { body: { reference: MRN } })).status, 200);
    assert.equal(bl.db.wrote(/^INSERT INTO shipment_forwarder_documents/)[0].params.at(-1), null);
});

test('a customs entry approved with no MRN, or with something that is not one, is refused before anything is copied', async () => {
    const cases = [
        [{}, 'MRN_REQUIRED'], [{ reference: '' }, 'MRN_REQUIRED'], [{ reference: null }, 'MRN_REQUIRED'], [{ reference: '   ' }, 'MRN_REQUIRED'],
        [{ reference: 'see attached' }, 'BAD_MRN'], [{ reference: '26GB1A2B3C4D5E6F7' }, 'BAD_MRN'],
    ];
    for (const [extra, code] of cases) {
        // A note that is not an MRN is only a note.
        for (const note of [null, 'see attached']) {
            const t = build({ shipment: CUSTOMS_SHIPMENT(), row: ENTRY({ note }) });
            const r = await t.call(ACCEPT, { body: { kind: 'customs_entry', ...extra } });
            assert.deepEqual(r, { status: 400, body: { error: UPLOAD_REFUSAL_TEXT[code], code, field: 'reference' } }, `${JSON.stringify(extra)} ${note}`);
            assert.equal(t.db.wrote(/^INSERT INTO shipment_forwarder_documents|SET filed_key/).length, 0);
            assert.deepEqual(t.s3Calls, []);
        }
    }
    // A draft with something that is not an MRN is refused too; an entry cleared of the one that was typed is owed one.
    const draft = build({ shipment: CUSTOMS_SHIPMENT(), row: DRAFT() });
    assert.deepEqual([(await draft.call(ACCEPT, { body: { kind: 'customs_draft', reference: 'TBC' } })).body.code, draft.s3Calls.length], ['BAD_MRN', 0]);
    const cleared = build({ shipment: CUSTOMS_SHIPMENT(), row: ENTRY({ note: MRN }) });
    assert.equal((await cleared.call(ACCEPT, { body: { kind: 'customs_entry', reference: '' } })).body.code, 'MRN_REQUIRED');
    // It can still be sent back, by a page that names its kind.
    const t = build({ shipment: CUSTOMS_SHIPMENT(), row: ENTRY() });
    const r = await t.call(REJECT, { body: { note: 'The entry is for another container', kind: 'customs_entry' } });
    assert.equal(r.status, 200);
});

test('an upload says the MRN confirmed at its approval; until then, the one its forwarder typed when the portal asked', async () => {
    const said = async (row) => (await build({ shipment: CUSTOMS_SHIPMENT(), row }).call(REJECT, { body: { note: 'Wrong container', kind: row.kind } })).body.upload;
    assert.deepEqual([(await said(ENTRY())).reference, (await said(ENTRY())).note], [null, null]);
    assert.deepEqual([(await said(ENTRY({ note: 'see attached' }))).reference, (await said(ENTRY({ note: 'see attached' }))).note], [null, 'see attached']);
    assert.deepEqual([(await said(ENTRY({ note: ' 26gb1a2b3c4d5e6f7g ' }))).reference, (await said(ENTRY({ note: MRN }))).note], [MRN, null]);
    assert.equal((await said(ENTRY({ note: MRN, filed_reference: OTHER_MRN }))).reference, OTHER_MRN, 'the confirmed one wins');
    assert.equal((await said(DRAFT({ filed_reference: MRN }))).reference, MRN, 'a draft’s too');
    assert.equal((await said(UPLOAD({ kind: 'bill_of_lading', filed_reference: 'X' }))).reference, null);
});

test('a customs entry is decided only by a ShipLine that names its kind', async () => {
    for (const body of [{}, { kind: 'customs_draft' }]) {
        const t = build({ shipment: CUSTOMS_SHIPMENT(), row: ENTRY() });
        assert.deepEqual(await t.call(ACCEPT, { body }), { status: 409, body: refusal('CLIENT_TOO_OLD', ['reload']) });
        assert.deepEqual(await t.call(REJECT, { body: { note: 'Wrong container', ...body } }), { status: 409, body: refusal('CLIENT_TOO_OLD', ['reload']) });
    }
});

// ── a document our team file for a forwarder (2026-11-30) ────────────────

const ADD = 'POST /api/v1/shipments/:id(\\d+)/forwarder-documents';
const ADD_URL = 'POST /api/v1/forwarder-documents/upload-url';
const STAGED = 'forwarder-documents/3f2c9a40-1b7d-4c1e-9f51-0a2b3c4d5e6f/scan.pdf';
const MB = 1024 * 1024;
const padded = (bytes, length) => Buffer.concat([bytes, Buffer.alloc(length - bytes.length)]);

function buildAdd({ shipments = [{ id: 1214, reference: '339' }], forwarder = [{ id: 3, name: 'DCG' }], dupes = [], afterLock = null, ...over } = {}) {
    const t = build({
        documents: [{ id: 902, shipment_id: 1214, forwarder_id: 3, forwarder_name: 'DCG', kind: 'bill_of_lading', reference: null, filename: 'bl.pdf', public_url: 'https://po.example/x', content_type: 'application/pdf', file_size: PDF.length, forwarder_upload_id: null, uploaded_by_email: 'ops@us.com', accepted_by_email: 'ops@us.com', deleted_at: null, created_at_iso: '2026-11-30T13:00:00Z' }],
        rules: [
            [/^SELECT id, reference FROM shipments WHERE id = \? AND deleted_at IS NULL AND merged_into_id IS NULL( FOR UPDATE)?$/, () => [shipments]],
            [/^SELECT id, name FROM forwarders WHERE id = \? AND deleted_at IS NULL$/, () => [forwarder]],
            [/^SELECT id FROM shipment_forwarder_documents WHERE shipment_id = \? AND deleted_at IS NULL AND kind = \? AND filename = \? AND file_size = \? LIMIT 1$/,
                () => [(afterLock && t.db.asked.some(a => a.sql === 'BEGIN') ? afterLock : dupes).map(id => ({ id }))]],
        ],
        ...over,
    });
    return { ...t, add: (body, req = {}) => t.call(ADD, { params: { id: '1214' }, body, ...req }) };
}
const BL = (over = {}) => ({ kind: 'bill_of_lading', forwarderId: 3, filename: ' B/L 339.pdf ', dataBase64: PDF.toString('base64'), ...over });
const wroteNothing = (t) => {
    assert.equal(t.db.wrote(/^INSERT INTO/).length, 0);
    assert.equal(t.s3Calls.filter(c => c.kind === 'PutObjectCommand').length, 0);
    assert.deepEqual(t.audits, []);
};

test('add: a role that may not decide is refused before anything is read', async () => {
    for (const [route, body] of [[ADD, BL()], [ADD_URL, { filename: 'a.pdf', contentType: 'application/pdf' }]]) {
        const t = buildAdd({ userType: 'accountant' });
        const r = await t.call(route, { params: { id: '1214' }, body });
        assert.deepEqual([r.status, r.body.code], [403, 'CANNOT_DECIDE'], route);
        assert.equal(t.db.asked.length, 0);
        assert.deepEqual([t.s3Calls, t.signedFor], [[], []]);
    }
});

test('add a bill of lading: put in the forwarder documents\' folder and filed under the forwarder, with no portal upload behind it', async () => {
    const t = buildAdd();
    const r = await t.add(BL({ dataBase64: `data:application/pdf;base64,${PDF.toString('base64')}` }));
    assert.equal(r.status, 201);
    assert.deepEqual([r.body.document.id, r.body.document.source, r.body.document.forwarderName, r.body.document.canRemove], [902, 'staff', 'DCG', true]);
    assert.deepEqual(t.s3Calls.map(c => c.kind), ['PutObjectCommand']);
    const put = t.s3Calls[0].input;
    assert.deepEqual([put.Bucket, put.ContentType, put.ContentDisposition], ['po-bucket', 'application/pdf', 'inline; filename="B_L_339.pdf"']);
    assert.match(put.Key, /^forwarder-documents\/[0-9a-f-]{36}\/B_L_339\.pdf$/);
    assert.match(put.Key, UUID_KEY);
    assert.ok(put.Body.equals(PDF));
    const [ins] = t.db.wrote(/^INSERT INTO shipment_forwarder_documents/);
    assert.match(ins.sql, /\(shipment_id, shipment_reference, forwarder_id, forwarder_name, kind, reference, filename, s3_key, public_url, content_type, file_size, forwarder_upload_id, uploaded_by_email, accepted_by_email, review_status\) VALUES \(\?, \?, \?, \?, \?, \?, \?, \?, \?, \?, \?, NULL, \?, \?, \?\)$/);
    // The last one says whether it is a step of the customs entry: a bill of lading is not, it is filed.
    assert.deepEqual(ins.params, [1214, '339', 3, 'DCG', 'bill_of_lading', null, 'B/L 339.pdf', put.Key, `https://po.example/${put.Key}`, 'application/pdf', PDF.length, 'ops@us.com', 'ops@us.com', null]);
    assert.deepEqual(t.audits, [{
        entityType: 'shipment_forwarder_document', entityId: 902, action: 'create', before: null,
        after: { shipmentId: 1214, forwarderId: 3, kind: 'bill_of_lading', filename: 'B/L 339.pdf', fileSize: PDF.length, source: 'staff' },
        userEmail: 'ops@us.com',
    }]);
    // The portal's tables are not touched: nobody sent this there.
    assert.equal(t.db.wrote(/jportal/).length, 0);
});

test('add: the container is locked first, then asked for a duplicate again, and the file is put before that', async () => {
    const t = buildAdd();
    await t.add(BL());
    const sql = sqlOf(t);
    const begin = sql.indexOf('BEGIN');
    assert.match(sql[begin + 1], /^SELECT id, reference FROM shipments .* FOR UPDATE$/);
    assert.ok(sql.slice(begin).some(s => /^SELECT id FROM shipment_forwarder_documents/.test(s)));
    assert.ok(sql.slice(begin).indexOf('COMMIT') > 0);
    // Filed by someone else between the first look and the lock: refused, nothing filed.
    const raced = buildAdd({ afterLock: [55] });
    const r = await raced.add(BL());
    assert.deepEqual(r, { status: 409, body: refusal('DUPLICATE_DOCUMENT', [], { existingId: 55 }) });
    assert.equal(raced.db.wrote(/^INSERT INTO/).length, 0);
    assert.equal(sqlOf(raced).at(-1), 'ROLLBACK');
});

test('add a customs paper: no MRN is asked for (it is confirmed at its approval); one sent all the same is kept in its one form', async () => {
    // 2026-12-02: the check reads the MRN off the document, and whoever approves the paper confirms it.
    for (const kind of ['customs_entry', 'customs_draft']) {
        for (const reference of [undefined, null, '', '  ']) {
            const none = buildAdd();
            assert.equal((await none.add(BL({ kind, reference }))).status, 201, `${kind} ${String(reference)}`);
            assert.equal(none.db.wrote(/^INSERT INTO shipment_forwarder_documents/)[0].params[5], null);
            assert.ok(!('reference' in none.audits[0].after));
        }
        const t = buildAdd();
        assert.equal((await t.add(BL({ kind, reference: ' 26gb1a2b-3c4d5e6f7g ' }))).status, 201, kind);
        assert.equal(t.db.wrote(/^INSERT INTO shipment_forwarder_documents/)[0].params[5], MRN);
        assert.equal(t.audits[0].after.reference, MRN);
        for (const reference of ['see attached', '26GB1A2B3C4D5E6F7', 26]) {
            const no = buildAdd();
            const r = await no.add(BL({ kind, reference }));
            assert.deepEqual([r.status, r.body.code, r.body.field], [400, 'BAD_MRN', 'reference'], `${kind} ${String(reference)}`);
            wroteNothing(no);
        }
    }
    // No other kind keeps a reference, whatever is sent.
    for (const kind of ['bill_of_lading', 'other']) {
        const other = buildAdd();
        assert.equal((await other.add(BL({ kind, reference: 'anything' }))).status, 201, kind);
        const [ins] = other.db.wrote(/^INSERT INTO shipment_forwarder_documents/);
        assert.deepEqual([ins.params[4], ins.params[5]], [kind, null]);
        assert.ok(!('reference' in other.audits[0].after));
    }
});

test('add: what is missing or wrong is refused with the field, and nothing is put or filed', async () => {
    const cases = [
        [BL({ kind: 'invoice' }), 400, 'BAD_FIELD', 'kind'],
        [BL({ kind: 'loading_photo' }), 400, 'BAD_FIELD', 'kind'],
        [BL({ kind: undefined }), 400, 'BAD_FIELD', 'kind'],
        [BL({ kind: 'constructor' }), 400, 'BAD_FIELD', 'kind'],
        [BL({ filename: '  ' }), 400, 'BAD_FIELD', 'filename'],
        [BL({ forwarderId: null }), 400, 'BAD_FIELD', 'forwarderId'],
        [BL({ forwarderId: 'DCG' }), 400, 'BAD_FIELD', 'forwarderId'],
        [BL({ dataBase64: undefined }), 400, 'BAD_FIELD', 'dataBase64'],
        [BL({ dataBase64: undefined, s3Key: 'shipment-payments/3f2c9a40-1b7d-4c1e-9f51-0a2b3c4d5e6f/a.pdf' }), 400, 'BAD_FIELD', 'dataBase64'],
        [BL({ dataBase64: undefined, s3Key: 'forwarder-documents/3f2c9a40-1b7d-4c1e-9f51-0a2b3c4d5e6f/../a.pdf' }), 400, 'BAD_FIELD', 'dataBase64'],
        [BL({ dataBase64: Buffer.from('PK zip').toString('base64') }), 400, 'FILE_NOT_ITS_TYPE', undefined],
        [BL({ dataBase64: padded(PDF, 4 * MB + 1).toString('base64') }), 413, 'FILE_TOO_LARGE', undefined],
    ];
    for (const [body, status, code, field] of cases) {
        const t = buildAdd();
        const r = await t.add(body);
        assert.deepEqual([r.status, r.body.code, r.body.field], [status, code, field], `${code} ${field}`);
        wroteNothing(t);
    }
    // 4 MB exactly is taken in the request.
    assert.equal((await buildAdd().add(BL({ dataBase64: padded(PDF, 4 * MB).toString('base64') }))).status, 201);
});

test('add: refused for a container or forwarder that is not there, and for a file already on the container', async () => {
    let t = buildAdd({ shipments: [] });
    let r = await t.add(BL());
    assert.deepEqual([r.status, r.body.code], [404, 'NO_SUCH_SHIPMENT']);
    wroteNothing(t);
    t = buildAdd({ forwarder: [] });
    r = await t.add(BL());
    assert.deepEqual(r, { status: 409, body: refusal('NO_SUCH_FORWARDER', ['reload']) });
    wroteNothing(t);
    t = buildAdd({ dupes: [44] });
    r = await t.add(BL());
    assert.deepEqual(r, { status: 409, body: refusal('DUPLICATE_DOCUMENT', [], { existingId: 44 }) });
    wroteNothing(t);
    assert.deepEqual(t.db.wrote(/^SELECT id FROM shipment_forwarder_documents/)[0].params, [1214, 'bill_of_lading', 'B/L 339.pdf', PDF.length]);
});

test('add a bigger file: a signed address in the same folder for one type, then filed from there with no second copy', async () => {
    const signed = buildAdd();
    const r = await signed.call(ADD_URL, { body: { filename: 'B/L scan.pdf', contentType: 'application/pdf' } });
    assert.equal(r.status, 201);
    assert.match(r.body.s3Key, /^forwarder-documents\/[0-9a-f-]{36}\/B_L_scan\.pdf$/);
    assert.deepEqual([r.body.uploadUrl, r.body.uploadHeaders, r.body.maxBytes], [`https://signed.example/${r.body.s3Key}`, { 'Content-Type': 'application/pdf' }, 15 * MB]);
    assert.deepEqual(signed.signedFor, [{ Bucket: 'po-bucket', Key: r.body.s3Key, ContentType: 'application/pdf' }]);
    for (const [body, field] of [[{ filename: '', contentType: 'application/pdf' }, 'filename'], [{ filename: 'a.zip', contentType: 'application/zip' }, 'contentType'], [{ filename: 'a.pdf' }, 'contentType']]) {
        const bad = buildAdd();
        const no = await bad.call(ADD_URL, { body });
        assert.deepEqual([no.status, no.body.code, no.body.field, bad.signedFor.length], [400, 'BAD_FIELD', field, 0]);
    }

    const bytes = padded(PDF, 5 * MB);
    const t = buildAdd({ object: { bytes, type: 'application/pdf' } });
    assert.equal((await t.add(BL({ dataBase64: undefined, s3Key: STAGED }))).status, 201);
    assert.deepEqual(t.s3Calls.map(c => [c.kind, c.input.Bucket, c.input.Key]), [['GetObjectCommand', 'po-bucket', STAGED]]);
    const [ins] = t.db.wrote(/^INSERT INTO shipment_forwarder_documents/);
    assert.deepEqual(ins.params.slice(7, 11), [STAGED, `https://po.example/${STAGED}`, 'application/pdf', 5 * MB]);
});

test('add a bigger file: refused when it never arrived, is over 15 MB, or is not the type it is stored as', async () => {
    const staged = BL({ dataBase64: undefined, s3Key: STAGED });
    for (const [object, status, code] of [
        [null, 409, 'NOT_UPLOADED'],
        [{ bytes: PDF, length: 15 * MB + 1, type: 'application/pdf' }, 413, 'FILE_TOO_LARGE'],
        [{ bytes: JPG, type: 'application/pdf' }, 400, 'FILE_NOT_ITS_TYPE'],
        [{ bytes: Buffer.from('PK zip'), type: 'application/pdf' }, 400, 'FILE_NOT_ITS_TYPE'],
    ]) {
        const t = buildAdd({ object });
        const r = await t.add(staged);
        assert.deepEqual([r.status, r.body.code], [status, code]);
        wroteNothing(t);
    }
    // A fault of ours is not "never arrived".
    const t = buildAdd({ object: { error: Object.assign(new Error('SlowDown'), { name: 'SlowDown' }) } });
    assert.equal((await t.add(staged)).status, 500);
});

// ── a customs paper our team added goes through the entry's two steps (2026-12-01) ──

const APPROVE_DOC = 'POST /api/v1/forwarder-documents/:id(\\d+)/approve';
const RETURN_DOC = 'POST /api/v1/forwarder-documents/:id(\\d+)/return';
const PAPER = (over = {}) => ({
    id: 902, shipment_id: 1214, forwarder_id: 3, forwarder_name: 'DCG', kind: 'customs_draft', reference: null, filename: 'cds draft.pdf', public_url: 'https://po.example/x',
    content_type: 'application/pdf', file_size: PDF.length, forwarder_upload_id: null, uploaded_by_email: 'ops@us.com', accepted_by_email: 'ops@us.com', deleted_at: null,
    created_at_iso: '2026-12-01T13:00:00Z', review_status: 'open', decided_note: null, decided_by_email: null, decided_at_iso: null, ...over,
});
// The paper as it stands; the answer's own write changes it, so the read after it sees that.
function buildPaper(paper = PAPER(), over = {}) {
    const now = paper ? { ...paper } : null;
    const t = build({
        rules: [
            [/FROM shipment_forwarder_documents d WHERE d\.id = \?/, () => [now ? [{ ...now }] : []]],
            [/^UPDATE shipment_forwarder_documents SET review_status = \?/, (p) => { Object.assign(now, { review_status: p[0], decided_note: p[1], decided_by_email: p[2], reference: p[3], decided_at_iso: '2026-12-01T14:00:00Z' }); return [{ affectedRows: 1 }]; }],
        ],
        ...over,
    });
    return { ...t, answer: (route, body, req = {}) => t.call(route, { params: { id: '902' }, body, ...req }) };
}

test('add a customs draft or entry: it is a step that waits for our answer; any other paper is filed', async () => {
    for (const [kind, extra, review] of [['customs_draft', {}, 'open'], ['customs_entry', {}, 'open'], ['other', {}, null], ['bill_of_lading', {}, null]]) {
        const t = buildAdd();
        assert.equal((await t.add(BL({ kind, ...extra }))).status, 201, kind);
        assert.equal(t.db.wrote(/^INSERT INTO shipment_forwarder_documents/)[0].params.at(-1), review, kind);
        assert.equal(t.audits[0].after.review, review ?? undefined, kind);
    }
});

test('a paper our team added says where it stands as a step; nothing else does', async () => {
    const waiting = await buildPaper().answer(APPROVE_DOC, {});
    assert.deepEqual([waiting.status, waiting.body.ok, waiting.body.document.review, waiting.body.document.decidedBy, waiting.body.document.decidedNote, waiting.body.emailed], [200, true, 'approved', 'ops@us.com', null, null]);
    // One accepted from the portal, another kind, and one from before papers were steps are not steps.
    for (const paper of [PAPER({ forwarder_upload_id: 70 }), PAPER({ kind: 'bill_of_lading' }), PAPER({ review_status: null }), PAPER({ review_status: undefined })]) {
        const t = buildPaper(paper);
        const r = await t.answer(APPROVE_DOC, {});
        assert.deepEqual([r.status, r.body.code], [409, 'NOT_A_STEP']);
        assert.equal(t.db.wrote(/^UPDATE shipment_forwarder_documents SET review_status/).length, 0);
        assert.deepEqual(t.audits, []);
    }
});

test('approve an added paper: under the row’s lock, with our words when we wrote some, and it is answered once', async () => {
    const t = buildPaper(PAPER({ kind: 'customs_entry', reference: MRN }));
    const r = await t.answer(APPROVE_DOC, { note: '  Thank you  ' });
    assert.equal(r.status, 200);
    assert.deepEqual([r.body.document.review, r.body.document.decidedNote, r.body.document.decidedAt], ['approved', 'Thank you', '2026-12-01T14:00:00Z']);
    const sql = sqlOf(t);
    assert.match(sql[sql.indexOf('BEGIN') + 1], /FROM shipment_forwarder_documents d WHERE d\.id = \? FOR UPDATE$/);
    const [write] = t.db.wrote(/^UPDATE shipment_forwarder_documents SET review_status/);
    assert.match(write.sql, /WHERE id = \? AND review_status = 'open' AND deleted_at IS NULL$/);
    // An approval that says nothing of the MRN (a ShipLine from before 2026-12-02) keeps the one the paper was added with.
    assert.deepEqual(write.params, ['approved', 'Thank you', 'ops@us.com', MRN, 902]);
    assert.deepEqual(t.audits, [{
        entityType: 'shipment_forwarder_document', entityId: 902, action: 'approve', before: { review: 'open' },
        after: { review: 'approved', kind: 'customs_entry', shipmentId: 1214, forwarderId: 3, note: 'Thank you', reference: MRN }, userEmail: 'ops@us.com',
    }]);
    // The portal's own tables are not touched: this paper has no upload there.
    assert.equal(t.db.wrote(/jportal/).length, 0);
    // Asked again: it was answered.
    const again = await t.answer(APPROVE_DOC, {});
    assert.deepEqual([again.status, again.body.code], [409, 'ALREADY_DECIDED']);
    assert.deepEqual((await t.answer(RETURN_DOC, { note: 'Wrong origin' })).body.code, 'ALREADY_DECIDED');
});

test('return an added paper: a draft is declined, an entry sent back for changes, and the reason is required', async () => {
    const t = buildPaper();
    const r = await t.answer(RETURN_DOC, { note: 'Item 3: commodity code 3926909790' });
    assert.deepEqual([r.status, r.body.document.review, r.body.document.decidedNote], [200, 'returned', 'Item 3: commodity code 3926909790']);
    // A paper sent back keeps the MRN it had (none here), whatever the call sends.
    assert.deepEqual(t.db.wrote(/^UPDATE shipment_forwarder_documents SET review_status/)[0].params, ['returned', 'Item 3: commodity code 3926909790', 'ops@us.com', null, 902]);
    assert.equal(t.audits[0].action, 'return');
    const kept = buildPaper(PAPER({ kind: 'customs_entry', reference: MRN }));
    await kept.answer(RETURN_DOC, { note: 'Item 3: commodity code 3926909790', reference: OTHER_MRN });
    assert.equal(kept.db.wrote(/^UPDATE shipment_forwarder_documents SET review_status/)[0].params[3], MRN);
    for (const note of [undefined, '', '  ', 'no']) {
        const no = buildPaper();
        const refused = await no.answer(RETURN_DOC, { note });
        assert.deepEqual([refused.status, refused.body.code, refused.body.field], [400, 'NOTE_REQUIRED', 'note'], String(note));
        assert.equal(no.db.asked.length, 0);
    }
    const long = buildPaper();
    for (const route of [RETURN_DOC, APPROVE_DOC]) {
        const refused = await long.answer(route, { note: 'x'.repeat(501) });
        assert.deepEqual([refused.status, refused.body.code], [400, 'NOTE_TOO_LONG'], route);
    }
    assert.equal(long.db.asked.length, 0);
});

test('approve an added paper: its MRN is the one the approval confirmed; owed for the entry, not for a draft', async () => {
    const write = t => t.db.wrote(/^UPDATE shipment_forwarder_documents SET review_status/);
    // Added with none (nobody types it any more): the approval confirms what the check read.
    const entry = buildPaper(PAPER({ kind: 'customs_entry' }));
    const r = await entry.answer(APPROVE_DOC, { reference: ' 26gb1a2b-3c4d5e6f7g ' });
    assert.deepEqual([r.status, r.body.document.review, r.body.document.reference], [200, 'approved', MRN]);
    assert.equal(write(entry)[0].params[3], MRN);
    assert.deepEqual([entry.audits[0].before, entry.audits[0].after.reference], [{ review: 'open', reference: null }, MRN]);
    // One it was added with is corrected by the approval.
    const amended = buildPaper(PAPER({ kind: 'customs_entry', reference: MRN }));
    assert.equal((await amended.answer(APPROVE_DOC, { reference: OTHER_MRN })).body.document.reference, OTHER_MRN);
    assert.deepEqual([amended.audits[0].before.reference, amended.audits[0].after.reference], [MRN, OTHER_MRN]);
    // The submitted entry is owed one; anything given must be one. Nothing is written.
    for (const [paper, body, code] of [
        [PAPER({ kind: 'customs_entry' }), {}, 'MRN_REQUIRED'],
        [PAPER({ kind: 'customs_entry', reference: MRN }), { reference: '' }, 'MRN_REQUIRED'],
        [PAPER({ kind: 'customs_entry' }), { reference: 'see the file' }, 'BAD_MRN'],
        [PAPER(), { reference: 'TBC' }, 'BAD_MRN'],
    ]) {
        const no = buildPaper(paper);
        const refused = await no.answer(APPROVE_DOC, body);
        assert.deepEqual([refused.status, refused.body.code, refused.body.field], [400, code, 'reference'], `${paper.kind} ${JSON.stringify(body)}`);
        assert.equal(write(no).length, 0);
        assert.deepEqual(no.audits, []);
        assert.equal(sqlOf(no).at(-1), 'ROLLBACK');
    }
    // A draft may have none, and keeps one that is confirmed.
    const draft = buildPaper();
    assert.equal((await draft.answer(APPROVE_DOC, {})).status, 200);
    assert.equal(write(draft)[0].params[3], null);
    const lodged = buildPaper();
    assert.equal((await lodged.answer(APPROVE_DOC, { reference: MRN })).body.document.reference, MRN);
});

test('answer an added paper: only a role that may decide, only one that exists, and an email is asked for by `notify` alone', async () => {
    for (const route of [APPROVE_DOC, RETURN_DOC]) {
        const no = buildPaper(PAPER(), { userType: 'accountant' });
        const r = await no.answer(route, { note: 'Wrong origin' });
        assert.deepEqual([r.status, r.body.code], [403, 'CANNOT_DECIDE'], route);
        assert.equal(no.db.asked.length, 0);
        for (const gone of [null, PAPER({ deleted_at: '2026-12-01 13:30:00' })]) {
            const missing = await buildPaper(gone).answer(route, { note: 'Wrong origin' });
            assert.deepEqual([missing.status, missing.body.code], [404, 'NOT_FOUND'], route);
        }
    }
    // `notify`: the forwarder is to be emailed. Here the portal's address is not set, so none goes, and the answer stands.
    const t = buildPaper();
    const r = await t.answer(RETURN_DOC, { note: 'Wrong origin', notify: true });
    assert.deepEqual([r.status, r.body.document.review, r.body.emailed], [200, 'returned', { status: 'skipped', to: [], reason: 'PORTAL_URL_UNSET' }]);
});
