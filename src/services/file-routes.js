'use strict';

// ShipLine's Files page (docs/files.md): every document ShipLine and the two
// portals hold, in one list, and a link to open one.
//
//   GET /api/v1/files
//          the whole list, with the containers, POs, payments and forwarders
//          the files belong to. The page searches and groups it.
//          { generatedAt, files, containers, purchaseOrders, payments,
//            forwarders, onBoard, unavailable }
//          unavailable: what could not be read, by source. Never silent.
//   GET /api/v1/files/:source/:id/link[?part=csv][&disposition=inline|attachment][&purpose=bundle]
//          a five-minute link to a file: { url, filename, contentType,
//          expiresAt, changed }, or { text, filename, contentType } for a
//          clearance sheet, which is kept as text. Not for a QC report, a
//          packing list or a supplier's file: opening those is recorded, by
//          their own routes.
//          purpose=bundle: for a ZIP of a record's files. Always a download,
//          and gives a QC report too, recorded as qc_report_bulk_downloaded:
//          not the row its own route writes, which opens the QC sign-off.
//
// Both are for any signed-in user, as every read of these documents is. That
// audit row is all either writes. Every refusal carries `error` and `code`: ShipLine takes a
// 404 without `error` for a route that is not deployed.
//
// The rules and every query are in src/lib/files.js. Registered from orders.js;
// authed through the greedy /api/v1/{proxy+} route.

const { GetObjectCommand, HeadObjectCommand } = require('@aws-sdk/client-s3');
const { getSignedUrl } = require('@aws-sdk/s3-request-presigner');
const { recordAuditStrict } = require('../lib/audit');
const F = require('../lib/files');
const { jportalSchema } = require('../lib/jportal');
const { INLINE_TYPES, baseType, contentDisposition, viewResponseParams } = require('../lib/qc-file-types');
const { isAccessDenied, explainRefusal } = require('../lib/portal-scan');

const LINK_SECONDS = 300;
const isMissing = e => Boolean(e) && (e.name === 'NoSuchKey' || e.name === 'NotFound' || (e.$metadata && e.$metadata.httpStatusCode === 404));

class Refusal extends Error {
    constructor(status, code, error) {
        super(error);
        this.status = status;
        this.body = { error, code };
    }
}

/**
 * Runs `fn` in one read-only snapshot on `conn`: every query in it sees the
 * database as it was at the start. Ended by ROLLBACK whatever happens; a
 * connection that cannot be rolled back is destroyed, so the pool (of one)
 * never hands out a connection that may still be inside it.
 *
 * WITH CONSISTENT SNAPSHOT only means that at REPEATABLE-READ, and does not set
 * it. It is checked, not set: SET TRANSACTION would pin the RDS Proxy session.
 */
async function inSnapshot(conn, fn) {
    try {
        await conn.query('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY');
        const [rows] = await conn.query('SELECT @@transaction_isolation AS level');
        const level = rows[0] ? rows[0].level : null;
        if (level !== 'REPEATABLE-READ') {
            throw new Refusal(500, 'NO_SNAPSHOT', `The file list could not be read in one piece: the database session is ${level || 'of unknown isolation'}, not REPEATABLE-READ.`);
        }
        return await fn();
    } finally {
        try { await conn.query('ROLLBACK'); } catch { conn.destroy(); }
    }
}

/**
 * Reads everything and answers the index (buildIndex in src/lib/files.js). Must
 * run inside inSnapshot, and only ever uses `conn`: the pool has one connection,
 * so asking it for another would wait for this one for ever.
 */
async function loadIndex(conn, { loadSupplierPaymentTargets, env = process.env, now = Date.now(), log }) {
    const jp = jportalSchema(env);
    const all = async (sql) => { const [rows] = await conn.query(sql); return rows; };

    // The records first. Without any one of them links would be wrong and look
    // right, so an error here fails the request.
    const records = {};
    for (const [name, sql] of Object.entries(F.RECORD_SQL)) records[name] = await all(sql);
    const payments = {};
    for (const [name, sql] of Object.entries(F.PAYMENT_SQL)) payments[name] = await all(sql);
    payments.targets = await loadSupplierPaymentTargets(conn, payments.lines.map(l => ({ kind: l.target_kind, id: l.target_id })));

    const unavailable = [];
    const part = async (source, read, none) => {
        try {
            return await read();
        } catch (e) {
            const reason = F.sourceFailure(e);
            if (!reason) throw e;
            // The code only: an error's message can quote what it was reading.
            if (reason !== 'NOT_SET_UP') log.error('[GET /files] a source could not be read', { source, reason, errno: e.errno, code: e.code });
            unavailable.push({ source, reason });
            return none;
        }
    };

    const checks = await part('customs-checks', () => all(F.CHECKS_SQL), []);
    const photoForwarders = await part('photo-forwarders', () => all(F.photoForwarderSql(jp)), []);
    const sources = {};
    const also = {};
    for (const [source, def] of Object.entries(F.SOURCES)) {
        const got = await part(source, async () => ({ rows: await all(F.listSql(source, jp)), also: def.also ? await all(def.also) : [] }), { rows: [], also: [] });
        sources[source] = got.rows;
        also[source] = got.also;
    }
    return F.buildIndex({ records, payments, sources, also, checks, photoForwarders, unavailable, now });
}

function registerFileRoutes(app, deps) {
    const {
        withConnection, s3, poBucket, loadSupplierPaymentTargets, log,
        ready = async () => {},
        env = process.env,
        now = () => Date.now(),
        maxBytes = F.MAX_INDEX_BYTES,
    } = deps;

    const route = (label, fn) => async (req, res) => {
        res.set('Cache-Control', 'no-store');
        try {
            await ready();
            await fn(req, res);
        } catch (e) {
            if (e instanceof Refusal) {
                if (e.status >= 500) log.error(`[${label}]`, e.body.code, e.body.error);
                return res.status(e.status).json(e.body);
            }
            log.error(`[${label}]`, e);
            res.status(500).json({ error: 'An internal error occurred.', code: 'INTERNAL' });
        }
    };

    app.get('/api/v1/files', route('GET /files', async (req, res) => {
        const started = now();
        const index = await withConnection(conn => inSnapshot(conn, () => loadIndex(conn, { loadSupplierPaymentTargets, env, now: started, log })));

        // Turned into text once: weighed, logged, then sent as it is. An answer
        // over Lambda's limit would fail after this code, with nothing to see.
        const text = JSON.stringify(index);
        const bytes = Buffer.byteLength(text);
        const counts = {};
        for (const f of index.files) counts[f.source] = (counts[f.source] || 0) + 1;
        log.info('[GET /files]', { bytes, ms: now() - started, files: index.files.length, sources: counts, unavailable: index.unavailable });
        if (bytes > maxBytes) throw new Refusal(503, 'INDEX_TOO_LARGE', 'The list of files has grown too large to send in one piece.');
        // The type is set by hand: text is sent as HTML otherwise, and HTML is
        // not base64 on its way out of Lambda unless it is gzipped.
        res.status(200).type('application/json').send(text);
    }));

    app.get('/api/v1/files/:source/:id/link', route('GET /files/:source/:id/link', async (req, res) => {
        const { source } = req.params;
        const { part, disposition = 'inline', purpose } = req.query;
        if (purpose !== undefined && purpose !== 'bundle') throw new Refusal(400, 'BAD_PURPOSE', 'purpose can only be bundle.');
        const bundle = purpose === 'bundle';
        if (!F.isLinkSource(source, { bundle })) {
            throw new Refusal(400, 'BAD_SOURCE', F.isSource(source) ? 'This kind of file is opened by its own route, which records it.' : 'There is no such kind of file.');
        }
        const id = /^[1-9]\d*$/.test(req.params.id) ? Number(req.params.id) : NaN;
        if (!Number.isSafeInteger(id)) throw new Refusal(400, 'BAD_ID', 'That is not a file id.');
        if (part !== undefined && part !== 'csv') throw new Refusal(400, 'BAD_PART', 'part can only be csv.');
        if (disposition !== 'inline' && disposition !== 'attachment') throw new Refusal(400, 'BAD_DISPOSITION', 'disposition is inline or attachment.');

        let rows;
        try {
            [rows] = await withConnection(conn => conn.query(F.oneSql(source, jportalSchema(env)), [id]));
        } catch (e) {
            const reason = F.sourceFailure(e);
            if (reason !== 'NOT_SET_UP' && reason !== 'NO_ACCESS') throw e;
            throw new Refusal(503, 'SOURCE_UNAVAILABLE', 'This kind of file cannot be read on this server.');
        }
        const row = rows[0] || null;
        const target = F.targetOf(source, row, part || null, { bundle });
        if (!target) {
            if (part && F.targetOf(source, row, null, { bundle })) throw new Refusal(400, 'BAD_PART', 'This file has no CSV.');
            throw new Refusal(404, 'NOT_FOUND', 'File not found: it may have been removed, replaced or filed since the list was loaded.');
        }
        if (target.text !== undefined) {
            res.json({ text: target.text, filename: target.name, contentType: target.type });
            return;
        }

        const inPortal = target.store === 'portal';
        const Bucket = inPortal ? env.PI_UPLOADS_BUCKET : poBucket;
        if (!Bucket) throw new Refusal(500, 'NOT_CONFIGURED', `The bucket this file is in is not configured on this server (${inPortal ? 'PI_UPLOADS_BUCKET' : 'PO_DOCS_BUCKET'}).`);

        // No connection is held from here on. A link is given only to a file
        // that was just found.
        let head;
        try {
            head = await s3.send(new HeadObjectCommand({ Bucket, Key: target.key }));
        } catch (e) {
            if (isMissing(e)) throw new Refusal(410, 'GONE', 'This file is no longer stored.');
            if (inPortal && isAccessDenied(e)) {
                // The portal's virus scan has not cleared it: say which way.
                const scan = await explainRefusal(s3, Bucket, target.key);
                res.status(scan.status).json(scan.body);
                return;
            }
            log.error('[GET /files/:source/:id/link] storage check failed', { source, id, error: e.name, status: e.$metadata ? e.$metadata.httpStatusCode : null });
            res.status(502).json({ error: 'The file store could not be reached. Try again.', code: 'STORAGE_ERROR' });
            return;
        }

        // The file is there, so it is about to be given: say who took it, first.
        // If that cannot be written, there is no link. recordAuditStrict, and
        // not passed in: recordAudit hides its errors, so the link would go
        // out with nothing recorded.
        if (bundle && F.BUNDLE_ONLY.includes(source)) {
            await withConnection(conn => recordAuditStrict(conn, {
                entityType: 'qc_report', entityId: id, action: 'qc_report_bulk_downloaded', before: null,
                after: { filename: target.name }, userEmail: req.userEmail,
            }));
        }

        // The type is ours to say, never the one stored with the object: a type
        // that is not known to be safe to show is downloaded instead.
        const type = baseType(target.type);
        const view = (bundle || disposition === 'attachment') && INLINE_TYPES.has(type)
            ? { ResponseContentType: type, ResponseContentDisposition: contentDisposition('attachment', target.name) }
            : viewResponseParams(target.name, target.type);
        const url = await getSignedUrl(s3, new GetObjectCommand({
            Bucket, Key: target.key, ...view, ResponseCacheControl: 'private, no-store',
        }), { expiresIn: LINK_SECONDS });
        res.json({
            url,
            filename: target.name,
            contentType: target.type,
            expiresAt: new Date(now() + LINK_SECONDS * 1000).toISOString(),
            changed: Boolean(target.etag && head && head.ETag && head.ETag !== target.etag),
        });
    }));
}

module.exports = { registerFileRoutes, loadIndex, inSnapshot };
