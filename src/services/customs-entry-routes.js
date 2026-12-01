'use strict';

// Customs-entry checks (docs/customs-entry-check.md): an AI report on each
// customs document of a container (a forwarder's draft entry, the entry itself,
// or a file our team add), saying whether it matches what we have on file. The
// reading, the sums and the judgement are src/services/customs-entry-check.js;
// what starts a report, and keeps two from starting, is customs-entry-runs.js;
// this file is where a report is asked for and read.
//
//   GET  /api/v1/shipments/:id/customs-checks
//        the container's customs documents (what forwarders sent, waiting or
//        filed, and files our team added), each with its newest report in short
//   POST /api/v1/shipments/:id/customs-checks        start a report on:
//          { uploadId }               a forwarder's upload
//          { documentId }             a filed document
//          { checkId }                the file of an earlier report (run it again)
//          { missing: true }          every document that wants one (it never had
//                                     one, or the virus scan held it up) and whose
//                                     file can be read: what the page asks when
//                                     it opens, for what the upload's own start
//                                     (customs-entry-upload.js) missed
//          { filename, dataBase64, kind? }   a file of our own: kept, then checked
//        202 { started: [check], alreadyRunning: [check], waitingForScan }; poll the GET below
//   GET  /api/v1/customs-checks/:id                  one report in full
//
// A report is one row of customs_entry_checks, made `processing` under the
// container's lock and finished in the background after the response (the
// Lambda is told to wait, as for a packing list). Running it again makes a new
// row: a document's rows are its history. Any signed-in staff user may read and
// ask.
//
// Registered from orders.js; authed through the greedy /api/v1/{proxy+} route.

const { PutObjectCommand } = require('@aws-sdk/client-s3');
const { v4: uuidv4 } = require('uuid');
const R = require('./customs-entry-runs');
const FC = require('../lib/forwarder-containers');
const defaultLog = require('../lib/logger');

const { KINDS, checkJson } = R;
const FILE_TYPES = Object.freeze(['application/pdf', 'image/png', 'image/jpeg']);
// base64 in a JSON body, under the gateway's 6 MB cap (as packing-list-routes.js).
const MAX_INLINE_BYTES = 4 * 1024 * 1024;
// `missing` starts no more than this many in one call: they run one after another in that call's Lambda.
const MAX_PER_CALL = 4;
const SAFE_FILENAME_RE = /[^A-Za-z0-9._-]+/g;
const NOT_MIGRATED = { error: 'Customs-entry checks are not set up on this server yet: their table has not been migrated.', code: 'NOT_MIGRATED' };

class Refusal extends Error {
    constructor(status, code, error, extra) {
        super(error);
        this.status = status;
        this.body = { error, code, ...(extra || {}) };
    }
}

function registerCustomsEntryRoutes(app, deps) {
    const {
        withConnection, s3, poBucket,
        ready = async () => {},
        log = defaultLog,
    } = deps;
    const runs = R.createCustomsRuns(deps);

    const route = (label, fn) => async (req, res) => {
        try {
            await ready();
            await fn(req, res);
        } catch (e) {
            if (res.headersSent) return;
            if (e instanceof Refusal) return res.status(e.status).json(e.body);
            if (R.isTableMissing(e)) return res.status(503).json(NOT_MIGRATED);
            log.error(`[${label}]`, e);
            res.status(500).json({ error: 'An internal error occurred.' });
        }
    };
    const idOf = (v, field = 'id') => {
        const id = Number(v);
        if (!Number.isSafeInteger(id) || id <= 0) throw new Refusal(400, 'BAD_FIELD', 'Not an id.', { field });
        return id;
    };

    const documentJson = ({ file, check, ...doc }) => ({ ...doc, check: check ? checkJson(check) : null });

    /** After the response: the rows' checks, one after another (the pool has one connection). */
    function startRuns(req, ids) {
        if (!ids.length) return;
        if (req && req.lambdaContext) req.lambdaContext.callbackWaitsForEmptyEventLoop = true;
        const deadline = req && req.lambdaContext && typeof req.lambdaContext.getRemainingTimeInMillis === 'function'
            ? Date.now() + req.lambdaContext.getRemainingTimeInMillis() : null;
        (async () => { for (const id of ids) await runs.run(id, deadline); })();
    }

    const noShipment = id => new Refusal(404, 'NO_SUCH_SHIPMENT', `Shipment ${id} not found.`);
    async function mustHaveShipment(conn, id) {
        const [rows] = await conn.query('SELECT id, reference FROM shipments WHERE id = ? AND deleted_at IS NULL', [id]);
        if (!rows[0]) throw noShipment(id);
    }

    // ── GET /api/v1/shipments/:id/customs-checks ────────────────────────────
    app.get('/api/v1/shipments/:id(\\d+)/customs-checks', route('GET /shipments/:id/customs-checks', async (req, res) => {
        const id = idOf(req.params.id);
        res.json(await withConnection(async (conn) => {
            await mustHaveShipment(conn, id);
            const documents = await runs.documentsOf(conn, id);
            return { shipmentId: id, documents: documents.map(documentJson), unchecked: documents.filter(R.wantsCheck).length };
        }));
    }));

    /** The document a person asked about, among the container's as they are now. */
    async function askedFor(conn, shipmentId, b, documents) {
        let doc = null;
        if (b.uploadId !== undefined) doc = documents.find(d => d.uploadId === idOf(b.uploadId, 'uploadId')) || null;
        else if (b.documentId !== undefined) doc = documents.find(d => d.documentId === idOf(b.documentId, 'documentId')) || null;
        else if (b.checkId !== undefined) {
            const checkId = idOf(b.checkId, 'checkId');
            const [rows] = await conn.query('SELECT id, source, forwarder_upload_id, forwarder_document_id, s3_key FROM customs_entry_checks WHERE id = ? AND shipment_id = ?', [checkId, shipmentId]);
            const c = rows[0];
            doc = !c ? null : documents.find(d => (c.source === 'staff'
                ? d.source === 'staff' && d.file.s3Key === c.s3_key
                : (c.forwarder_upload_id != null && d.uploadId === Number(c.forwarder_upload_id)) || (c.forwarder_document_id != null && d.documentId === Number(c.forwarder_document_id)))) || null;
        } else {
            throw new Refusal(400, 'BAD_FIELD', 'Say what to check: uploadId, documentId, checkId, missing, or a file (filename and dataBase64).', { field: 'uploadId' });
        }
        if (!doc) throw new Refusal(404, 'NO_SUCH_DOCUMENT', 'That customs document is not on this container (any more).', { allowedNext: ['reload'] });
        return doc;
    }

    // ── POST /api/v1/shipments/:id/customs-checks ───────────────────────────
    app.post('/api/v1/shipments/:id(\\d+)/customs-checks', route('POST /shipments/:id/customs-checks', async (req, res) => {
        const id = idOf(req.params.id);
        const b = req.body || {};
        const userEmail = req.userEmail || null;

        // A file of our own is put in our bucket first, outside any connection.
        let own = null;
        if (b.dataBase64 !== undefined) {
            if (typeof b.dataBase64 !== 'string' || !b.dataBase64) throw new Refusal(400, 'BAD_FIELD', 'dataBase64 is not a file.', { field: 'dataBase64' });
            if (!poBucket) throw new Refusal(500, 'NOT_CONFIGURED', 'PO_DOCS_BUCKET env var not configured.');
            const bytes = Buffer.from(b.dataBase64, 'base64');
            if (!bytes.length || bytes.length > MAX_INLINE_BYTES) throw new Refusal(413, 'FILE_TOO_LARGE', `The file must be ${MAX_INLINE_BYTES / (1024 * 1024)} MB or smaller.`);
            const contentType = FC.uploadType(bytes);
            if (!FILE_TYPES.includes(contentType)) throw new Refusal(400, 'FILE_NOT_ITS_TYPE', 'The file is not a PDF, PNG or JPEG.');
            const filename = (typeof b.filename === 'string' && b.filename.trim() ? b.filename.trim() : 'customs-entry.pdf').slice(0, 200);
            await withConnection(conn => mustHaveShipment(conn, id));
            const safe = filename.replace(SAFE_FILENAME_RE, '_');
            const s3Key = `customs-checks/${uuidv4()}/${safe}`;
            await s3.send(new PutObjectCommand({ Bucket: poBucket, Key: s3Key, Body: bytes, ContentType: contentType, ContentDisposition: `inline; filename="${safe}"` }));
            own = {
                key: null, source: 'staff', uploadId: null, documentId: null, kind: KINDS.includes(b.kind) ? b.kind : null,
                filename, contentType, fileSize: bytes.length, file: { bucket: 'ours', s3Key }, check: null,
            };
        }

        let out;
        if (!own && b.missing === true) {
            await withConnection(conn => mustHaveShipment(conn, id));
            out = await runs.startMissing(id, userEmail, MAX_PER_CALL);
        } else {
            out = await runs.start(id, userEmail, async (documents, conn) => [{ doc: own || await askedFor(conn, id, b, documents) }]);
        }
        if (!out) throw noShipment(id);

        res.status(202).json({
            started: out.started.map(c => checkJson(c)),
            alreadyRunning: out.alreadyRunning.map(c => checkJson(c)),
            // Files whose virus scan has no result yet: their report starts when it comes.
            waitingForScan: out.waitingForScan || 0,
        });
        startRuns(req, out.started.map(c => Number(c.id)));
    }));

    // ── GET /api/v1/customs-checks/:id ──────────────────────────────────────
    app.get('/api/v1/customs-checks/:id(\\d+)', route('GET /customs-checks/:id', async (req, res) => {
        const id = idOf(req.params.id);
        const row = await withConnection(async (conn) => {
            const [rows] = await conn.query(`SELECT ${R.CHECK_COLUMNS}, c.report_json FROM customs_entry_checks c WHERE c.id = ?`, [id]);
            return rows[0] || null;
        });
        if (!row) throw new Refusal(404, 'NOT_FOUND', `Customs check ${id} not found.`);
        res.json({ check: checkJson(row, { full: true }) });
    }));

    /**
     * For the forwarder-upload routes: a customs document was just accepted, so
     * its file is now in our own bucket. Starts its report if it still wants one
     * (the upload's own start has usually made it). Never throws and never
     * delays the accept.
     */
    function startForUpload(req, { shipmentId, uploadId }) {
        if (req && req.lambdaContext) req.lambdaContext.callbackWaitsForEmptyEventLoop = true;
        (async () => {
            try {
                await ready();
                const out = await runs.start(shipmentId, req.userEmail || null, documents => documents
                    .filter(doc => doc.uploadId === uploadId && R.wantsCheck(doc))
                    .map(doc => ({ doc })));
                if (out) startRuns(req, out.started.map(c => Number(c.id)));
            } catch (e) {
                log.warn('[customs-checks] could not start the check of an accepted upload', { shipmentId, uploadId, error: e.message });
            }
        })();
    }

    return { startForUpload };
}

module.exports = { registerCustomsEntryRoutes, checkJson, KINDS };
