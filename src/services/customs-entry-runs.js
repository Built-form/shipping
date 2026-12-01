'use strict';

// Customs-entry checks (docs/customs-entry-check.md): which documents a
// container has, which of them want a report, and starting one. Shared by
// everything that starts a report, so that they agree and never start two:
//   - the routes (customs-entry-routes.js): the page opening, a person asking,
//     and a forwarder's upload being accepted;
//   - the portal's virus scan result for a forwarder's upload
//     (customs-entry-upload.js, the Lambda jportal-customs-check-<env>).
// That Lambda must not load orders.js (it writes when it is loaded), which is
// why none of this is in the routes' file.
//
// STARTING is one transaction (`start`): the shipment's row is locked, the
// container's documents and their reports are read again, what still wants a
// report is picked, and its `processing` row is inserted. Two starts on one
// container therefore take turns, and the second sees the first's row. The
// locking read comes first: under REPEATABLE READ a plain read before it would
// fix the snapshot before the lock was held. A row lock, not GET_LOCK, which
// would pin the RDS Proxy's connection.
//
// THE VIRUS SCAN (src/lib/portal-scan.js). A report that starts by itself
// waits until the portal's file can be read (`fileState`): started too early it
// would fail FILE_REFUSED. One that did counts as never made, and is made again
// once the file is clean. A file the scan blocked is never read, whoever asks
// and whether or not the portal's gate is on (`fetchFile`): its report is
// FILE_SCAN_FAILED, with why, and is not tried again by itself.

const { GetObjectCommand, GetObjectTaggingCommand, HeadObjectCommand } = require('@aws-sdk/client-s3');
const K = require('./customs-entry-check');
const C = require('../lib/customs-entry-compare');
const FC = require('../lib/forwarder-containers');
const { recordAuditStrict } = require('../lib/audit');
const { isAccessDenied, scanFailedMessage, verdictOf } = require('../lib/portal-scan');
const { jportalSchema, isSourceMissing } = require('../lib/jportal');
const defaultLog = require('../lib/logger');

const ER_NO_SUCH_TABLE = 1146;
const ER_LOCK_DEADLOCK = 1213;
const ISO = "'%Y-%m-%dT%H:%i:%sZ'";
const KINDS = Object.freeze(['customs_draft', 'customs_entry']);
// A run killed mid-way (a deploy, a timeout) leaves `processing`: after this long it is shown as cut short and may be run again.
const STUCK_MINUTES = 15;
// How long a file just sent is given for its scan's result where the bucket would let it be read
// without one (the portal's gate off). A file older than this with no result was never scanned.
const SCAN_WAIT_MS = 10 * 60 * 1000;

const CHECK_COLUMNS = `c.id, c.shipment_id, c.source, c.forwarder_upload_id, c.forwarder_document_id, c.kind, c.filename, c.bucket, c.s3_key,
        c.content_type, c.file_size, c.status, c.verdict, c.mrn, c.basis_kind, c.finding_count, c.error_code, c.error_message, c.requested_by_email,
        DATE_FORMAT(c.created_at, ${ISO}) AS created_at_iso, DATE_FORMAT(c.analyzed_at, ${ISO}) AS analyzed_at_iso,
        (c.status = 'processing' AND c.created_at < NOW() - INTERVAL ${STUCK_MINUTES} MINUTE) AS stuck,
        JSON_UNQUOTE(JSON_EXTRACT(c.report_json, '$.summary')) AS summary`;

const parseJson = (v) => { if (v == null) return null; if (typeof v === 'object') return v; try { return JSON.parse(v); } catch { return null; } };

const isTableMissing = e => Boolean(e) && e.errno === ER_NO_SUCH_TABLE && /customs_entry_checks/i.test(String(e.sqlMessage || e.message || ''));

/** A report as the page reads it: in short, or `full` with the report itself. Never a storage key. */
function checkJson(r, { full = false } = {}) {
    const cutShort = Boolean(Number(r.stuck));
    const status = cutShort ? 'failed' : r.status;
    const done = status === 'succeeded';
    return {
        id: Number(r.id),
        shipmentId: Number(r.shipment_id),
        source: r.source,
        uploadId: r.forwarder_upload_id == null ? null : Number(r.forwarder_upload_id),
        documentId: r.forwarder_document_id == null ? null : Number(r.forwarder_document_id),
        kind: r.kind || null,
        filename: r.filename,
        status,
        verdict: done ? r.verdict : null,
        headline: done && r.verdict ? (C.HEADLINE[r.verdict] || null) : null,
        summary: done && r.summary && r.summary !== 'null' ? r.summary : null,
        mrn: r.mrn || null,
        basisKind: r.basis_kind || null,
        findingCount: r.finding_count == null ? null : Number(r.finding_count),
        error: status !== 'failed' ? null : cutShort
            ? { code: 'INTERRUPTED', message: 'The check was cut short (a deploy or a timeout). Run it again.' }
            : { code: r.error_code || 'FAILED', message: r.error_message || null },
        requestedByEmail: r.requested_by_email || null,
        createdAt: r.created_at_iso || null,
        analyzedAt: r.analyzed_at_iso || null,
        ...(full ? { report: parseJson(r.report_json) } : {}),
    };
}

/** A report is being made for it now. */
const running = check => Boolean(check) && check.status === 'processing' && !Number(check.stuck);

/** A document whose report starts by itself: it never had one, or the virus scan held up the newest. */
const wantsCheck = doc => !doc.check || (doc.check.status === 'failed' && doc.check.error_code === 'FILE_REFUSED');

/** The newest report on each of these uploads, as the page reads it in short. → Map of upload id → check */
async function newestChecks(conn, uploadIds) {
    if (!uploadIds.length) return new Map();
    try {
        const [rows] = await conn.query(
            `SELECT ${CHECK_COLUMNS} FROM customs_entry_checks c
              WHERE c.id IN (SELECT MAX(x.id) FROM customs_entry_checks x WHERE x.forwarder_upload_id IN (?) GROUP BY x.forwarder_upload_id)`,
            [uploadIds]
        );
        return new Map(rows.map(r => [Number(r.forwarder_upload_id), checkJson(r)]));
    } catch (e) {
        if (!isTableMissing(e)) throw e;
        return new Map();
    }
}

function createCustomsRuns(deps) {
    const {
        pool, withConnection, s3, poBucket,
        runCheck = K.runCustomsEntryCheck,
        now = Date.now,
        log = defaultLog,
        env = process.env,
    } = deps;
    const portalBucket = () => env.PI_UPLOADS_BUCKET || process.env.PI_UPLOADS_BUCKET || null;
    const jp = () => jportalSchema(env);

    /** The scan's tag on a portal file: { verdict: 'clean' | 'pending' | 'blocked', result }; null when it cannot be read. */
    async function scanTag(bucket, key) {
        try {
            const res = await s3.send(new GetObjectTaggingCommand({ Bucket: bucket, Key: key }));
            return verdictOf(res && res.TagSet);
        } catch {
            return null;
        }
    }

    /**
     * Whether a report that starts by itself may read this document's file now:
     * { state: 'ready' | 'pending' | 'blocked', result? }. The bucket is asked as
     * well as the tag: one it still refuses would fail FILE_REFUSED every time
     * the page opens. Any other fault is `ready`: the run then says what is wrong.
     */
    async function fileState(doc) {
        const bucket = portalBucket();
        if (doc.file.bucket !== 'portal' || !bucket) return { state: 'ready' };
        const tag = await scanTag(bucket, doc.file.s3Key);
        if (tag && tag.verdict === 'blocked') return { state: 'blocked', result: tag.result };
        if (tag && tag.verdict === 'pending' && doc.at && now() - Date.parse(doc.at) < SCAN_WAIT_MS) return { state: 'pending' };
        try {
            await s3.send(new HeadObjectCommand({ Bucket: bucket, Key: doc.file.s3Key }));
        } catch (e) {
            if (isAccessDenied(e)) return { state: 'pending' };
        }
        return { state: 'ready' };
    }

    /** The file a report reads. A portal file its virus scan blocked, or has not cleared, is not read: said as such. */
    async function fetchFile(row) {
        const bucket = row.bucket === 'portal' ? portalBucket() : poBucket;
        if (!bucket) throw Object.assign(new Error('The bucket this file is in is not configured on this server.'), { code: 'NOT_CONFIGURED' });
        if (row.bucket === 'portal') {
            const tag = await scanTag(bucket, row.s3_key);
            if (tag && tag.verdict === 'blocked') throw Object.assign(new Error(scanFailedMessage(tag.result)), { code: 'FILE_SCAN_FAILED' });
        }
        try {
            const obj = await s3.send(new GetObjectCommand({ Bucket: bucket, Key: row.s3_key }));
            return Buffer.from(await obj.Body.transformToByteArray());
        } catch (e) {
            if (row.bucket === 'portal' && isAccessDenied(e)) {
                throw Object.assign(new Error('The portal has not released this file: its virus scan has not cleared it.'), { code: 'FILE_REFUSED' });
            }
            throw e;
        }
    }

    /**
     * The container's customs documents, newest first, each with where its file
     * is and its newest report (`check`, a row; null when it has never had one).
     * An upload that was accepted and its filed document are ONE document, read
     * from our own copy.
     */
    async function documentsOf(conn, shipmentId) {
        let uploads = [];
        try {
            [uploads] = await conn.query(
                `SELECT u.id, u.kind, u.filename, u.content_type, u.file_size, u.final_key, u.note, u.upload_status, u.review_status,
                        f.name AS forwarder_name, DATE_FORMAT(u.sent_at, ${ISO}) AS at_iso
                   FROM ${jp()}.forwarder_uploads u LEFT JOIN forwarders f ON f.id = u.forwarder_id
                  WHERE u.shipment_id = ? AND u.kind IN (?)
                  ORDER BY u.id DESC LIMIT 100`,
                [shipmentId, KINDS]
            );
        } catch (e) {
            // No portal tables on this server: there are then no uploads to list.
            if (!isSourceMissing(e)) throw e;
        }
        const [filed] = await conn.query(
            `SELECT d.id, d.kind, d.filename, d.content_type, d.file_size, d.s3_key, d.reference, d.forwarder_upload_id, d.forwarder_name,
                    DATE_FORMAT(d.created_at, ${ISO}) AS at_iso
               FROM shipment_forwarder_documents d
              WHERE d.shipment_id = ? AND d.deleted_at IS NULL AND d.kind IN (?)
              ORDER BY d.id DESC LIMIT 100`,
            [shipmentId, KINDS]
        );
        const [checks] = await conn.query(`SELECT ${CHECK_COLUMNS} FROM customs_entry_checks c WHERE c.shipment_id = ? ORDER BY c.id DESC LIMIT 400`, [shipmentId]);

        const out = [];
        const filedByUpload = new Map(filed.filter(d => d.forwarder_upload_id != null).map(d => [Number(d.forwarder_upload_id), d]));
        for (const u of uploads) {
            const state = FC.uploadReviewState(u);
            if (state === 'withdrawn' || state === 'not_sent') continue;
            const d = filedByUpload.get(Number(u.id)) || null;
            const ref = FC.uploadReference(u);
            out.push({
                key: `upload:${u.id}`, source: 'upload', uploadId: Number(u.id), documentId: d ? Number(d.id) : null,
                kind: u.kind, filename: u.filename, contentType: u.content_type || null, fileSize: Number(u.file_size) || null,
                reference: (d && d.reference) || (ref && ref.reference) || null, forwarderName: u.forwarder_name || null,
                state: state === 'open' ? 'waiting' : state === 'received' ? 'filed' : 'sent_back', at: u.at_iso || null,
                file: d ? { bucket: 'ours', s3Key: d.s3_key } : { bucket: 'portal', s3Key: u.final_key },
            });
        }
        const listed = new Set(out.map(o => o.uploadId));
        for (const d of filed) {
            if (d.forwarder_upload_id != null && listed.has(Number(d.forwarder_upload_id))) continue;
            out.push({
                key: `document:${d.id}`, source: 'document', uploadId: null, documentId: Number(d.id),
                kind: d.kind, filename: d.filename, contentType: d.content_type || null, fileSize: Number(d.file_size) || null,
                reference: d.reference || null, forwarderName: d.forwarder_name || null, state: 'filed', at: d.at_iso || null,
                file: { bucket: 'ours', s3Key: d.s3_key },
            });
        }
        // A file of our own is a document by its key in our bucket: its reports are the rows that read it.
        const staffSeen = new Set();
        for (const c of checks) {
            if (c.source !== 'staff' || staffSeen.has(c.s3_key)) continue;
            staffSeen.add(c.s3_key);
            const first = checks.filter(x => x.source === 'staff' && x.s3_key === c.s3_key).pop();
            out.push({
                key: `staff:${first.id}`, source: 'staff', uploadId: null, documentId: null,
                kind: c.kind || null, filename: c.filename, contentType: c.content_type || null, fileSize: c.file_size == null ? null : Number(c.file_size),
                reference: c.mrn || null, forwarderName: null, state: 'ours', at: first.created_at_iso || null,
                file: { bucket: 'ours', s3Key: c.s3_key },
            });
        }
        for (const doc of out) {
            const mine = checks.filter(c => (doc.source === 'staff'
                ? c.source === 'staff' && c.s3_key === doc.file.s3Key
                : (doc.uploadId != null && Number(c.forwarder_upload_id) === doc.uploadId) || (doc.documentId != null && Number(c.forwarder_document_id) === doc.documentId)));
            doc.check = mine[0] || null;
            doc.runs = mine.length;
        }
        return out;
    }

    /** A `processing` row for a document, audited with it. → its id */
    async function open(conn, shipmentId, doc, userEmail) {
        const [ins] = await conn.query(
            `INSERT INTO customs_entry_checks
                (shipment_id, source, forwarder_upload_id, forwarder_document_id, kind, filename, bucket, s3_key, content_type, file_size, status, requested_by_email)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'processing', ?)`,
            [shipmentId, doc.source, doc.source === 'upload' ? doc.uploadId : null, doc.source === 'document' ? doc.documentId : null, doc.kind || null,
                String(doc.filename || 'customs-entry').slice(0, 200), doc.file.bucket, doc.file.s3Key, doc.contentType || null, doc.fileSize || null, userEmail || null]
        );
        await recordAuditStrict(conn, {
            entityType: 'customs_entry_check', entityId: ins.insertId, action: 'create', before: null,
            after: { shipmentId, source: doc.source, uploadId: doc.uploadId, documentId: doc.documentId, kind: doc.kind || null, filename: doc.filename },
            userEmail,
        });
        return Number(ins.insertId);
    }

    /**
     * Starts reports on one container, under its lock. `pick(documents, conn)`
     * is given the documents as they are now and answers [{ doc, scanFailed? }]:
     * what to start, or (`scanFailed`, the scan's result) to record as a file
     * the scan blocked, with nothing read. One being made already is not
     * started again.
     * → { started, alreadyRunning, blocked } (rows), or null when the container is not there.
     */
    async function start(shipmentId, userEmail, pick) {
        for (let attempt = 1; ; attempt++) {
            try {
                return await withConnection(async (conn) => {
                    await conn.beginTransaction();
                    try {
                        const [ships] = await conn.query('SELECT id, reference FROM shipments WHERE id = ? AND deleted_at IS NULL FOR UPDATE', [shipmentId]);
                        const out = ships[0] ? { started: [], alreadyRunning: [], blocked: [] } : null;
                        for (const { doc, scanFailed = null } of out ? await pick(await documentsOf(conn, shipmentId), conn) : []) {
                            if (running(doc.check)) { out.alreadyRunning.push(doc.check); continue; }
                            const id = await open(conn, shipmentId, doc, userEmail);
                            if (scanFailed) {
                                await conn.query(
                                    `UPDATE customs_entry_checks SET status = 'failed', error_code = ?, error_message = ?, analyzed_at = UTC_TIMESTAMP() WHERE id = ?`,
                                    ['FILE_SCAN_FAILED', scanFailedMessage(scanFailed), id]
                                );
                            }
                            const [rows] = await conn.query(`SELECT ${CHECK_COLUMNS} FROM customs_entry_checks c WHERE c.id = ?`, [id]);
                            (scanFailed ? out.blocked : out.started).push(rows[0]);
                        }
                        await conn.commit();
                        return out;
                    } catch (e) {
                        await conn.rollback().catch(() => {});
                        throw e;
                    }
                });
            } catch (e) {
                if (!e || e.errno !== ER_LOCK_DEADLOCK || attempt >= 2) throw e;
            }
        }
    }

    /**
     * Starts the report of every document that wants one and whose file can be
     * read, at most `max`; a file the scan blocked is recorded as that, and
     * counts. → what `start` answers, with `waitingForScan`: how many wait for
     * their scan. The bucket is asked before the lock is taken, never under it.
     */
    async function startMissing(shipmentId, userEmail, max) {
        const wanted = (await withConnection(conn => documentsOf(conn, shipmentId))).filter(wantsCheck);
        const files = new Map();
        let waitingForScan = 0;
        for (const doc of wanted) {
            if (files.size >= max) break;
            const file = await fileState(doc);
            if (file.state === 'pending') waitingForScan += 1;
            else files.set(doc.key, { s3Key: doc.file.s3Key, scanFailed: file.state === 'blocked' ? file.result : null });
        }
        if (!files.size) return { started: [], alreadyRunning: [], blocked: [], waitingForScan };
        const out = await start(shipmentId, userEmail, documents => documents
            // As it was when its file was asked about: one started, or accepted into our bucket, since is left for the next call.
            .filter(doc => files.has(doc.key) && files.get(doc.key).s3Key === doc.file.s3Key && (wantsCheck(doc) || running(doc.check)))
            .map(doc => ({ doc, scanFailed: files.get(doc.key).scanFailed })));
        return out && { ...out, waitingForScan };
    }

    /** Makes one started report. Never throws. */
    async function run(id, deadline = null) {
        try {
            const out = await runCheck(pool, { id, fetchFile, deadline });
            if (out && out.failed) log.warn('[customs-checks] check failed', { id, code: out.failed });
            return out;
        } catch (e) {
            log.warn('[customs-checks] check threw', { id, error: e.message });
            return { failed: 'THREW' };
        }
    }

    return { documentsOf, start, startMissing, run };
}

module.exports = { createCustomsRuns, newestChecks, checkJson, wantsCheck, isTableMissing, CHECK_COLUMNS, KINDS, STUCK_MINUTES };
