'use strict';

// A customs document a forwarder uploaded on the supplier portal is checked as
// soon as the portal's virus scan clears it, so that its report is there before
// our team open the container (docs/customs-entry-check.md). The Lambda is
// jportal-customs-check-<env> (src/handlers/customs-upload-check.js); what
// starts a report, and what keeps two from starting, is customs-entry-runs.js.
//
// Trigger: GuardDuty's scan result for files/fwd/* in the portal's bucket
// (shipping's own rule, serverless.yml), every result. The portal copies an
// upload there once it has checked it, to a key of that attempt's own, and only
// then marks the row `sent` with that key. So:
//   - the result can be a moment ahead of the row: it is read again for a while;
//   - a key the row does not name is a copy no one uses, and is left alone.
// Every forwarder's file comes here: only customs drafts and entries are
// checked. A file that did not pass is never read: its report says why. The
// event may arrive twice: the second finds the first's report.
//
// A database fault is thrown, and Lambda runs the event once more. Whatever is
// still missed is started when the container's FORWARDER tab opens.

const { createCustomsRuns, wantsCheck, isTableMissing, KINDS } = require('./customs-entry-runs');
const FC = require('../lib/forwarder-containers');
const { SCAN_CLEAN, parseScanEvent } = require('../lib/portal-scan');
const { jportalSchema } = require('../lib/jportal');
const defaultLog = require('../lib/logger');

// The portal's own shape of these keys (jportal src/lib/forwarderUploads.js FILES_FWD_KEY_RE).
const KEY_RE = /^files\/fwd\/([1-9]\d{0,15})\/[0-9a-f]{32}\.(?:pdf|png|jpg)$/;
// How often, and how far apart, a row not yet marked sent is read.
const SENT_READS = 8;
const SENT_WAIT_MS = 3000;

/** The upload a files/fwd/ key belongs to, or null. */
function uploadIdOf(key) {
    const m = typeof key === 'string' ? KEY_RE.exec(key) : null;
    const id = m ? Number(m[1]) : null;
    return Number.isSafeInteger(id) ? id : null;
}

function createCustomsUploadChecker(deps) {
    const {
        withConnection,
        wait = ms => new Promise(resolve => setTimeout(resolve, ms)),
        log = defaultLog,
        env = process.env,
    } = deps;
    const runs = createCustomsRuns(deps);

    const readUpload = uploadId => withConnection(async conn => (await conn.query(
        `SELECT u.id, u.shipment_id, u.kind, u.final_key, u.upload_status, u.review_status FROM ${jportalSchema(env)}.forwarder_uploads u WHERE u.id = ?`,
        [uploadId]
    ))[0][0] || null);

    /** → { outcome: 'checked' | 'check_failed' | 'scan_failed' | 'skipped', … }. Throws on a database fault. */
    async function run(event, { deadline = null } = {}) {
        const scan = parseScanEvent(event, { bucket: env.PI_UPLOADS_BUCKET });
        const uploadId = scan && !scan.otherBucket ? uploadIdOf(scan.key) : null;
        if (uploadId === null) return { outcome: 'skipped', reason: 'not_a_forwarder_file' };
        const skipped = reason => ({ outcome: 'skipped', reason, uploadId });

        let row;
        for (let read = 1; ; read++) {
            row = await readUpload(uploadId);
            if (!row) return skipped('no_such_upload');
            if (!KINDS.includes(row.kind)) return skipped('not_customs');
            const state = FC.uploadReviewState(row);
            if (state === 'withdrawn') return skipped('withdrawn');
            if (state !== 'not_sent') break;
            if (read >= SENT_READS) {
                log.warn('[customs-upload-check] scanned, but never marked sent', { uploadId });
                return skipped('not_sent');
            }
            await wait(SENT_WAIT_MS);
        }
        if (row.final_key !== scan.key) return skipped('not_its_file');

        const clean = scan.result === SCAN_CLEAN;
        // A clean result also answers for an earlier one that was not.
        const wants = doc => wantsCheck(doc) || (clean && doc.check.status === 'failed' && doc.check.error_code === 'FILE_SCAN_FAILED');
        const shipmentId = Number(row.shipment_id);
        let out;
        try {
            out = await runs.start(shipmentId, null, documents => documents
                .filter(doc => doc.uploadId === uploadId && wants(doc))
                .map(doc => ({ doc, scanFailed: clean ? null : scan.result })));
        } catch (e) {
            if (isTableMissing(e)) return skipped('not_migrated');
            throw e;
        }
        if (!out) return skipped('no_such_shipment');
        if (out.blocked.length) return { outcome: 'scan_failed', uploadId, shipmentId, result: scan.result };
        if (!out.started.length) return skipped('nothing_to_check');

        const checkId = Number(out.started[0].id);
        const made = await runs.run(checkId, deadline);
        return made && made.failed
            ? { outcome: 'check_failed', uploadId, shipmentId, checkId, code: made.failed }
            : { outcome: 'checked', uploadId, shipmentId, checkId, verdict: (made && made.verdict) || null };
    }

    return { run };
}

module.exports = { createCustomsUploadChecker, uploadIdOf };
