'use strict';

// A forwarder's files (docs/forwarder-containers.md, slice C): the invoice,
// proof-of-loading photos and bill of lading a freight forwarder uploads on a
// container's page of the supplier portal, and what our team do with each.
//
//   GET    /api/v1/forwarder-uploads/:id/file     a five-minute link to the file, in the portal's bucket
//   POST   /api/v1/forwarder-uploads/:id/accept   { preset?, note?, notify?, reference? }  file it with the container
//   POST   /api/v1/forwarder-uploads/:id/reject   { note, notify? }            send it back; the forwarder reads the note
//
// THE CUSTOMS ENTRY, IN TWO STEPS (the user, 2026-12-01; src/lib/customs-steps.js). A draft
// entry (optional) is APPROVED (accept) or DECLINED with a reason (reject); the submitted
// entry is APPROVED (accept) or sent back for CHANGES (reject), and the forwarder sends the
// amended one until one is approved. Once a draft is approved the submitted entry is
// optional (the user, 2026-12-02). The same two routes, with three things more for these
// two kinds of file:
//   reference  on an accept: the file's MRN, as the person approving CONFIRMED it. Nobody
//           types it with the file (2026-12-02): the check reads it off the document, the
//           page shows that reading, and it is confirmed or corrected here. Owed for the
//           submitted entry (400 MRN_REQUIRED); a draft may have none. Kept on the filed
//           document (FC.approvalReference).
//   note    on an accept: a few words the forwarder reads beside "Approved" (optional)
//   notify  true: the answer is also emailed to that forwarder's contacts, with our note and
//           the button to the container's page. After the decision is committed, and never
//           its undoing: `emailed` in the answer says what became of the email
//           ({ status: 'sent' | 'failed' | 'skipped', to, reason }).
// A draft or entry the forwarder EMAILED us, which our team add by hand, goes through the
// same two steps: added, it waits for our answer (its row's review_status, 2026-12-01_31),
// and is approved or sent back by the two forwarder-documents routes above. The portal
// reads it through portal_forwarder_customs_papers_v.
//   DELETE /api/v1/forwarder-documents/:id        remove a filed document: a bill of lading, by anyone who may decide;
//                                                 any other, by an admin or whoever accepted or added it
// And the papers our team add for a forwarder themselves (2026-11-30):
//   POST   /api/v1/shipments/:id/forwarder-documents
//          { kind, forwarderId, filename, reference?, dataBase64 | s3Key }
//   POST   /api/v1/forwarder-documents/upload-url  { filename, contentType }: for a file over 4 MB
//   POST   /api/v1/forwarder-documents/:id/approve { note?, notify?, reference? }  a customs draft or entry our team
//   POST   /api/v1/forwarder-documents/:id/return  { note, notify? }   added: answered like an upload
// Deciding and adding: admin and standard users (403 CANNOT_DECIDE otherwise; the tab's
// read says `canDecide` first, and ShipLine never calls a route that would
// answer 403).
//
// The portal keeps one row of its forwarder_uploads per file, the file in its
// own bucket at `final_key`: a key of one finalise attempt's own, which never
// changes once the row is `sent`. So the object our team view is the object
// read here.
//
// ACCEPT, in the order the telex release's accept taught us:
//   1. The rules, before anything is read from S3. Asked again for one already
//      received, it answers with what was filed.
//   2. The row is given its `filed_key` if it has none (our bucket's folder for
//      the kind, a random part made ONCE and kept, a clean name), in a short
//      transaction. Then, outside any transaction: the object is read from the
//      portal's bucket BY ITS KEY, with no ETag condition (the ETag on the row
//      is the staging object's, and S3 does not promise a copy keeps it),
//      checked for what it is and its size, and written to our bucket at that
//      key. A retry writes over its own copy and never makes a second.
//   3. One transaction under the locks (the shipment, its live booking, their
//      forwarders, then the upload's row): still sent and undecided, still the
//      same file, the container still that forwarder's; the target row is
//      inserted with `forwarder_upload_id` (unique: a request that ran beside
//      this one files once, and both are answered with that row); the portal's
//      row is marked `received`.
//   4. An invoice's reading starts after the response, as for a staff upload.
//
// What a file is filed as:
//   invoice         shipment_payment_documents, a balance invoice on the
//                   shipment, under the name that forwarder is paid under there
//                   (else its name on the Forwarders list), with forwarder_id
//   loading_photo   container_photos, under the container's PRESENT number,
//                   preset "Proof of loading" unless the call names another
//   bill_of_lading  shipment_forwarder_documents (never shipments.bl_number,
//                   which drives a payment flag)
//
// Registered from orders.js; authed through the greedy /api/v1/{proxy+} route.

const { v4: uuidv4 } = require('uuid');
const { GetObjectCommand, PutObjectCommand, HeadObjectCommand } = require('@aws-sdk/client-s3');
const { getSignedUrl: defaultGetSignedUrl } = require('@aws-sdk/s3-request-presigner');
const FC = require('../lib/forwarder-containers');
const CS = require('../lib/customs-steps');
const F = require('../lib/freight-quotes');
const poPortalEmail = require('../lib/po-portal-email');
const { escapeHtml, wrapEmail } = require('../lib/email-layout');
const { FREIGHT_CUSTOMS_ANSWER_TEMPLATE_KEY } = require('../lib/email-template-defaults');
const { isAccessDenied, explainRefusal } = require('../lib/portal-scan');
const { supplierKey } = require('../lib/payment-documents');
const { jportalSchema } = require('../lib/jportal');
const { sendEmail: defaultSendEmail } = require('./email-send');
const defaultLog = require('../lib/logger');

// The emails to a forwarder about a container (forwarder-container-routes.js NOTICE_TABLE,
// which requires this file): an answer to a customs file is one more of them.
const NOTICE_TABLE = 'freight_container_notices';
// What the email's subject says of the file and of our answer ({document} {answer}).
const ANSWER_SUBJECT = Object.freeze({
    draft_approved: ['draft customs entry', 'approved'],
    draft_declined: ['draft customs entry', 'declined'],
    entry_approved: ['customs entry', 'approved'],
    entry_changes: ['customs entry', 'changes needed'],
});

const ER_NO_SUCH_TABLE = 1146;
const ER_BAD_FIELD = 1054;
const ER_BAD_DB = 1049;
const ER_DUP_ENTRY = 1062;
const ER_LOCK_DEADLOCK = 1213;
const ISO = "'%Y-%m-%dT%H:%i:%sZ'";
const VIEW_SECONDS = 300;
const STAGE_SECONDS = 600;
const DEFAULT_PHOTO_PRESET = 'Proof of loading';
const LIST_LIMIT = 200;

const UPLOAD_REFUSAL_TEXT = Object.freeze({
    NO_SUCH_UPLOAD: 'That upload no longer exists.',
    WITHDRAWN: 'The forwarder took this file back.',
    NOT_SENT: 'This file has not been sent to us yet.',
    ALREADY_DECIDED: 'This file was already accepted or sent back.',
    NOT_THEIR_CONTAINER: 'This container is no longer that forwarder’s, so their file cannot be accepted. It can be dismissed.',
    NOT_THEIR_DUTY: 'This forwarder no longer does the part of the job this file is about, so it cannot be accepted. It can be dismissed.',
    CLIENT_TOO_OLD: 'This page is older than what the forwarder sent, so it cannot show it. Reload ShipLine, then decide.',
    FILE_UNAVAILABLE: 'The forwarder’s file could not be read from the portal. Send it back and ask for it again.',
    FILE_NOT_ITS_TYPE: 'The file is not the kind of file it was sent as. Send it back.',
    FILE_SIZE_CHANGED: 'The file is not the size the portal recorded. Send it back and ask for it again.',
    FILE_TOO_LARGE: 'The file is too large for its kind. Send it back.',
    FILE_CHANGED: 'The upload changed while it was being accepted. Reload and look again.',
    MRN_REQUIRED: 'Confirm this customs entry’s MRN to approve it: 18 letters and digits, as read off the document. If this page has no MRN field, reload ShipLine.',
    BAD_MRN: 'That is not an MRN: 18 letters and digits, such as 26GB1A2B3C4D5E6F7G.',
    NO_FILING_NAME: 'This forwarder has no name to file an invoice under. Send it back, or fix the forwarder on the Forwarders list.',
    FILING_NAME_CLASH: 'The name this invoice would be filed under is that of a supplier with goods on this container, so it would be taken for theirs. Send it back, or upload it by hand in the INVOICES tab.',
    DUPLICATE_DOCUMENT: 'A file of this name and size is already on this shipment.',
    NO_SUCH_FORWARDER: 'That forwarder is not on the Forwarders list any more. Pick another.',
    NOT_UPLOADED: 'The file did not arrive. Add it again.',
    RETRY: 'The container was busy. Try again.',
});
const NOT_MIGRATED = { error: 'The forwarder container page is not set up on this server yet: its tables have not been migrated.', code: 'NOT_MIGRATED' };
const PORTAL_UNAVAILABLE = { error: 'What forwarders send cannot be read on this server: the portal’s tables are not here.', code: 'PORTAL_UNAVAILABLE' };

class Refusal extends Error {
    constructor(status, code, extra, error) {
        super(error || UPLOAD_REFUSAL_TEXT[code] || code);
        this.status = status;
        this.body = { error: error || UPLOAD_REFUSAL_TEXT[code] || code, code, ...(extra || {}) };
    }
}
const refuse = (code, allowedNext = ['reload'], extra = {}, status = 409) => new Refusal(status, code, { allowedNext, ...extra });
const gateRefusal = no => new Refusal(no.status, no.code, { allowedNext: no.allowedNext, ...(no.kind ? { kind: no.kind } : {}) });
// A missing table here is the portal's, unless MySQL names one of ours (a server whose own
// migration has not run answers NOT_MIGRATED).
const OWN_TABLES = /shipment_forwarder_documents|shipment_payment_documents|container_photos|payment_extras/i;
const portalMissing = e => Boolean(e) && (e.errno === ER_NO_SUCH_TABLE || e.errno === ER_BAD_DB) && !OWN_TABLES.test(String(e.sqlMessage || e.message || ''));

const UPLOAD_COLUMNS = `u.id, u.shipment_id, u.container_ref, u.forwarder_id, u.kind, u.user_email, u.user_name, u.filename, u.content_type, u.file_size,
        u.final_key, u.s3_etag, u.note, u.upload_status, u.review_status, u.decided_note, u.decided_by, u.filed_key, u.filed_id,
        DATE_FORMAT(u.sent_at, ${ISO}) AS sent_at_iso, DATE_FORMAT(u.decided_at, ${ISO}) AS decided_at_iso, DATE_FORMAT(u.withdrawn_at, ${ISO}) AS withdrawn_at_iso`;
// With whose it is: the portal's own view saying what that forwarder holds on the container now
// (a full row: the freight holder's 'booking' / 'container', or since 2026-11-24 a delivery or
// customs holder's 'duty'). `theirs` is then: it still holds the duty the file's kind belongs to.
// `fd`: the document an accepted bill of lading or customs file was filed as (one at most:
// forwarder_upload_id is unique there), for the MRN confirmed at its approval.
const UPLOAD_FROM = jp => `FROM ${jp}.forwarder_uploads u
           LEFT JOIN portal_forwarder_containers_v c
                  ON c.shipment_id = u.shipment_id AND c.forwarder_id = u.forwarder_id AND c.link_source IN ('booking', 'container', 'duty')
           LEFT JOIN forwarders f ON f.id = u.forwarder_id
           LEFT JOIN shipment_forwarder_documents fd ON fd.forwarder_upload_id = u.id`;
const UPLOAD_SELECT = jp => `SELECT ${UPLOAD_COLUMNS}, f.name AS forwarder_name, (c.shipment_id IS NOT NULL) AS theirs,
        c.does_freight, c.does_delivery, c.does_customs, fd.reference AS filed_reference ${UPLOAD_FROM(jp)}`;

/**
 * A customs file's MRN, as far as it is known: the one confirmed when it was approved (on the
 * document it was filed as: `filed_reference`), else the one the forwarder typed with an entry
 * when the portal still asked for it. Null for any other kind, and until one is confirmed.
 */
function referenceOf(row) {
    if (!row || !CS.isCustomsKind(row.kind)) return null;
    const typed = FC.uploadReference(row);
    return row.filed_reference || (typed && typed.reference) || null;
}

const STATE_OF = Object.freeze({ open: 'open', received: 'received', rejected: 'rejected', withdrawn: 'withdrawn', not_sent: 'not_sent' });

/**
 * An upload as ShipLine shows it. Never a storage key. `held`: the duties its forwarder holds
 * on the container (by default, what the joined view row says).
 */
function uploadJson(row, held = FC.dutiesOfFlags(row)) {
    const state = STATE_OF[FC.uploadReviewState(row)];
    const theirs = FC.kindAllowed(row.kind, held);
    // A customs file's MRN: confirmed at its approval, else as the forwarder typed it when
    // the portal still asked (an entry's note was then its MRN, and is not shown as a note).
    const typed = FC.uploadReference(row);
    return {
        id: Number(row.id),
        kind: row.kind,
        shipmentId: Number(row.shipment_id),
        forwarderId: Number(row.forwarder_id),
        forwarderName: row.forwarder_name || null,
        filename: row.filename,
        contentType: row.content_type || null,
        fileSize: Number(row.file_size),
        note: typed ? null : (row.note || null),
        reference: referenceOf(row),
        byName: row.user_name || null,
        byEmail: row.user_email || null,
        sentAt: row.sent_at_iso || null,
        state,
        waiting: state === 'open',
        // Its forwarder still holds the duty this kind of file belongs to: it can be accepted. Otherwise only dismissed.
        theirs,
        actionable: state === 'open' && theirs,
        // What its forwarder holds on the container now.
        duties: held,
        decidedNote: row.decided_note || null,
        decidedBy: row.decided_by || null,
        decidedAt: row.decided_at_iso || null,
        filedId: row.filed_id == null ? null : Number(row.filed_id),
    };
}

const GROUP_OF = Object.freeze({ invoice: 'invoice', loading_photo: 'loadingPhotos', bill_of_lading: 'billOfLading', customs_draft: 'customsDraft', customs_entry: 'customsEntry' });

const noFiles = () => Object.fromEntries(Object.values(GROUP_OF).map(group => [group, []]));

/**
 * The files forwarders sent for a container, as the FORWARDER tab shows them.
 * `duties`: who holds what on the container now (dutiesOf), which is what says
 * whose a file still is here, not the view's row.
 * → { unavailable, byForwarder, strays }:
 *   byForwarder  Map of forwarder id → { invoice, loadingPhotos, billOfLading, customsDraft, customsEntry }
 *                for every forwarder that HOLDS A DUTY on the container: what it
 *                sent, newest first, whatever became of it. A file of a kind its
 *                forwarder no longer holds the duty for is here too, not actionable.
 *   strays       undecided files of a forwarder that holds NOTHING on the
 *                container now: they can be dismissed, never accepted.
 */
async function readUploads(conn, shipmentId, duties, env = process.env) {
    const out = { unavailable: false, byForwarder: new Map(), strays: [] };
    let rows;
    try {
        [rows] = await conn.query(
            `${UPLOAD_SELECT(jportalSchema(env))} WHERE u.shipment_id = ? AND u.upload_status = 'sent' ORDER BY u.id DESC LIMIT 400`,
            [shipmentId]
        );
    } catch (e) {
        if (!(e && (e.errno === ER_NO_SUCH_TABLE || e.errno === ER_BAD_DB))) throw e;
        return { ...out, unavailable: true };
    }
    for (const row of rows) {
        const fid = Number(row.forwarder_id);
        const held = FC.heldBy(duties, fid);
        const json = uploadJson(row, held);
        if (held.length) {
            if (!out.byForwarder.has(fid)) out.byForwarder.set(fid, noFiles());
            if (GROUP_OF[row.kind]) out.byForwarder.get(fid)[GROUP_OF[row.kind]].push(json);
        } else if (json.waiting) {
            out.strays.push(json);
        }
    }
    return out;
}

/** The file of customsSteps an upload (as uploadJson gives it) is; null when it is not one. */
function customsFileOf(upload) {
    if (!upload || !CS.isCustomsKind(upload.kind)) return null;
    const state = upload.state === 'open' ? 'waiting' : upload.state === 'received' ? 'approved' : upload.state === 'rejected' ? 'returned' : null;
    return state ? { id: upload.id, source: 'upload', kind: upload.kind, state, at: upload.sentAt || null, reference: upload.reference || null } : null;
}

/** The file of customsSteps a paper our team added (as documentJson gives it) is; null when it is not a step. */
function customsFileOfPaper(doc) {
    const state = doc && CS.isCustomsKind(doc.kind) ? CS.DOCUMENT_STATE[doc.review] : null;
    return state ? { id: doc.id, source: 'document', kind: doc.kind, state, at: doc.createdAt || null, reference: doc.reference || null } : null;
}

/** Everything of one forwarder that is a file of its customs entry: what it uploaded, and what our team added for it. */
function customsFilesOf(files, papers) {
    const uploads = [...((files && files.customsDraft) || []), ...((files && files.customsEntry) || [])];
    return [...uploads.map(customsFileOf), ...(papers || []).map(customsFileOfPaper)].filter(Boolean);
}

/**
 * Where a forwarder's customs entry stands on a container: the two steps of
 * src/lib/customs-steps.js, from its uploads as readUploads lists them
 * ({ customsDraft, customsEntry }) and the papers our team added for it
 * (`papers`: documentJson rows of that forwarder).
 */
function customsOf(files, papers = []) {
    return CS.customsSteps(customsFilesOf(files, papers));
}

/**
 * Says on each of those files which one of its step it is (`round`: 1 for the
 * first that came, 2 for the corrected draft or the amended entry), counted
 * over the uploads and the added papers together. Writes on the rows given.
 */
function stampRounds(files, papers = []) {
    const rounds = CS.roundsOf(customsFilesOf(files, papers));
    for (const u of [...((files && files.customsDraft) || []), ...((files && files.customsEntry) || [])]) {
        if (rounds.has(`upload:${u.id}`)) u.round = rounds.get(`upload:${u.id}`);
    }
    for (const d of papers || []) {
        if (rounds.has(`document:${d.id}`)) d.round = rounds.get(`document:${d.id}`);
    }
}

/**
 * The same steps, read for one forwarder alone (the container email, which
 * reads no other file). Null when the portal's tables are not on this server:
 * the email then asks for the draft and the entry, as it always did.
 */
async function customsStepsFor(conn, shipmentId, forwarderId, env = process.env) {
    try {
        const [rows] = await conn.query(
            `SELECT u.id, u.kind, u.note, u.upload_status, u.review_status, DATE_FORMAT(u.sent_at, ${ISO}) AS sent_at_iso, fd.reference AS filed_reference
               FROM ${jportalSchema(env)}.forwarder_uploads u
               LEFT JOIN shipment_forwarder_documents fd ON fd.forwarder_upload_id = u.id
              WHERE u.shipment_id = ? AND u.forwarder_id = ? AND u.kind IN (?) AND u.upload_status = 'sent'`,
            [shipmentId, forwarderId, CS.CUSTOMS_KINDS]
        );
        const [papers] = await conn.query(
            `SELECT d.id, d.kind, d.reference, d.review_status, d.forwarder_upload_id, d.deleted_at, DATE_FORMAT(d.created_at, ${ISO}) AS created_at_iso
               FROM shipment_forwarder_documents d
              WHERE d.shipment_id = ? AND d.forwarder_id = ? AND d.kind IN (?) AND d.deleted_at IS NULL AND d.review_status IS NOT NULL`,
            [shipmentId, forwarderId, CS.CUSTOMS_KINDS]
        );
        return CS.customsSteps([...rows.map(CS.fileOfRow), ...papers.map(CS.fileOfDocument)].filter(Boolean));
    } catch (e) {
        if (!(e && (e.errno === ER_NO_SUCH_TABLE || e.errno === ER_BAD_DB))) throw e;
        return null;
    }
}

const DOCUMENT_COLUMNS = `d.id, d.shipment_id, d.forwarder_id, d.forwarder_name, d.kind, d.reference, d.filename, d.public_url, d.content_type, d.file_size,
        d.forwarder_upload_id, d.uploaded_by_email, d.accepted_by_email, d.deleted_at, DATE_FORMAT(d.created_at, ${ISO}) AS created_at_iso,
        d.review_status, d.decided_note, d.decided_by_email, DATE_FORMAT(d.decided_at, ${ISO}) AS decided_at_iso`;
/**
 * A customs draft or entry our team added by hand is a step of the entry, answered like an
 * upload (2026-12-01_31): 'open' (waiting for our answer) | 'approved' | 'returned'. Null for
 * anything that is not one: another kind, a paper accepted from the portal (its upload holds
 * the answer), and one added before papers were steps.
 */
const reviewOf = d => (d.forwarder_upload_id == null && CS.isCustomsKind(d.kind) && CS.DOCUMENT_STATE[d.review_status] ? d.review_status : null);
/**
 * Who may remove a filed document, of those who may decide: any of them a bill
 * of lading (the user, 2026-11-30); any other kind, only an admin or whoever
 * accepted it, or added it (our team's own have that in accepted_by_email).
 * What the tab offers (`canRemove`) and what DELETE allows.
 */
const mayRemoveDocument = (d, actor) => Boolean(actor) && FC.mayDecide(actor.userType)
    && (d.kind === 'bill_of_lading' || actor.userType === 'admin' || (Boolean(actor.email) && actor.email === d.accepted_by_email));
const documentJson = (d, actor) => ({
    id: Number(d.id),
    kind: d.kind,
    // Accepted from the portal, or added by our team (accepted_by_email is then who added it).
    source: d.forwarder_upload_id == null ? 'staff' : 'portal',
    // A customs draft's or entry's MRN, as confirmed when it was approved; null for every other kind.
    reference: d.reference || null,
    forwarderId: d.forwarder_id == null ? null : Number(d.forwarder_id),
    forwarderName: d.forwarder_name || null,
    filename: d.filename,
    url: d.public_url,
    contentType: d.content_type || null,
    fileSize: Number(d.file_size),
    uploadedByEmail: d.uploaded_by_email || null,
    acceptedByEmail: d.accepted_by_email || null,
    createdAt: d.created_at_iso || null,
    canRemove: mayRemoveDocument(d, actor),
    // Where it stands as a step of the customs entry, and our answer; null when it is not one.
    review: reviewOf(d),
    decidedNote: reviewOf(d) ? (d.decided_note || null) : null,
    decidedBy: reviewOf(d) ? (d.decided_by_email || null) : null,
    decidedAt: reviewOf(d) ? (d.decided_at_iso || null) : null,
});

/** A container's filed forwarder documents (its bills of lading), newest first. */
async function readDocuments(conn, shipmentId, actor) {
    const [rows] = await conn.query(
        `SELECT ${DOCUMENT_COLUMNS} FROM shipment_forwarder_documents d WHERE d.shipment_id = ? AND d.deleted_at IS NULL ORDER BY d.id DESC`,
        [shipmentId]
    );
    return rows.map(d => documentJson(d, actor));
}

/**
 * What forwarders uploaded, across containers, for the Freight page's list:
 * what waits on a container still theirs (the default), or everything sent.
 * → rows shaped like a proposal's row of that list, `kind` the upload's.
 */
async function listUploads(conn, all, env = process.env) {
    const jp = jportalSchema(env);
    const [rows] = await conn.query(
        `SELECT ${UPLOAD_COLUMNS}, f.name AS forwarder_name, (c.shipment_id IS NOT NULL) AS theirs,
                c.does_freight, c.does_delivery, c.does_customs,
                COALESCE(c.reference, s.reference, u.container_ref) AS reference, COALESCE(c.mode, s.mode) AS mode
           ${UPLOAD_FROM(jp)}
           LEFT JOIN shipments s ON s.id = u.shipment_id
          WHERE u.upload_status = 'sent'${all ? '' : " AND u.review_status = 'open' AND c.shipment_id IS NOT NULL"}
          ORDER BY u.id DESC
          LIMIT ${LIST_LIMIT}`
    );
    const out = [];
    for (const r of rows) {
        const u = uploadJson(r);
        // "Still theirs" needs the kind's duty, which the SQL above cannot say: a waiting
        // file of a company that has since lost that duty is listed only with `all`.
        if (!all && !u.actionable) continue;
        out.push({
            kind: u.kind, id: u.id, shipmentId: u.shipmentId, reference: r.reference || null, mode: r.mode || null,
            forwarderId: u.forwarderId, forwarderName: u.forwarderName, duties: u.duties,
            status: u.state === 'open' ? 'pending' : u.state === 'received' ? 'applied' : u.state,
            waiting: u.waiting, live: true, theirs: u.theirs, actionable: u.actionable,
            filename: u.filename, fileSize: u.fileSize, requested: {},
            byName: u.byName, byEmail: u.byEmail, at: u.sentAt, decidedAt: u.decidedAt,
        });
    }
    return out;
}

function registerForwarderUploadRoutes(app, deps) {
    const {
        withConnection, recordAudit, s3, poBucket, publicS3Url,
        ready = async () => {},
        // The usual background read of a filed invoice, after the response.
        startExtraction = () => {},
        // The AI report on an accepted customs draft or entry (customs-entry-routes.js), after the response.
        startCustomsCheck = () => {},
        // A shipment payment document as the invoice routes answer it.
        documentJson: invoiceJson = d => ({ id: d.id, filename: d.filename }),
        getSignedUrl = defaultGetSignedUrl,
        // The email that tells a forwarder our answer to a customs file (`notify`): the
        // stored template, else its in-code default.
        sendEmail = defaultSendEmail,
        getEmailTemplate = async () => ({ subject: null, bodyHtml: '' }),
        renderTemplate = (str, vars) => (str == null ? str : String(str).replace(/\{(\w+)\}/g, (m, k) => (vars[k] != null ? String(vars[k]) : m))),
        log = defaultLog,
        env = process.env,
    } = deps;
    const portalBucket = () => env.PI_UPLOADS_BUCKET || process.env.PI_UPLOADS_BUCKET || null;
    const jp = () => jportalSchema(env);

    /**
     * Our answer to a customs file, emailed to its forwarder's contacts: the answer, our
     * note, what to do next and the button to the container's page. Called once the
     * decision is committed. It never throws and never undoes the decision: the caller is
     * told what became of the email. No connection is held while it is sent.
     *   answer  customs-steps answerOf: draft_approved | draft_declined | entry_approved | entry_changes
     * → { status: 'sent' | 'failed' | 'skipped', to: [address], reason: string | null }
     */
    //   uploadId | documentId  the file: one the forwarder uploaded, or a paper our team added for it
    async function tellForwarder(req, { uploadId = null, documentId = null, answer, note }) {
        const skipped = reason => ({ status: 'skipped', to: [], reason });
        const words = ANSWER_SUBJECT[answer];
        if (!words) return skipped('NOT_A_CUSTOMS_FILE');
        let to = [];
        try {
            const base = poPortalEmail.portalBaseOf(env);
            if (!base) return skipped('PORTAL_URL_UNSET');
            const found = await withConnection(async (conn) => {
                const row = uploadId != null ? await paperOfUpload(conn, uploadId) : await paperOfDocument(conn, documentId);
                if (!row) return null;
                const [contacts] = await conn.query('SELECT email FROM forwarder_contacts WHERE forwarder_id = ? AND deleted_at IS NULL ORDER BY id ASC', [row.forwarder_id]);
                const [ships] = await conn.query('SELECT reference FROM shipments WHERE id = ?', [row.shipment_id]);
                return { row, contacts, reference: (ships[0] && ships[0].reference) || row.container_ref || String(row.shipment_id), tpl: await getEmailTemplate(conn, FREIGHT_CUSTOMS_ANSWER_TEMPLATE_KEY) };
            });
            if (!found) return skipped('NO_SUCH_FILE');
            const { row, contacts, reference, tpl } = found;
            // A file whose company does not handle the customs here (any more) has no page to open: nobody is told.
            if (!row.theirs) return skipped('NOT_THEIR_DUTY');
            to = [...new Set(contacts.map(c => String(c.email || '').trim().toLowerCase()).filter(Boolean))];
            if (!to.length) return skipped('NO_CONTACTS');

            const vars = { forwarder: row.forwarder_name || '', containerName: reference, document: words[0], answer: words[1] };
            const subject = (renderTemplate(tpl.subject, vars) || `Container ${reference} – ${words[0]} ${words[1]}`).replace(/[\r\n]+/g, ' ').slice(0, 500);
            const escaped = Object.fromEntries(Object.entries(vars).map(([k, v]) => [k, escapeHtml(v)]));
            const html = wrapEmail({
                title: subject,
                bodyHtml: (renderTemplate(tpl.bodyHtml, escaped) || '') + F.customsAnswerBlockHtml({
                    answer, containerName: reference, filename: row.filename, mrn: row.mrn, note,
                    url: FC.containerUrl(base, row.shipment_id),
                }),
            });
            // On test, every email to an outside company goes to one mailbox instead (as invoice-decision-routes.js).
            const redirect = String(env.PI_NOTIFY_REDIRECT_TO || '').trim();
            const sent = await sendEmail({ kind: 'forwarder.customs_answer', to: redirect || to, subject: redirect ? `[for ${to.join(', ')}] ${subject}` : subject, html });
            const reason = sent.ok ? null : [sent.reason, sent.detail].filter(Boolean).join(': ').slice(0, 300) || 'not sent';
            await withConnection(async (conn) => {
                if (sent.ok) {
                    // One more email to that forwarder about the container: the tab's "last emailed" says it.
                    await conn.query(
                        `INSERT INTO ${NOTICE_TABLE} (shipment_id, shipment_reference, forwarder_id, send_key, status, sent_to, subject, front_message_uid, sent_by_email, sent_at)
                         VALUES (?, ?, ?, ?, 'sent', ?, ?, ?, ?, UTC_TIMESTAMP())`,
                        [row.shipment_id, reference, row.forwarder_id, uuidv4(), JSON.stringify(to), subject, sent.messageId || null, req.userEmail || null]
                    );
                }
                await recordAudit(conn, {
                    entityType: uploadId != null ? 'forwarder_upload' : 'shipment_forwarder_document', entityId: uploadId != null ? uploadId : documentId,
                    action: sent.ok ? 'answer_emailed' : 'answer_email_failed', before: null,
                    after: { answer, to, subject, ...(sent.ok ? { messageId: sent.messageId || null } : { reason }) },
                    userEmail: req.userEmail || null,
                });
            }).catch(e => log.warn('[forwarder-uploads] the answer’s email was not recorded', { uploadId, documentId, error: e.message }));
            return sent.ok ? { status: 'sent', to, reason: null } : { status: 'failed', to, reason };
        } catch (e) {
            log.warn('[forwarder-uploads] the answer could not be emailed', { uploadId, documentId, answer, error: e.message });
            return { status: 'failed', to, reason: 'The email could not be prepared.' };
        }
    }
    // What that email needs of a file, whichever row holds it. `theirs`: its company handles
    // the customs of the container now, as the portal's own view has it.
    async function paperOfUpload(conn, id) {
        const row = await readOne(conn, id);
        if (!row) return null;
        return {
            shipment_id: Number(row.shipment_id), forwarder_id: Number(row.forwarder_id), forwarder_name: row.forwarder_name || '', filename: row.filename,
            container_ref: row.container_ref || null, mrn: referenceOf(row), theirs: FC.kindAllowed(row.kind, FC.dutiesOfFlags(row)),
        };
    }
    async function paperOfDocument(conn, id) {
        const [rows] = await conn.query(
            `SELECT d.shipment_id, d.forwarder_id, d.kind, d.filename, d.reference, d.shipment_reference, COALESCE(f.name, d.forwarder_name) AS forwarder_name,
                    c.does_freight, c.does_delivery, c.does_customs
               FROM shipment_forwarder_documents d
               LEFT JOIN forwarders f ON f.id = d.forwarder_id
               LEFT JOIN portal_forwarder_containers_v c
                      ON c.shipment_id = d.shipment_id AND c.forwarder_id = d.forwarder_id AND c.link_source IN ('booking', 'container', 'duty')
              WHERE d.id = ? AND d.deleted_at IS NULL`,
            [id]
        );
        const row = rows[0];
        if (!row) return null;
        return {
            shipment_id: Number(row.shipment_id), forwarder_id: Number(row.forwarder_id), forwarder_name: row.forwarder_name || '', filename: row.filename,
            container_ref: row.shipment_reference || null, mrn: row.reference || null, theirs: FC.kindAllowed(row.kind, FC.dutiesOfFlags(row)),
        };
    }
    /** `notify` on a decision of a customs file: is the forwarder to be emailed our answer? */
    const wantsEmail = (body, kind) => Boolean(body) && body.notify === true && CS.isCustomsKind(kind);

    const route = (label, fn) => async (req, res) => {
        try {
            await ready();
            await fn(req, res);
        } catch (e) {
            if (res.headersSent) return;
            if (e instanceof Refusal) return res.status(e.status).json(e.body);
            if (portalMissing(e)) return res.status(503).json(PORTAL_UNAVAILABLE);
            if (e && e.errno === ER_NO_SUCH_TABLE) return res.status(503).json(NOT_MIGRATED);
            // The answer's columns on a forwarder document (2026-12-01_31) are not on this server yet.
            if (e && e.errno === ER_BAD_FIELD && /review_status|decided_/i.test(String(e.sqlMessage || e.message || ''))) return res.status(503).json(NOT_MIGRATED);
            log.error(`[${label}]`, e);
            res.status(500).json({ error: 'An internal error occurred.' });
        }
    };
    const mustDecide = (req) => {
        if (!FC.mayDecide(req.userType)) {
            throw new Refusal(403, 'CANNOT_DECIDE', null, 'Your role cannot decide what a forwarder sends: admin and standard users do.');
        }
    };
    const actorOf = req => ({ email: req.userEmail || null, userType: req.userType });
    /**
     * The MRN an approval keeps a customs file under (FC.approvalReference): `reference` as
     * the person approving confirmed it, else one already held for the file (`held`: a
     * { reference } of FC.uploadReference, a string, or nothing). Null for a file kept with
     * none. Refuses an entry approved with none, and anything that is not an MRN.
     */
    const confirmedReference = (kind, body, held) => {
        const typed = held && typeof held === 'object' ? held.reference : held;
        const out = FC.approvalReference({ kind, given: (body || {}).reference, typed });
        if (out.problem) throw new Refusal(400, out.problem === 'missing' ? 'MRN_REQUIRED' : 'BAD_MRN', { field: 'reference' });
        return out.reference;
    };
    const idOf = (req) => {
        const id = Number(req.params.id);
        if (!Number.isSafeInteger(id) || id <= 0) throw new Refusal(400, 'BAD_FIELD', { field: 'id' }, 'Not an id.');
        return id;
    };

    const readOne = async (conn, id) => (await conn.query(`${UPLOAD_SELECT(jp())} WHERE u.id = ?`, [id]))[0][0] || null;
    const lockOne = async (conn, id) => (await conn.query(`SELECT ${UPLOAD_COLUMNS} FROM ${jp()}.forwarder_uploads u WHERE u.id = ? FOR UPDATE`, [id]))[0][0] || null;

    async function inTransaction(conn, fn) {
        await conn.beginTransaction();
        try {
            const out = await fn();
            await conn.commit();
            return out;
        } catch (e) {
            await conn.rollback().catch(() => {});
            throw e;
        }
    }
    // The legacy order route locks in another order: a deadlock is tried once more.
    async function inDecision(conn, fn) {
        for (let attempt = 1; ; attempt++) {
            try {
                return await inTransaction(conn, fn);
            } catch (e) {
                if (!e || e.errno !== ER_LOCK_DEADLOCK) throw e;
                if (attempt >= 2) throw new Refusal(503, 'RETRY', { allowedNext: ['retry'] });
            }
        }
    }

    // What an upload was filed as, by the id on its row; null when that was removed since.
    async function filedOf(conn, row, by = 'id') {
        const key = by === 'id' ? row.filed_id : row.id;
        if (key == null) return null;
        if (row.kind === 'invoice') {
            const [rows] = await conn.query(`SELECT * FROM shipment_payment_documents WHERE ${by === 'id' ? 'id' : 'forwarder_upload_id'} = ?`, [key]);
            return rows[0] && !rows[0].deleted_at ? { as: 'invoice', id: Number(rows[0].id), document: invoiceJson(rows[0]) } : null;
        }
        if (row.kind === 'loading_photo') {
            const [rows] = await conn.query(`SELECT id, filename, deleted_at FROM container_photos WHERE ${by === 'id' ? 'id' : 'forwarder_upload_id'} = ?`, [key]);
            return rows[0] && !rows[0].deleted_at ? { as: 'photo', id: Number(rows[0].id) } : null;
        }
        const [rows] = await conn.query(`SELECT ${DOCUMENT_COLUMNS} FROM shipment_forwarder_documents d WHERE d.${by === 'id' ? 'id' : 'forwarder_upload_id'} = ?`, [key]);
        return rows[0] && !rows[0].deleted_at ? { as: 'document', id: Number(rows[0].id), document: documentJson(rows[0], null) } : null;
    }

    // ── GET /api/v1/forwarder-uploads/:id/file ──────────────────────────────
    app.get('/api/v1/forwarder-uploads/:id(\\d+)/file', route('GET /forwarder-uploads/:id/file', async (req, res) => {
        const id = idOf(req);
        const bucket = portalBucket();
        if (!bucket) throw new Refusal(500, 'NOT_CONFIGURED', null, 'PI_UPLOADS_BUCKET env var not configured.');
        const row = await withConnection(conn => readOne(conn, id));
        if (!row || row.upload_status !== 'sent' || !row.final_key) throw new Refusal(404, 'NOT_FOUND', null, 'Upload not found.');
        // The portal's virus scan (src/lib/portal-scan.js): a file it has not cleared is refused
        // by the bucket, so say why rather than hand out a link that answers 403. Any other
        // error here is left to the link itself, as before.
        try {
            await s3.send(new HeadObjectCommand({ Bucket: bucket, Key: row.final_key }));
        } catch (e) {
            if (isAccessDenied(e)) {
                const scan = await explainRefusal(s3, bucket, row.final_key);
                throw new Refusal(scan.status, scan.body.code, { allowedNext: ['reload'] }, scan.body.error);
            }
        }
        const url = await getSignedUrl(s3, new GetObjectCommand({
            Bucket: bucket, Key: row.final_key,
            ResponseContentType: row.content_type || 'application/octet-stream',
            ResponseContentDisposition: 'inline',
        }), { expiresIn: VIEW_SECONDS });
        res.json({ url, filename: row.filename, contentType: row.content_type || null, expiresIn: VIEW_SECONDS });
    }));

    // ── POST /api/v1/forwarder-uploads/:id/accept ───────────────────────────
    app.post('/api/v1/forwarder-uploads/:id(\\d+)/accept', route('POST /forwarder-uploads/:id/accept', async (req, res) => {
        mustDecide(req);
        const id = idOf(req);
        const actor = actorOf(req);
        const bucket = portalBucket();
        if (!bucket || !poBucket) throw new Refusal(500, 'NOT_CONFIGURED', null, 'PI_UPLOADS_BUCKET / PO_DOCS_BUCKET not configured.');
        const preset = typeof (req.body || {}).preset === 'string' && req.body.preset.trim() ? req.body.preset.trim().slice(0, 100) : DEFAULT_PHOTO_PRESET;
        // A few words beside "Approved", for the forwarder: kept only with a customs draft or entry.
        const approvalNote = FC.cleanNote((req.body || {}).note) || null;
        if (approvalNote && approvalNote.length > FC.NOTE_MAX) {
            throw new Refusal(400, 'NOTE_TOO_LONG', { field: 'note' }, `The note must be ${FC.NOTE_MAX} characters or fewer.`);
        }

        // 1. The rules, before anything is read from S3.
        const first = await withConnection(async (conn) => {
            const row = await readOne(conn, id);
            if (row && row.upload_status === 'sent' && row.review_status === 'received') {
                return { replay: { filed: await filedOf(conn, row), upload: uploadJson(row), replayed: true } };
            }
            return { row };
        });
        if (first.replay) return res.json(first.replay);
        const row = first.row;
        // A kind of file from after 2026-11-24 (a draft customs entry) is decided only by a
        // ShipLine that NAMES it: a build from before it has no words for it, and must not
        // file it (or, below, send it back) unseen.
        if (row && !FC.clientKnowsKind(row.kind, (req.body || {}).kind)) throw refuse('CLIENT_TOO_OLD', ['reload']);
        // Whose it is, as the portal's view has it now; asked again under the locks below.
        const early = FC.uploadGate({ row, duties: row ? FC.dutiesFromFlags(row) : null, action: 'accept' });
        if (early) throw gateRefusal(early);
        // A customs file's MRN is confirmed by whoever approves it (`reference`: the check's
        // reading of the document, confirmed or corrected). The submitted entry is kept under
        // one: an approval with none, or with something that is not one, is refused here,
        // before anything is copied.
        confirmedReference(row.kind, req.body, FC.uploadReference(row));

        // Received by a request that ran beside this one: theirs stands, and this caller is told what it filed.
        const toldWhatWasFiled = async () => {
            const again = await withConnection(async (conn) => {
                const now = await readOne(conn, id);
                return { now, filed: now ? await filedOf(conn, now, 'upload') : null };
            });
            if (!again.filed) throw refuse('ALREADY_DECIDED');
            return res.json({ filed: again.filed, upload: uploadJson(again.now), replayed: true });
        };
        const receivedAlready = r => Boolean(r) && r.upload_status === 'sent' && r.review_status === 'received';

        // 2. Where our copy goes (made once, kept), then the copy itself, outside any transaction.
        // The row is read again here, locked: the first read was a plain one, and nothing is
        // copied for a file taken back or decided since.
        const filedKey = await withConnection(conn => inTransaction(conn, async () => {
            const locked = await lockOne(conn, id);
            if (!locked) throw refuse('NO_SUCH_UPLOAD', ['reload'], {}, 404);
            if (receivedAlready(locked)) return null;
            const gone = FC.uploadGate({ row: locked, duties: null, action: 'reject' });
            if (gone) throw gateRefusal(gone);
            if (locked.filed_key) return locked.filed_key;
            const key = FC.filedKeyFor({ kind: locked.kind, random: uuidv4(), filename: locked.filename, contentType: locked.content_type });
            await conn.query(`UPDATE ${jp()}.forwarder_uploads SET filed_key = ? WHERE id = ? AND filed_key IS NULL`, [key, id]);
            return key;
        }));
        if (filedKey === null) return toldWhatWasFiled();
        let bytes;
        try {
            const obj = await s3.send(new GetObjectCommand({ Bucket: bucket, Key: row.final_key }));
            const cap = (FC.UPLOAD_RULES[row.kind] || { maxBytes: 0 }).maxBytes;
            if (Number(obj.ContentLength) > cap) {
                if (obj.Body && typeof obj.Body.destroy === 'function') obj.Body.destroy();
                throw refuse('FILE_TOO_LARGE', ['reject']);
            }
            bytes = Buffer.from(await obj.Body.transformToByteArray());
        } catch (e) {
            if (e instanceof Refusal) throw e;
            if (isAccessDenied(e)) {
                const scan = await explainRefusal(s3, bucket, row.final_key);
                throw new Refusal(scan.status, scan.body.code, { allowedNext: ['reload'] }, scan.body.error);
            }
            log.warn('[POST /forwarder-uploads/:id/accept] the file could not be read', { id, error: e.message });
            throw refuse('FILE_UNAVAILABLE', ['reject']);
        }
        const wrong = FC.uploadFileRefusal({ row, bytes });
        if (wrong) throw refuse(wrong, ['reject']);
        const shownName = filedKey.slice(filedKey.lastIndexOf('/') + 1);
        await s3.send(new PutObjectCommand({
            Bucket: poBucket, Key: filedKey, Body: bytes, ContentType: row.content_type,
            ContentDisposition: `inline; filename="${shownName}"`,
        }));

        // 3. One transaction under the locks.
        const { lockOwnership } = require('./forwarder-container-routes');
        const out = await withConnection(conn => inDecision(conn, async () => {
            const { shipment, duties, forwarders } = await lockOwnership(conn, Number(row.shipment_id));
            const locked = await lockOne(conn, id);
            // Received meanwhile by a request that held these locks first: theirs stands, and
            // this caller is told what it filed (the row's lock is what serialises two accepts).
            if (receivedAlready(locked)) return { duplicate: true };
            // Its forwarder holds, on the locked rows, the duty this kind of file belongs to.
            const no = FC.uploadGate({ row: locked, duties, action: 'accept' });
            if (no) throw gateRefusal(no);
            // Whose file it is: the company that sent it, which the gate has just found still holds that duty.
            const owner = { forwarderId: Number(locked.forwarder_id) };
            const forwarder = forwarders.get(owner.forwarderId) || null;
            // Both are fixed once the row is sent: a second line of defence.
            if (locked.final_key !== row.final_key || (locked.s3_etag || null) !== (row.s3_etag || null) || locked.filed_key !== filedKey) throw refuse('FILE_CHANGED', ['reload']);

            const reference = shipment.reference || String(shipment.id);
            // The file's own reference number: a customs draft's or entry's MRN, as this approval confirmed it.
            const fileRef = confirmedReference(locked.kind, req.body, FC.uploadReference(locked));
            const filename = String(locked.filename || shownName).trim().slice(0, 200) || shownName;
            const uploader = locked.user_email || null;
            let filed;
            try {
                if (locked.kind === 'invoice') {
                    const [payees] = await conn.query(
                        'SELECT ex.supplier_name FROM payment_extras ex WHERE ex.shipment_id = ? AND ex.forwarder_id = ? AND ex.deleted_at IS NULL ORDER BY ex.id DESC LIMIT 20',
                        [shipment.id, owner.forwarderId]
                    );
                    const name = FC.filingName({ payeeNames: payees.map(p => p.supplier_name), listName: forwarder && forwarder.name });
                    if (!name) throw refuse('NO_FILING_NAME', ['reject']);
                    const [onBoard] = await conn.query(
                        `SELECT DISTINCT o.supplier AS name FROM orders o
                          WHERE o.deleted_at IS NULL AND o.status <> 'DESTROYED' AND o.supplier IS NOT NULL AND o.supplier <> ''
                            AND (o.shipment_id = ? OR o.id IN (SELECT sl.order_id FROM shipment_lines sl WHERE sl.shipment_id = ?))`,
                        [shipment.id, shipment.id]
                    );
                    if (FC.filingNameClash(name, onBoard.map(o => o.name))) throw refuse('FILING_NAME_CLASH', ['reject'], { name });
                    const [dupes] = await conn.query(
                        'SELECT id FROM shipment_payment_documents WHERE deleted_at IS NULL AND filename = ? AND file_size = ? AND shipment_id = ? LIMIT 1',
                        [filename, bytes.length, shipment.id]
                    );
                    if (dupes.length) throw refuse('DUPLICATE_DOCUMENT', ['reject'], { existingId: Number(dupes[0].id) });
                    const [ins] = await conn.query(
                        `INSERT INTO shipment_payment_documents
                            (shipment_id, shipment_reference, supplier_name, supplier_key, payment_id, doc_kind,
                             filename, s3_key, public_url, content_type, file_size, notes, extract_status, uploaded_by_email, forwarder_upload_id, forwarder_id)
                         VALUES (?, ?, ?, ?, NULL, 'balance_invoice', ?, ?, ?, ?, ?, ?, 'processing', ?, ?, ?)`,
                        [shipment.id, reference, name, supplierKey(name), filename, filedKey, publicS3Url(filedKey), locked.content_type, bytes.length,
                            `Uploaded by the forwarder on the supplier portal (forwarder upload ${id}).`, uploader, id, Number(owner.forwarderId)]
                    );
                    filed = { as: 'invoice', id: Number(ins.insertId) };
                    await recordAudit(conn, {
                        entityType: 'shipment_payment_document', entityId: filed.id, action: 'create', before: null,
                        after: { shipmentId: shipment.id, supplierName: name, forwarderId: Number(owner.forwarderId), filename, docKind: 'balance_invoice', fileSize: bytes.length, source: 'portal', forwarderUploadId: id, uploadedByEmail: uploader },
                        userEmail: actor.email,
                    });
                } else if (locked.kind === 'loading_photo') {
                    const description = (locked.note && String(locked.note).trim().slice(0, 1000)) || preset;
                    const [ins] = await conn.query(
                        `INSERT INTO container_photos
                            (container_kind, container_number, draft_container_id, container_name,
                             filename, s3_key, content_type, file_size, preset, description, uploaded_by_email, forwarder_upload_id)
                         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
                        ['booked', reference, null, null, filename, filedKey, locked.content_type, bytes.length, preset, description, uploader, id]
                    );
                    filed = { as: 'photo', id: Number(ins.insertId) };
                    await recordAudit(conn, {
                        entityType: 'container_photo', entityId: filed.id, action: 'create', before: null,
                        after: { container: reference, filename, preset, description, source: 'portal', forwarderUploadId: id },
                        userEmail: actor.email,
                    });
                } else {
                    const [ins] = await conn.query(
                        `INSERT INTO shipment_forwarder_documents
                            (shipment_id, shipment_reference, forwarder_id, forwarder_name, kind, filename, s3_key, public_url, content_type, file_size,
                             forwarder_upload_id, uploaded_by_email, accepted_by_email, reference)
                         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
                        // Kept as its own kind: a bill of lading, or (2026-11-24) an approved draft customs
                        // entry or the customs entry itself, with the MRN confirmed at this approval as `reference`.
                        [shipment.id, reference, Number(owner.forwarderId), (forwarder && forwarder.name) || null, locked.kind, filename, filedKey, publicS3Url(filedKey),
                            locked.content_type, bytes.length, id, uploader, actor.email || null, fileRef]
                    );
                    filed = { as: 'document', id: Number(ins.insertId) };
                    await recordAudit(conn, {
                        entityType: 'shipment_forwarder_document', entityId: filed.id, action: 'create', before: null,
                        after: { shipmentId: shipment.id, forwarderId: Number(owner.forwarderId), kind: locked.kind, filename, fileSize: bytes.length, forwarderUploadId: id, ...(fileRef ? { reference: fileRef } : {}) },
                        userEmail: actor.email,
                    });
                }
            } catch (e) {
                // Filed by a request that ran beside this one: theirs stands.
                if (e && e.errno === ER_DUP_ENTRY) return { duplicate: true };
                throw e;
            }
            // An approved customs file may carry a few words of ours, which its forwarder reads.
            const said = CS.isCustomsKind(locked.kind) ? approvalNote : null;
            const [done] = await conn.query(
                `UPDATE ${jp()}.forwarder_uploads
                    SET review_status = 'received', decided_by = ?, decided_at = UTC_TIMESTAMP(), decided_note = ?, filed_id = ?
                  WHERE id = ? AND upload_status = 'sent' AND review_status = 'open'`,
                [actor.email || 'shipline', said, filed.id, id]
            );
            // The row is locked, so this cannot miss; if it does, nothing is committed.
            if (done.affectedRows !== 1) throw new Error(`forwarder_uploads ${id} was not open at accept`);
            await recordAudit(conn, {
                entityType: 'forwarder_upload', entityId: id, action: 'accept',
                before: { reviewStatus: 'open' },
                after: { reviewStatus: 'received', kind: locked.kind, filedAs: filed.as, filedId: filed.id, shipmentId: shipment.id, forwarderId: Number(owner.forwarderId), containerRefWhenSent: locked.container_ref || null, ...(said ? { note: said } : {}) },
                userEmail: actor.email,
            });
            return { filed };
        }));

        if (out.duplicate) return toldWhatWasFiled();
        const reply = await withConnection(async (conn) => {
            const now = await readOne(conn, id);
            return { filed: (await filedOf(conn, { ...now, filed_id: out.filed.id })) || out.filed, upload: uploadJson(now) };
        });
        // The forwarder is told by email when the page asked for it: only of the decision made here.
        const emailed = wantsEmail(req.body, row.kind)
            ? await tellForwarder(req, { uploadId: id, answer: CS.answerOf(row.kind, 'accept'), note: approvalNote })
            : null;
        res.json({ ...reply, replayed: false, emailed });
        // 4. An invoice's usual read, after the response; a customs document's check against what we hold.
        if (out.filed.as === 'invoice') startExtraction(req, out.filed.id);
        else if (row.kind === 'customs_draft' || row.kind === 'customs_entry') startCustomsCheck(req, { shipmentId: Number(row.shipment_id), uploadId: id });
    }));

    // ── POST /api/v1/forwarder-uploads/:id/reject ───────────────────────────
    // Allowed on a file whose container is no longer its forwarder's (a dismissal): it asks nothing of ownership.
    app.post('/api/v1/forwarder-uploads/:id(\\d+)/reject', route('POST /forwarder-uploads/:id/reject', async (req, res) => {
        mustDecide(req);
        const id = idOf(req);
        const actor = actorOf(req);
        const problem = FC.noteProblem((req.body || {}).note);
        if (problem) {
            throw new Refusal(400, 'NOTE_REQUIRED', { field: 'note' },
                problem === 'long' ? `The note must be ${FC.NOTE_MAX} characters or fewer.` : `Say what is wrong in at least ${FC.NOTE_MIN} characters: the forwarder reads it.`);
        }
        const note = FC.cleanNote(req.body.note);
        let kind = null;
        const upload = await withConnection(async (conn) => {
            await inDecision(conn, async () => {
                const locked = await lockOne(conn, id);
                const no = FC.uploadGate({ row: locked, duties: null, action: 'reject' });
                if (no) throw gateRefusal(no);
                // Sending back is a decision too: a ShipLine build that has no words for
                // this kind of file must name it (`kind`), or it cannot send it back.
                if (!FC.clientKnowsKind(locked.kind, (req.body || {}).kind)) throw refuse('CLIENT_TOO_OLD', ['reload']);
                kind = locked.kind;
                await conn.query(
                    `UPDATE ${jp()}.forwarder_uploads
                        SET review_status = 'rejected', decided_note = ?, decided_by = ?, decided_at = UTC_TIMESTAMP()
                      WHERE id = ? AND upload_status = 'sent' AND review_status = 'open'`,
                    [note, actor.email || 'shipline', id]
                );
                await recordAudit(conn, {
                    entityType: 'forwarder_upload', entityId: id, action: 'reject',
                    before: { reviewStatus: 'open' },
                    after: { reviewStatus: 'rejected', kind: locked.kind, shipmentId: Number(locked.shipment_id), forwarderId: Number(locked.forwarder_id), note },
                    userEmail: actor.email,
                });
            });
            return uploadJson(await readOne(conn, id));
        });
        // A draft declined, or changes asked to the entry: emailed with the reason when the page
        // asked for it. A file dismissed because it is no longer its forwarder's is told to nobody.
        const emailed = wantsEmail(req.body, kind)
            ? await tellForwarder(req, { uploadId: id, answer: CS.answerOf(kind, 'reject'), note })
            : null;
        res.json({ ok: true, upload, emailed });
    }));

    const filenameOf = (b) => {
        const filename = typeof b.filename === 'string' ? b.filename.trim().slice(0, 200) : '';
        if (!filename) throw new Refusal(400, 'BAD_FIELD', { field: 'filename' }, 'filename is required.');
        return filename;
    };

    // ── POST /api/v1/forwarder-documents/upload-url ─────────────────────────
    // For a file too big for a request: PUT it to `uploadUrl` with `uploadHeaders`,
    // then add it below with the `s3Key`.
    app.post('/api/v1/forwarder-documents/upload-url', route('POST /forwarder-documents/upload-url', async (req, res) => {
        mustDecide(req);
        if (!poBucket) throw new Refusal(500, 'NOT_CONFIGURED', null, 'PO_DOCS_BUCKET env var not configured.');
        const { contentType } = req.body || {};
        const filename = filenameOf(req.body || {});
        if (!FC.DOCUMENT_TYPES.includes(contentType)) throw new Refusal(400, 'BAD_FIELD', { field: 'contentType' }, 'The file must be a PDF, PNG or JPEG.');
        const s3Key = FC.staffKeyFor({ random: uuidv4(), filename, contentType });
        const uploadUrl = await getSignedUrl(s3, new PutObjectCommand({ Bucket: poBucket, Key: s3Key, ContentType: contentType }), { expiresIn: STAGE_SECONDS });
        res.status(201).json({ uploadUrl, s3Key, uploadHeaders: { 'Content-Type': contentType }, expiresInSeconds: STAGE_SECONDS, maxBytes: FC.STAFF_DOCUMENT_MAX_BYTES });
    }));

    // ── POST /api/v1/shipments/:id/forwarder-documents ──────────────────────
    // A forwarder's paper our team add themselves, filed at once. Any forwarder on
    // the list may be named, whatever it does on the container: staff hold the paper
    // and know whose it is, and most older containers have no forwarder picked.
    // A bill of lading is on the portal from here on, for every forwarder attached to
    // the container (portal_forwarder_documents_v), as an accepted one is.
    const tooLarge = max => new Refusal(413, 'FILE_TOO_LARGE', null, `The file must be ${max / (1024 * 1024)} MB or smaller.`);
    const notItsType = () => new Refusal(400, 'FILE_NOT_ITS_TYPE', null, 'The file is not a PDF, PNG or JPEG, or not the type its name says.');

    /** The file: in the request, or already put at an address of ours. → { bytes, contentType, s3Key (null: still to put) } */
    async function addedFile(b) {
        if (typeof b.dataBase64 === 'string' && b.dataBase64) {
            const bytes = Buffer.from(b.dataBase64.replace(/^data:[^;]+;base64,/, ''), 'base64');
            if (bytes.length > FC.STAFF_INLINE_MAX_BYTES) throw tooLarge(FC.STAFF_INLINE_MAX_BYTES);
            const contentType = FC.uploadType(bytes);
            if (!contentType) throw notItsType();
            return { bytes, contentType, s3Key: null };
        }
        if (!FC.isStaffKey(b.s3Key)) throw new Refusal(400, 'BAD_FIELD', { field: 'dataBase64' }, 'dataBase64, or an s3Key from /forwarder-documents/upload-url, is required.');
        let obj;
        try {
            obj = await s3.send(new GetObjectCommand({ Bucket: poBucket, Key: b.s3Key }));
        } catch (e) {
            // Without ListBucket, S3 answers AccessDenied for an object that is not there.
            if (!e || (e.name !== 'NoSuchKey' && !isAccessDenied(e))) throw e;
            throw refuse('NOT_UPLOADED', ['retry']);
        }
        if (Number(obj.ContentLength) > FC.STAFF_DOCUMENT_MAX_BYTES) {
            if (obj.Body && typeof obj.Body.destroy === 'function') obj.Body.destroy();
            throw tooLarge(FC.STAFF_DOCUMENT_MAX_BYTES);
        }
        const bytes = Buffer.from(await obj.Body.transformToByteArray());
        const contentType = FC.uploadType(bytes);
        // It is served as the type it was put as, so that has to be what it is.
        if (!contentType || contentType !== obj.ContentType) throw notItsType();
        return { bytes, contentType, s3Key: b.s3Key };
    }

    app.post('/api/v1/shipments/:id(\\d+)/forwarder-documents', route('POST /shipments/:id/forwarder-documents', async (req, res) => {
        mustDecide(req);
        if (!poBucket) throw new Refusal(500, 'NOT_CONFIGURED', null, 'PO_DOCS_BUCKET env var not configured.');
        const shipmentId = idOf(req);
        const actor = actorOf(req);
        const b = req.body || {};
        const { kind } = b;
        if (!FC.STAFF_DOCUMENT_KINDS.includes(kind)) throw new Refusal(400, 'BAD_FIELD', { field: 'kind' }, `kind must be one of: ${FC.STAFF_DOCUMENT_KINDS.join(', ')}.`);
        const filename = filenameOf(b);
        const forwarderId = Number(b.forwarderId);
        if (!Number.isSafeInteger(forwarderId) || forwarderId <= 0) throw new Refusal(400, 'BAD_FIELD', { field: 'forwarderId' }, 'Say whose document it is: forwarderId.');
        // A customs paper's MRN is not asked for here (the user, 2026-12-02): its check reads it
        // off the document, and it is confirmed when the paper is approved. One sent with it all
        // the same (an older ShipLine, or a person who has it to hand) is kept until then.
        const sent = CS.isCustomsKind(kind) ? FC.normMrn(b.reference) : '';
        if (sent && FC.mrnProblem(sent)) throw new Refusal(400, 'BAD_MRN', { field: 'reference' });
        const reference = sent || null;
        const file = await addedFile(b);
        const fileSize = file.bytes.length;

        // Asked before the file is put, and again under the container's lock.
        const gate = async (conn, lock) => {
            const [shipments] = await conn.query(`SELECT id, reference FROM shipments WHERE id = ? AND deleted_at IS NULL AND merged_into_id IS NULL${lock ? ' FOR UPDATE' : ''}`, [shipmentId]);
            if (!shipments[0]) throw new Refusal(404, 'NO_SUCH_SHIPMENT', null, `Shipment ${shipmentId} not found.`);
            const [forwarders] = await conn.query('SELECT id, name FROM forwarders WHERE id = ? AND deleted_at IS NULL', [forwarderId]);
            if (!forwarders[0]) throw refuse('NO_SUCH_FORWARDER');
            const [dupes] = await conn.query(
                'SELECT id FROM shipment_forwarder_documents WHERE shipment_id = ? AND deleted_at IS NULL AND kind = ? AND filename = ? AND file_size = ? LIMIT 1',
                [shipmentId, kind, filename, fileSize]
            );
            if (dupes[0]) throw refuse('DUPLICATE_DOCUMENT', [], { existingId: Number(dupes[0].id) });
            return { shipment: shipments[0], forwarder: forwarders[0] };
        };
        await withConnection(conn => gate(conn, false));

        const s3Key = file.s3Key || FC.staffKeyFor({ random: uuidv4(), filename, contentType: file.contentType });
        if (!file.s3Key) {
            await s3.send(new PutObjectCommand({
                Bucket: poBucket, Key: s3Key, Body: file.bytes, ContentType: file.contentType,
                ContentDisposition: `inline; filename="${s3Key.slice(s3Key.lastIndexOf('/') + 1)}"`,
            }));
        }

        const document = await withConnection(conn => inDecision(conn, async () => {
            const { shipment, forwarder } = await gate(conn, true);
            // A customs draft or entry is a step of the customs entry (2026-12-01): added here it
            // waits for our answer, exactly as one uploaded on the portal does. Any other paper is filed.
            const review = CS.isCustomsKind(kind) ? 'open' : null;
            const [ins] = await conn.query(
                `INSERT INTO shipment_forwarder_documents
                    (shipment_id, shipment_reference, forwarder_id, forwarder_name, kind, reference, filename, s3_key, public_url, content_type, file_size,
                     forwarder_upload_id, uploaded_by_email, accepted_by_email, review_status)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, ?)`,
                [shipment.id, shipment.reference || String(shipment.id), forwarder.id, forwarder.name || null, kind, reference, filename, s3Key, publicS3Url(s3Key),
                    file.contentType, fileSize, actor.email, actor.email, review]
            );
            await recordAudit(conn, {
                entityType: 'shipment_forwarder_document', entityId: Number(ins.insertId), action: 'create', before: null,
                after: { shipmentId: shipment.id, forwarderId: forwarder.id, kind, filename, fileSize, source: 'staff', ...(reference ? { reference } : {}), ...(review ? { review } : {}) },
                userEmail: actor.email,
            });
            const [rows] = await conn.query(`SELECT ${DOCUMENT_COLUMNS} FROM shipment_forwarder_documents d WHERE d.id = ?`, [ins.insertId]);
            return documentJson(rows[0], actor);
        }));
        // A customs paper's check is asked for by the FORWARDER tab, which starts one for
        // every document that has never had one (customs-entry-routes.js, `missing`).
        res.status(201).json({ document });
    }));

    // ── POST /api/v1/forwarder-documents/:id/approve   { note?, notify? } ────
    // ── POST /api/v1/forwarder-documents/:id/return    { note, notify? } ─────
    // Our answer to a customs draft or entry our team added by hand (the forwarder
    // emailed it instead of uploading): the same two answers as an upload's accept
    // and reject. A draft is approved or declined, the submitted entry approved or
    // sent back for changes; `note` is read by the forwarder (required on a return),
    // and `notify: true` also emails the answer to its contacts (`emailed`). Only a
    // paper that is a step and still waits (review_status 'open'). An approval also
    // confirms the paper's MRN (`reference`, as an upload's accept does): owed for the
    // submitted entry, kept on the paper's row.
    //   → { ok, document, emailed }
    //   403 CANNOT_DECIDE · 404 NOT_FOUND · 400 NOTE_REQUIRED | NOTE_TOO_LONG | MRN_REQUIRED | BAD_MRN
    //   409 NOT_A_STEP (not a customs paper our team added, or added before papers were steps)
    //   409 ALREADY_DECIDED
    const answerDocument = decision => route(`POST /forwarder-documents/:id/${decision === 'accept' ? 'approve' : 'return'}`, async (req, res) => {
        mustDecide(req);
        const id = idOf(req);
        const actor = actorOf(req);
        const approving = decision === 'accept';
        const said = FC.cleanNote((req.body || {}).note);
        if (said.length > FC.NOTE_MAX) throw new Refusal(400, 'NOTE_TOO_LONG', { field: 'note' }, `The note must be ${FC.NOTE_MAX} characters or fewer.`);
        if (!approving && said.length < FC.NOTE_MIN) {
            throw new Refusal(400, 'NOTE_REQUIRED', { field: 'note' }, `Say what is wrong in at least ${FC.NOTE_MIN} characters: the forwarder reads it.`);
        }
        const note = said || null;
        const out = await withConnection(conn => inDecision(conn, async () => {
            const [rows] = await conn.query(`SELECT ${DOCUMENT_COLUMNS} FROM shipment_forwarder_documents d WHERE d.id = ? FOR UPDATE`, [id]);
            const doc = rows[0];
            if (!doc || doc.deleted_at) throw new Refusal(404, 'NOT_FOUND', null, 'Document not found.');
            const review = reviewOf(doc);
            if (!review) throw new Refusal(409, 'NOT_A_STEP', { allowedNext: [] }, 'This document is not waiting for an answer: only a customs draft or entry our team added is approved or sent back here.');
            if (review !== 'open') throw refuse('ALREADY_DECIDED');
            const next = approving ? 'approved' : 'returned';
            // The paper's MRN, as this approval confirmed it; a paper sent back keeps what it had.
            const reference = approving ? confirmedReference(doc.kind, req.body, doc.reference) : (doc.reference || null);
            await conn.query(
                `UPDATE shipment_forwarder_documents
                    SET review_status = ?, decided_note = ?, decided_by_email = ?, decided_at = UTC_TIMESTAMP(), reference = ?
                  WHERE id = ? AND review_status = 'open' AND deleted_at IS NULL`,
                [next, note, actor.email || 'shipline', reference, id]
            );
            await recordAudit(conn, {
                entityType: 'shipment_forwarder_document', entityId: id, action: approving ? 'approve' : 'return',
                before: { review: 'open', ...(approving && (doc.reference || null) !== reference ? { reference: doc.reference || null } : {}) },
                after: { review: next, kind: doc.kind, shipmentId: Number(doc.shipment_id), forwarderId: Number(doc.forwarder_id), ...(note ? { note } : {}), ...(approving && reference ? { reference } : {}) },
                userEmail: actor.email,
            });
            const [now] = await conn.query(`SELECT ${DOCUMENT_COLUMNS} FROM shipment_forwarder_documents d WHERE d.id = ?`, [id]);
            return { kind: doc.kind, document: documentJson(now[0], actor) };
        }));
        const emailed = wantsEmail(req.body, out.kind)
            ? await tellForwarder(req, { documentId: id, answer: CS.answerOf(out.kind, decision), note })
            : null;
        res.json({ ok: true, document: out.document, emailed });
    });
    app.post('/api/v1/forwarder-documents/:id(\\d+)/approve', answerDocument('accept'));
    app.post('/api/v1/forwarder-documents/:id(\\d+)/return', answerDocument('reject'));

    // ── DELETE /api/v1/forwarder-documents/:id ──────────────────────────────
    // A filed document, removed (kept in the table, out of every list) by whoever
    // mayRemoveDocument says. 409, never 403, for anyone else who may decide.
    app.delete('/api/v1/forwarder-documents/:id(\\d+)', route('DELETE /forwarder-documents/:id', async (req, res) => {
        mustDecide(req);
        const id = idOf(req);
        const actor = actorOf(req);
        await withConnection(async (conn) => {
            const [rows] = await conn.query(`SELECT ${DOCUMENT_COLUMNS} FROM shipment_forwarder_documents d WHERE d.id = ?`, [id]);
            const doc = rows[0];
            if (!doc || doc.deleted_at) throw new Refusal(404, 'NOT_FOUND', null, 'Document not found.');
            if (!mayRemoveDocument(doc, actor)) {
                throw new Refusal(409, 'NOT_YOURS_TO_REMOVE', { allowedNext: [] }, 'Only an admin, or whoever accepted or added this document, can remove it.');
            }
            await conn.query('UPDATE shipment_forwarder_documents SET deleted_at = UTC_TIMESTAMP(), deleted_by_email = ? WHERE id = ? AND deleted_at IS NULL', [actor.email || null, id]);
            await recordAudit(conn, {
                entityType: 'shipment_forwarder_document', entityId: id, action: 'delete',
                before: { shipmentId: Number(doc.shipment_id), filename: doc.filename }, after: null, userEmail: actor.email,
            });
        });
        res.json({ ok: true, id });
    }));
}

module.exports = { registerForwarderUploadRoutes, UPLOAD_REFUSAL_TEXT, readUploads, readDocuments, listUploads, uploadJson, customsOf, stampRounds, customsStepsFor };
