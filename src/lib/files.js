'use strict';

// The rules behind ShipLine's Files page (docs/files.md): every stored
// document, what it is, which records it belongs to and which references it can
// be found by. Pure: no DB, no AWS. src/services/file-routes.js runs the
// queries defined here and serves the result.
//
// Three rules hold this together:
//   1. Each source is read by its own plain query and joined here, in JS. Text
//      from different tables or out of stored JSON is never compared in SQL:
//      that fails with "Illegal mix of collations", on production only for some
//      of them (README, "Views and the proxy's collation").
//   2. The list and the link route read a source through the SAME definition,
//      so a file the list hides cannot be opened by guessing its id.
//   3. The answer is built field by field. A storage key, a public URL, a note
//      or bank details are never copied into it.
//
// An upload from a portal that was accepted is listed once, as the copy we
// filed: the portal's own row is listed only while it is not accepted.

const FC = require('./forwarder-containers');
const FT = require('./file-transfers');
const { isPiKey } = require('./pi-submissions');
const { isPlKey } = require('./pl-submissions');
const { isCiKey } = require('./ci-submissions');
const { isOpenStage } = require('./shipments');
const { sameCompany } = require('./forwarder-invoice-reminders');

const ISO = "'%Y-%m-%dT%H:%i:%sZ'";
const iso = (expr, as = 'at_iso') => `DATE_FORMAT(${expr}, ${ISO}) AS ${as}`;
const PDF = 'application/pdf';
const CSV = 'text/csv';

// Lambda answers at most 6 MB (6,291,456 bytes) and serverless-http sends JSON
// as base64, gzipped or not: 4,300,000 bytes become 5,733,336.
const MAX_INDEX_BYTES = 4300000;

// The portal's bucket deletes files under pi/, pl/ and ci/ after 180 days
// (jportal/serverless.yml), or after 30 when they are tagged as drafts. The age
// alone proves nothing, so it only ever says "may have expired".
const PORTAL_KEEP_DAYS = 180;

// Opening one of these is recorded (an audit row that also opens the QC gate,
// an audit row, "opened by our team" on the supplier's page), so each keeps the
// route that does it and the link route refuses it.
const OWN_ROUTE = Object.freeze(['qc-report', 'packing-list', 'transfer']);

// What the link route gives for a ZIP of a record's files, and only for one. A
// QC report's own route writes the row that opens the QC sign-off; a report
// among fifty others in a ZIP has not been looked at, so the link route writes
// a row of its own instead. A packing list in a ZIP uses its own route: nothing
// goes by that row. A supplier's file is never in one.
const BUNDLE_ONLY = Object.freeze(['qc-report']);

// ── Small helpers ───────────────────────────────────────────────────────

const clean = (v) => { const s = String(v ?? '').trim(); return s || null; };
const num = v => (v === null || v === undefined || v === '' ? null : Number(v));
const fold = v => String(v ?? '').trim().toUpperCase();
const compact = v => fold(v).replace(/[^\p{L}\p{N}]+/gu, '') || fold(v);
const baseName = key => clean(String(key ?? '').split('/').pop());

/**
 * The texts in a value out of stored JSON: a string, or lists of them however
 * deep. mysql2 hands a JSON column over parsed, or as its text on some paths.
 * Only a quoted string or a list is parsed, so an id such as 00123 or 1e5 stays
 * itself. Blanks and the word null are not texts.
 */
function texts(v) {
    if (Array.isArray(v)) return v.flatMap(texts);
    if (typeof v === 'number') return [String(v)];
    if (typeof v !== 'string') return [];
    const s = v.trim();
    if (/^["[]/.test(s)) {
        let parsed;
        try { parsed = JSON.parse(s); } catch { parsed = undefined; }
        if (Array.isArray(parsed)) return texts(parsed);
        if (typeof parsed === 'string') return parsed.trim() && parsed.trim().toLowerCase() !== 'null' ? [parsed.trim().slice(0, 160)] : [];
    }
    return s && s.toLowerCase() !== 'null' ? [s.slice(0, 160)] : [];
}

/** A list of numbers out of a JSON column. */
function ids(v) {
    let list = v;
    if (typeof v === 'string') { try { list = JSON.parse(v); } catch { list = []; } }
    return Array.isArray(list) ? list.map(Number).filter(n => Number.isSafeInteger(n) && n > 0) : [];
}

// ── The sources ─────────────────────────────────────────────────────────
//
// Each: `from` and `where` (every one aliases its own table `d`), `columns` for
// the list, `linkColumns` the link route needs besides, and
//   state(row)         the state shown, or null for a row that is not shown
//   file(row, x)       what the file is
//   link(row, L, x)    the records it belongs to
//   refs(row, R, x)    what it can be found by
//   family(row)        rows of one family are versions: the newest is current
//   target(row, part)  where the file is kept

const ours = (key, name, type) => (clean(key) ? { store: 'ours', key, name: clean(name) || baseName(key), type: clean(type), etag: null } : null);
const portal = (key, row, etag) => ({ store: 'portal', key, name: clean(row.filename) || baseName(key), type: clean(row.content_type), etag: clean(etag) });

const named = r => ({ name: clean(r.filename), contentType: clean(r.content_type), size: num(r.file_size), by: clean(r.uploaded_by_email) });
const filedTarget = (r, part) => (part ? null : ours(r.s3_key, r.filename, r.content_type));
const withCsv = r => (clean(r.csv_s3_key) ? { size: num(r.csv_file_size) } : null);
const generated = r => ({ name: baseName(r.s3_key), contentType: PDF, size: num(r.file_size), by: clean(r.generated_by_email), version: num(r.version) });
const generatedTarget = (r, part) => (part === 'csv' ? ours(r.csv_s3_key, baseName(r.csv_s3_key), CSV) : ours(r.s3_key, baseName(r.s3_key), PDF));

const LIVE = () => 'd.deleted_at IS NULL';
const WITH_PO = table => () => `${table} d JOIN purchase_orders po ON po.id = d.purchase_order_id`;
const WITH_LIVE_PO = () => 'd.deleted_at IS NULL AND po.deleted_at IS NULL';
const UPLOAD_COLUMNS = `d.id, d.filename, d.s3_key, d.content_type, d.file_size, d.uploaded_by_email`;

const poPaper = (table, type, { extra = '', from = () => 'staff' } = {}) => ({
    from: WITH_PO(table),
    where: WITH_LIVE_PO,
    columns: `${UPLOAD_COLUMNS}, d.purchase_order_id${extra}, ${iso('d.uploaded_at')}`,
    file: r => ({ ...named(r), type, from: from(r) }),
    link: (r, L) => L.po(r.purchase_order_id),
    target: filedTarget,
});

const own = (map, key) => (typeof key === 'string' && Object.hasOwn(map, key) ? map[key] : null);
const SUBMISSION_STATE = { submitted: 'waiting', rejected: 'rejected', withdrawn: 'withdrawn' };
const submission = (table, type, isKey, columns, rest) => ({
    from: jp => `${jp}.${table} d`,
    where: () => "d.status IN ('submitted', 'rejected', 'withdrawn')",
    columns: `d.id, d.supplier_name, d.filename, d.s3_key, d.s3_etag, d.content_type, d.file_size, d.status, d.submitted_by_email, ${columns},
        ${iso('COALESCE(d.submitted_at, d.created_at)')}, ${iso('d.created_at', 'created_iso')}`,
    state: r => own(SUBMISSION_STATE, r.status),
    file: (r, x) => ({
        ...named(r), by: clean(r.submitted_by_email), type, from: 'supplier',
        mayHaveExpired: Boolean(r.created_iso) && x.now - Date.parse(r.created_iso) > PORTAL_KEEP_DAYS * 86400000,
    }),
    target: (r, part) => (!part && isKey(r.s3_key) ? portal(r.s3_key, r, r.s3_etag) : null),
    ...rest,
});

const DRAFT_TYPES = { quote: 'delivery_quote', 'forwarder-quote': 'quote_request', 'supplier-quote': 'request_to_send' };
const UPLOAD_TYPES = {
    invoice: 'forwarder_invoice', loading_photo: 'container_photo', bill_of_lading: 'bill_of_lading',
    customs_draft: 'customs_draft', customs_entry: 'customs_entry',
};
// `forwarder`: whose invoice it is, when it is a forwarder's (invoiceForwarders, below).
const paymentType = (r, forwarder) => {
    if (r.doc_kind === 'remittance') return 'payment_proof';
    if (r.doc_kind === 'balance_invoice') return forwarder == null ? 'supplier_invoice' : 'forwarder_invoice';
    return 'payment_paper';
};

// A telex release a supplier uploaded, its file still with us to look at. The
// same file is also one of the supplier's Files: `transfer` leaves it out on
// exactly this condition, or once its release is filed.
const TELEX_FILE = a => `${a}.direction = 'from_supplier' AND ${a}.status = 'sent' AND ${a}.final_s3_key IS NOT NULL AND ${a}.final_s3_key <> ''`;

const SOURCES = Object.freeze({
    'po-pdf': {
        from: WITH_PO('purchase_order_documents'),
        where: WITH_LIVE_PO,
        columns: `d.id, d.purchase_order_id, d.version, d.s3_key, d.file_size, d.generated_by_email, ${iso('d.generated_at')}`,
        family: r => r.purchase_order_id,
        file: r => ({ ...generated(r), type: 'po_pdf' }),
        link: (r, L) => L.po(r.purchase_order_id),
        target: (r, part) => (part ? null : generatedTarget(r, null)),
    },
    pi: poPaper('purchase_order_invoices', 'proforma', { extra: ', d.pi_submission_id', from: r => (r.pi_submission_id == null ? 'staff' : 'supplier') }),
    'signed-pi': poPaper('purchase_order_signed_pis', 'signed_pi'),
    'po-payment': poPaper('purchase_order_payments', 'po_payment'),

    'draft-doc': {
        from: () => 'draft_container_documents d',
        where: LIVE,
        columns: `d.id, d.shipment_id, d.draft_container_name, d.version, d.type, d.supplier, d.s3_key, d.csv_s3_key, d.file_size, d.csv_file_size,
            d.generated_by_email, ${iso('d.generated_at')}`,
        family: r => [r.shipment_id ?? `name ${fold(r.draft_container_name)}`, r.type || 'quote', fold(r.supplier)].join('|'),
        file: r => ({ ...generated(r), csv: withCsv(r), type: own(DRAFT_TYPES, r.type) || 'delivery_quote' }),
        link: (r, L) => {
            if (r.shipment_id == null) L.openDraft(r.draft_container_name); else L.container(r.shipment_id);
            L.supplier(r.supplier);
        },
        target: generatedTarget,
    },
    'qa-doc': {
        from: () => 'quality_assurance_documents d',
        where: LIVE,
        columns: `d.id, d.ref, d.version, d.order_ids, d.order_ids_key, d.shipment_id, d.s3_key, d.csv_s3_key, d.file_size, d.csv_file_size,
            d.generated_by_email, ${iso('d.generated_at')}`,
        family: r => r.order_ids_key,
        file: r => ({ ...generated(r), csv: withCsv(r), type: 'qa_sheet', widen: false }),
        link: (r, L) => {
            for (const id of ids(r.order_ids)) L.order(id);
            L.container(r.shipment_id);
        },
        refs: (r, R) => R.add('qa', r.ref),
        target: generatedTarget,
    },
    'packing-list': {
        from: () => 'packing_lists d',
        where: LIVE,
        columns: `d.id, d.container_kind, d.container_number, d.draft_container_id, d.supplier_name, d.filename, d.content_type, d.file_size,
            d.invoice_number, JSON_EXTRACT(d.extract_json, '$.containerNumbers') AS container_refs, d.version, d.superseded_by_id, d.source,
            d.uploaded_by_email, ${iso('d.created_at')}`,
        file: r => ({
            ...named(r), type: 'packing_list', version: num(r.version), current: r.superseded_by_id == null,
            from: r.source === 'portal' ? 'supplier' : 'staff',
        }),
        link: (r, L) => {
            L.box(r.container_kind, r.container_number, r.draft_container_id);
            L.supplier(r.supplier_name);
        },
        refs: (r, R) => { R.add('invoice', r.invoice_number, true); R.add('container', r.container_refs, true); },
    },
    photo: {
        from: () => 'container_photos d',
        where: LIVE,
        columns: `${UPLOAD_COLUMNS}, d.container_kind, d.container_number, d.draft_container_id, d.preset, d.description, d.forwarder_upload_id, ${iso('d.created_at')}`,
        file: r => ({
            ...named(r), type: 'container_photo', from: r.forwarder_upload_id == null ? 'staff' : 'forwarder',
            caption: [clean(r.preset), clean(r.description)].filter(Boolean).join(': ') || null,
        }),
        link: (r, L, x) => {
            L.box(r.container_kind, r.container_number, r.draft_container_id);
            if (r.forwarder_upload_id != null) L.forwarder(x.photoForwarder.get(Number(r.forwarder_upload_id)));
        },
        target: filedTarget,
    },
    'payment-doc': {
        from: () => 'shipment_payment_documents d',
        where: LIVE,
        columns: `${UPLOAD_COLUMNS}, d.shipment_id, d.purchase_order_id, d.payment_id, d.supplier_payment_id, d.forwarder_id, d.forwarder_upload_id,
            d.supplier_name, d.supplier_key, d.doc_kind,
            JSON_EXTRACT(d.extract_json, '$.invoiceNumber') AS invoice_number, JSON_EXTRACT(d.extract_json, '$.blRefs') AS bl_refs,
            JSON_EXTRACT(d.extract_json, '$.containerRefs') AS container_refs, JSON_EXTRACT(d.extract_json, '$.poRefs') AS po_refs, ${iso('d.created_at')}`,
        file: (r, x) => ({ ...named(r), type: paymentType(r, x.invoiceForwarder(r)), from: r.forwarder_upload_id == null ? 'staff' : 'forwarder' }),
        link: (r, L, x) => {
            L.container(r.shipment_id);
            L.po(r.purchase_order_id);
            // supplier_payment_id is the transfer. payment_id is NOT: it is a
            // balance record (shipment_payments.id), whose numbers overlap with
            // the transfers'. It reaches a transfer only through a line that
            // pays it (paymentsOf, below).
            L.payment(r.supplier_payment_id);
            const forwarder = x.invoiceForwarder(r);
            if (forwarder == null) L.supplier(r.supplier_name); else L.forwarder(forwarder);
            if (!L.placed()) for (const text of texts(r.po_refs)) L.poNumber(text, 'read');
        },
        refs: (r, R) => {
            R.add('invoice', r.invoice_number, true);
            R.add('bl', r.bl_refs, true);
            R.add('container', r.container_refs, true);
            R.add('po', r.po_refs, true);
        },
        target: filedTarget,
    },
    telex: {
        from: () => 'shipment_telex_releases d',
        where: LIVE,
        columns: `${UPLOAD_COLUMNS}, d.shipment_id, d.supplier_name, d.source, ${iso('d.created_at')}`,
        file: r => ({ ...named(r), type: 'telex_release', from: r.source === 'portal' ? 'supplier' : 'staff' }),
        link: (r, L) => { L.container(r.shipment_id); L.supplier(r.supplier_name); },
        target: filedTarget,
    },
    'forwarder-doc': {
        from: () => 'shipment_forwarder_documents d',
        where: LIVE,
        columns: `${UPLOAD_COLUMNS}, d.shipment_id, d.forwarder_id, d.kind, d.reference, d.forwarder_upload_id, ${iso('d.created_at')}`,
        // With no upload behind it, our team added it for the forwarder.
        file: r => ({ ...named(r), type: own(UPLOAD_TYPES, r.kind) || 'forwarder_paper', from: r.forwarder_upload_id == null ? 'staff' : 'forwarder' }),
        link: (r, L) => { L.container(r.shipment_id); L.forwarder(r.forwarder_id); },
        refs: (r, R, x) => {
            // The MRN confirmed when a customs draft or entry was approved.
            if (r.kind === 'customs_entry' || r.kind === 'customs_draft') R.add('mrn', r.reference);
            R.checks(x.checks.filter(c => Number(c.forwarder_document_id) === Number(r.id)
                || (r.forwarder_upload_id != null && Number(c.forwarder_upload_id) === Number(r.forwarder_upload_id))));
        },
        target: filedTarget,
    },
    clearance: {
        from: () => 'shipment_clearance_instructions d JOIN freight_container_notices n ON n.id = d.notice_id',
        where: () => "n.status IN ('sent', 'sending')",
        columns: `d.id, d.shipment_id, d.forwarder_id, d.version, d.filename, n.status, d.withdrawn_at, d.created_by_email, ${iso('d.created_at')}`,
        linkColumns: 'd.csv',
        // sending: the mail service never answered, so it may or may not have gone.
        // withdrawn (2026-12-17_10): taken off the forwarder's portal page; kept here as the record.
        state: r => (r.withdrawn_at ? 'withdrawn' : own({ sent: 'filed', sending: 'unconfirmed' }, r.status)),
        family: r => `${r.shipment_id}|${r.forwarder_id}`,
        file: r => ({ name: clean(r.filename), contentType: CSV, by: clean(r.created_by_email), version: num(r.version), type: 'clearance_sheet' }),
        link: (r, L) => { L.container(r.shipment_id); L.forwarder(r.forwarder_id); },
        target: (r, part) => (!part && clean(r.csv) ? { text: r.csv, name: clean(r.filename) || `clearance-${r.id}.csv`, type: CSV } : null),
    },
    'customs-file': {
        // A file our team added has no row of its own: each reading of it is
        // one, all with its key. The first is the file.
        from: () => 'customs_entry_checks d',
        where: () => `d.source = 'staff' AND d.bucket = 'ours' AND NOT EXISTS (SELECT 1 FROM customs_entry_checks e
            WHERE e.source = 'staff' AND e.bucket = 'ours' AND e.s3_key = d.s3_key AND e.id < d.id)`,
        columns: `d.id, d.shipment_id, d.kind, d.filename, d.s3_key, d.content_type, d.file_size, d.requested_by_email, ${iso('d.created_at')}`,
        file: r => ({ ...named(r), by: clean(r.requested_by_email), type: own(UPLOAD_TYPES, r.kind) || 'customs_file' }),
        link: (r, L) => L.container(r.shipment_id),
        refs: (r, R, x) => R.checks(x.checks.filter(c => c.source === 'staff' && c.s3_key === r.s3_key)),
        target: filedTarget,
    },
    'qc-report': {
        from: () => 'qc_reports d',
        where: () => "d.deleted_at IS NULL AND d.status <> 'awaiting_upload'",
        columns: `d.id, d.filename, d.content_type, d.file_size, d.supplier, d.uploaded_by_email, ${iso('d.created_at')}`,
        linkColumns: 'd.s3_key',
        also: 'SELECT qc_report_id, order_id, jf_code, lot_number FROM order_qc_reports',
        file: r => ({ ...named(r), type: 'qc_report', widen: false }),
        link: (r, L, x) => {
            const linked = x.also.filter(a => Number(a.qc_report_id) === Number(r.id)).map(a => L.order(a.order_id));
            if (!linked.some(Boolean)) L.supplier(r.supplier, 'read');
        },
        refs: (r, R, x) => {
            for (const a of x.also) if (Number(a.qc_report_id) === Number(r.id)) { R.add('jf', a.jf_code); R.add('lot', a.lot_number); }
        },
        target: filedTarget,
    },
    'visit-file': {
        from: () => 'qc_visit_attachments d LEFT JOIN qc_visits v ON v.id = d.visit_id',
        where: LIVE,
        columns: `${UPLOAD_COLUMNS}, d.visit_id, d.jf_code, v.ref AS visit_ref, v.name AS visit_name, v.supplier_name, ${iso('d.created_at')}`,
        also: 'SELECT visit_id, order_id FROM qc_visit_lines',
        file: r => ({ ...named(r), type: 'qc_visit_file', widen: false }),
        link: (r, L, x) => {
            const jf = fold(r.jf_code);
            for (const a of x.also) {
                if (Number(a.visit_id) === Number(r.visit_id) && (!jf || fold(x.order(a.order_id)?.jf_code) === jf)) L.order(a.order_id);
            }
            L.supplier(r.supplier_name);
        },
        refs: (r, R) => { R.add('visit', r.visit_ref); R.add('visit', r.visit_name); R.add('jf', r.jf_code); },
        target: filedTarget,
    },

    'pi-sub': submission('pi_submissions', 'proforma', isPiKey, 'd.purchase_order_id, d.po_number', {
        link: (r, L) => { L.po(r.purchase_order_id); L.supplier(r.supplier_name); },
        refs: (r, R) => R.add('po', r.po_number),
    }),
    'pl-sub': submission('pl_submissions', 'packing_list', isPlKey,
        `d.invoice_number, d.confirmed_kind, d.confirmed_container_number, d.confirmed_draft_id,
        d.suggested_kind, d.suggested_container_number, d.suggested_draft_id`, {
            link: (r, L) => {
                const confirmed = L.box(r.confirmed_kind, r.confirmed_container_number, r.confirmed_draft_id);
                if (!confirmed && !r.confirmed_kind && r.status === 'submitted') {
                    L.box(r.suggested_kind, r.suggested_container_number, r.suggested_draft_id, 'suggested');
                }
                L.supplier(r.supplier_name);
            },
            refs: (r, R) => R.add('invoice', r.invoice_number, true),
        }),
    'ci-sub': submission('ci_submissions', 'supplier_invoice', isCiKey, 'd.invoice_number, d.confirmed_shipment_id, d.suggested_shipment_id', {
        link: (r, L) => {
            if (r.confirmed_shipment_id != null) L.container(r.confirmed_shipment_id);
            else if (r.status === 'submitted') L.container(r.suggested_shipment_id, 'suggested');
            L.supplier(r.supplier_name);
        },
        refs: (r, R) => R.add('invoice', r.invoice_number, true),
    }),
    'fwd-upload': {
        from: jp => `${jp}.forwarder_uploads d`,
        where: () => "d.upload_status IN ('sent', 'withdrawn') AND d.final_key IS NOT NULL AND d.final_key <> ''",
        // note: the MRN a forwarder typed with a customs entry when the portal still
        // asked for one (forwarder-containers.js uploadReference). Otherwise it is a
        // note, and is not used.
        columns: `d.id, d.shipment_id, d.forwarder_id, d.kind, d.note, d.filename, d.final_key, d.content_type, d.file_size,
            d.upload_status, d.review_status, d.user_email, ${iso('COALESCE(d.sent_at, d.created_at)')}`,
        state: r => (clean(r.final_key) ? own({ open: 'waiting', rejected: 'rejected', withdrawn: 'withdrawn' }, FC.uploadReviewState(r)) : null),
        file: r => ({ ...named(r), by: clean(r.user_email), type: own(UPLOAD_TYPES, r.kind) || 'forwarder_paper', from: 'forwarder' }),
        link: (r, L) => { L.container(r.shipment_id); L.forwarder(r.forwarder_id); },
        refs: (r, R, x) => {
            const typed = FC.uploadReference(r);
            if (typed && typed.reference) R.add('mrn', typed.reference);
            R.checks(x.checks.filter(c => Number(c.forwarder_upload_id) === Number(r.id)));
        },
        target: (r, part) => {
            const m = /^files\/fwd\/(\d+)\/[^/]+$/.exec(String(r.final_key ?? ''));
            // Not compared with s3_etag: that is the staging object's.
            return !part && m && m[1] === String(r.id) ? portal(r.final_key, r, null) : null;
        },
    },
    'telex-sub': {
        from: jp => `${jp}.telex_submissions d JOIN ${jp}.file_transfers f ON f.id = d.transfer_id`,
        where: () => `d.status IN ('open', 'rejected') AND ${TELEX_FILE('f')}`,
        columns: `d.id, d.shipment_id, d.supplier_payment_id, d.supplier_name, d.status, d.user_email,
            f.filename, f.content_type, f.file_size, f.final_s3_key, f.final_etag, ${iso('COALESCE(f.sent_at, d.created_at)')}`,
        state: r => own({ open: 'waiting', rejected: 'rejected' }, r.status),
        file: r => ({ ...named(r), by: clean(r.user_email), type: 'telex_release', from: 'supplier' }),
        link: (r, L) => { L.container(r.shipment_id); L.payment(r.supplier_payment_id); L.supplier(r.supplier_name); },
        target: (r, part) => {
            const at = part ? null : FT.readableKey({ direction: 'from_supplier', final_s3_key: r.final_s3_key, final_etag: r.final_etag });
            return at ? portal(at.key, r, at.etag) : null;
        },
    },
    transfer: {
        from: jp => `${jp}.file_transfers d`,
        where: jp => `d.status IN ('sent', 'withdrawn') AND NOT EXISTS (SELECT 1 FROM ${jp}.telex_submissions t
            WHERE t.transfer_id = d.id AND (t.status = 'received' OR (t.status IN ('open', 'rejected') AND ${TELEX_FILE('d')})))`,
        columns: `d.id, d.direction, d.supplier_name, d.filename, d.content_type, d.file_size, d.status, d.sender_email, ${iso('COALESCE(d.sent_at, d.created_at)')}`,
        state: r => own({ sent: 'filed', withdrawn: 'withdrawn' }, r.status),
        file: r => ({
            ...named(r), by: clean(r.sender_email),
            type: r.direction === 'to_supplier' ? 'staff_file' : 'supplier_file', from: r.direction === 'to_supplier' ? 'staff' : 'supplier',
        }),
        link: (r, L) => L.supplier(r.supplier_name),
    },
});

// Every `type` a file can have. ShipLine has a label for each, and a test
// there that reads this list (src/components/files/fileTypes.test.ts).
const FILE_TYPES = Object.freeze([
    'customs_entry', 'customs_draft', 'customs_file', 'clearance_sheet', 'bill_of_lading', 'telex_release',
    'supplier_invoice', 'forwarder_invoice', 'packing_list', 'po_pdf', 'proforma', 'signed_pi', 'po_payment',
    'payment_proof', 'payment_paper', 'qc_report', 'qa_sheet', 'qc_visit_file', 'container_photo',
    'delivery_quote', 'quote_request', 'request_to_send', 'supplier_file', 'staff_file', 'forwarder_paper',
]);

const stateOf = (source, row) => (SOURCES[source].state ? SOURCES[source].state(row) : 'filed');
const isSource = s => typeof s === 'string' && Object.hasOwn(SOURCES, s);
/** Whether the link route opens a source's files. `bundle`: for a ZIP. */
const isLinkSource = (s, { bundle = false } = {}) => isSource(s) && (!OWN_ROUTE.includes(s) || (bundle === true && BUNDLE_ONLY.includes(s)));

const sql = (source, jp, columns) => `SELECT ${columns} FROM ${SOURCES[source].from(jp)} WHERE (${SOURCES[source].where(jp)})`;
/** Every row of a source the page may show. */
const listSql = (source, jp) => sql(source, jp, SOURCES[source].columns);
/** One row of a source by its id (one `?`), under the same conditions. */
const oneSql = (source, jp) => `${sql(source, jp, [SOURCES[source].columns, SOURCES[source].linkColumns].filter(Boolean).join(', '))} AND d.id = ?`;

/**
 * Where a row's file is kept, for the link route: { store, key, name, type,
 * etag } ('ours' | 'portal'; an etag to compare, or null), { text, name, type }
 * for a file kept as text, or null when there is nothing to open.
 */
function targetOf(source, row, part = null, opts = {}) {
    if (!isLinkSource(source, opts) || !row || !stateOf(source, row)) return null;
    return SOURCES[source].target(row, part);
}

// ── The other queries ───────────────────────────────────────────────────

// Every container is read, removed and merged ones too: a file may still name
// one. Which are sent is decided last.
const RECORD_SQL = Object.freeze({
    shipments: `SELECT id, reference, name, mode, stage, tracking_ref, booking_ref, bl_number, vessel_name, source_draft_id, merged_into_id,
        (deleted_at IS NOT NULL) AS deleted FROM shipments`,
    drafts: 'SELECT id, name, container_number, shipment_id FROM draft_containers',
    purchaseOrders: 'SELECT id, po_number, supplier, kind FROM purchase_orders WHERE deleted_at IS NULL',
    orders: `SELECT id, purchase_order_id, shipment_id, supplier, jf_code, status, external_container_number, awb_number
        FROM orders WHERE deleted_at IS NULL ORDER BY id`,
    lines: 'SELECT shipment_id, order_id FROM shipment_lines',
    forwarders: 'SELECT id, name, (deleted_at IS NOT NULL) AS deleted FROM forwarders',
});
const PAYMENT_SQL = Object.freeze({
    rows: 'SELECT id, supplier_name, amount, currency, paid_on, bank_ref FROM supplier_payments WHERE deleted_at IS NULL',
    lines: `SELECT l.payment_id, l.target_kind, l.target_id, l.paid_with_json
        FROM supplier_payment_lines l JOIN supplier_payments p ON p.id = l.payment_id AND p.deleted_at IS NULL ORDER BY l.id`,
    extras: "SELECT id, source_kind, source_id FROM payment_extras WHERE deleted_at IS NULL AND source_kind = 'shipment_document'",
    // The name each forwarder is paid under on a container (invoiceForwarders).
    forwarderPayees: `SELECT DISTINCT shipment_id, forwarder_id, supplier_name FROM payment_extras
        WHERE deleted_at IS NULL AND forwarder_id IS NOT NULL AND shipment_id IS NOT NULL`,
});
// What was read off customs documents, whoever sent them: staff files, uploads
// and filed documents alike. Not the same query as the `customs-file` source.
const CHECKS_SQL = `SELECT c.id, c.source, c.forwarder_upload_id, c.forwarder_document_id, c.s3_key, c.status, c.mrn,
        JSON_EXTRACT(c.extract_json, '$.lrn') AS lrn, JSON_EXTRACT(c.extract_json, '$.containerNumbers') AS container_refs,
        JSON_EXTRACT(c.extract_json, '$.invoiceNumbers') AS invoice_refs, JSON_EXTRACT(c.extract_json, '$.items[*].invoiceNumbers') AS item_invoice_refs
    FROM customs_entry_checks c WHERE c.status = 'succeeded'`;
// Who sent the loading photos we filed.
const photoForwarderSql = jp => `SELECT id, forwarder_id FROM ${jp}.forwarder_uploads WHERE kind = 'loading_photo'`;

// ── Records ─────────────────────────────────────────────────────────────

function recordsOf({ shipments = [], drafts = [], purchaseOrders = [], orders = [], lines = [], forwarders = [] }) {
    const boxes = new Map(shipments.map(s => [Number(s.id), s]));
    const poById = new Map(purchaseOrders.map(p => [Number(p.id), p]));
    const poByNumber = new Map(purchaseOrders.map(p => [fold(p.po_number), Number(p.id)]));
    const orderById = new Map(orders.map(o => [Number(o.id), o]));
    const forwarderById = new Map(forwarders.map(f => [Number(f.id), f]));
    const draftById = new Map(drafts.map(d => [Number(d.id), d]));

    /** The container an id leads to now: merges followed, a dead end or a loop ended. */
    const container = (id) => {
        let at = num(id);
        if (at === null || !boxes.has(at)) return null;
        const path = [];
        for (;;) {
            path.push(at);
            const next = num(boxes.get(at).merged_into_id);
            if (next === null || !boxes.has(next)) return at;
            // A loop in the data: the same member of it, wherever it was entered.
            if (path.includes(next)) return Math.min(...path.slice(path.indexOf(next)));
            at = next;
        }
    };
    const isCancelled = s => Boolean(Number(s.deleted)) || s.merged_into_id != null || s.stage === 'CANCELLED';

    const byReference = new Map(shipments.filter(s => clean(s.reference)).map(s => [fold(s.reference), Number(s.id)]));
    const bySourceDraft = new Map(shipments.filter(s => s.source_draft_id != null).map(s => [Number(s.source_draft_id), Number(s.id)]));
    const openNames = new Map();
    for (const s of shipments) {
        if (s.stage !== 'DRAFT' || isCancelled(s) || !clean(s.name)) continue;
        openNames.set(fold(s.name), [...(openNames.get(fold(s.name)) || []), Number(s.id)]);
    }
    const ofReference = ref => (clean(ref) ? container(byReference.get(fold(ref))) : null);
    const ofDraft = (id) => {
        const d = draftById.get(Number(id));
        if (!d) return null;
        return container(d.shipment_id) ?? container(bySourceDraft.get(Number(d.id))) ?? ofReference(d.container_number);
    };

    // The containers each order line is in: its own once booked, and any open
    // (draft or planned) container it is planned into.
    const boxesOf = new Map();
    const putIn = (orderId, boxId) => {
        if (boxId === null || !orderById.has(orderId)) return;
        if (!boxesOf.has(orderId)) boxesOf.set(orderId, new Set());
        boxesOf.get(orderId).add(boxId);
    };
    for (const o of orders) putIn(Number(o.id), container(o.shipment_id));
    for (const l of lines) {
        const s = boxes.get(Number(l.shipment_id));
        if (s && isOpenStage(s.stage) && !isCancelled(s)) putIn(Number(l.order_id), Number(s.id));
    }

    // The suppliers with goods in each container.
    const suppliersIn = new Map();
    for (const [orderId, inBoxes] of boxesOf) {
        const supplier = clean(orderById.get(orderId).supplier);
        if (!supplier) continue;
        for (const box of inBoxes) suppliersIn.set(box, [...(suppliersIn.get(box) || []), supplier]);
    }

    return {
        suppliersIn: box => suppliersIn.get(box) || [],
        boxes, poById, poByNumber, forwarderById, boxesOf, container, isCancelled, ofReference, ofDraft,
        order: id => orderById.get(Number(id)) || null,
        ofOpenName: (name) => { const hits = openNames.get(fold(name)) || []; return hits.length === 1 ? hits[0] : null; },
        orders,
    };
}

// ── Whose invoice ───────────────────────────────────────────────────────

/**
 * Answers, for a row of shipment_payment_documents, the forwarder it is from,
 * or null: a supplier's. An invoice a forwarder emailed is uploaded by staff on
 * the container's INVOICES tab under the forwarder's NAME, with no forwarder
 * id (on 2026-12-03 that was every forwarder's invoice we held). So, in this
 * order, as ShipLine's INVOICES tab (components/payments/forwarderInvoices.ts)
 * and portal_forwarder_documents_v (2026-12-02_50) have it:
 *   1. the id it was filed with (accepted from the portal);
 *   2. a balance invoice on a container, filed under the name of a supplier
 *      with goods on board, is that supplier's;
 *   3. else one filed under the name a forwarder is paid under on that
 *      container is that forwarder's;
 *   4. else one filed under the name of a live forwarder on the Forwarders
 *      list is that forwarder's.
 * Names are compared as sameCompany does ("DCG" is "DCG Logistics Ltd").
 */
function invoiceForwarders(rec, payees = [], forwarders = []) {
    const paidOn = new Map();
    for (const p of payees) {
        const box = rec.container(p.shipment_id);
        if (box === null || p.forwarder_id == null || !clean(p.supplier_name)) continue;
        paidOn.set(box, [...(paidOn.get(box) || []), { id: Number(p.forwarder_id), name: p.supplier_name }]);
    }
    const byId = (a, b) => a.id - b.id;
    for (const list of paidOn.values()) list.sort(byId);
    const listed = forwarders.filter(f => !Number(f.deleted) && clean(f.name)).map(f => ({ id: Number(f.id), name: f.name })).sort(byId);
    return (r) => {
        if (r.forwarder_id != null) return Number(r.forwarder_id);
        const name = clean(r.supplier_name);
        const box = rec.container(r.shipment_id);
        if (r.doc_kind !== 'balance_invoice' || !name || box === null) return null;
        if (rec.suppliersIn(box).some(s => sameCompany(s, name))) return null;
        const hit = (paidOn.get(box) || []).find(p => sameCompany(p.name, name)) || listed.find(f => sameCompany(f.name, name));
        return hit ? hit.id : null;
    };
}

// ── One file's links and references ─────────────────────────────────────

/** Collects a file's links: null for a recorded one, else the kind of guess ('read', 'suggested').
 *  A source adds a guess only where it has nothing recorded, so the two never meet here. */
function linker(rec, livePayments) {
    const found = { containers: new Map(), pos: new Map(), payments: new Map(), suppliers: new Map(), forwarders: new Map() };
    const put = (kind, id, how = null) => {
        if (id === null || id === undefined) return false;
        if (!found[kind].has(id)) found[kind].set(id, how);
        return true;
    };
    const L = {
        container: (id, how) => put('containers', rec.container(id), how),
        openDraft: name => put('containers', rec.ofOpenName(name)),
        box: (kind, reference, draftId, how) => put('containers', (kind === 'draft' ? rec.ofDraft(draftId) : null) ?? rec.ofReference(reference), how),
        po: (id, how) => put('pos', rec.poById.has(Number(id)) && id != null ? Number(id) : null, how),
        poNumber: (text, how) => put('pos', rec.poByNumber.get(fold(text)) ?? null, how),
        payment: id => put('payments', id != null && livePayments.has(Number(id)) ? Number(id) : null),
        forwarder: id => put('forwarders', id != null && rec.forwarderById.has(Number(id)) ? Number(id) : null),
        supplier: (name, how) => put('suppliers', clean(name), how),
        order: (id) => {
            const o = rec.order(id);
            if (!o) return false;
            L.po(o.purchase_order_id);
            for (const box of rec.boxesOf.get(Number(o.id)) || []) put('containers', box);
            return true;
        },
        placed: () => found.containers.size > 0 || found.pos.size > 0,
        links: () => Object.fromEntries(Object.entries(found).map(([kind, map]) => {
            const list = [...map];
            return [kind, kind === 'suppliers' ? list : list.sort((a, b) => a[0] - b[0])];
        })),
    };
    return L;
}

/** Collects a file's references: what was typed first, then what was read and differs. */
function referencer() {
    const found = [];
    const seen = new Set();
    const R = {
        add: (kind, value, read = false) => {
            for (const text of texts(value)) {
                const key = `${kind} ${compact(text)}`;
                if (seen.has(key)) continue;
                seen.add(key);
                found.push({ kind, value: text, read });
            }
        },
        // The newest reading that has a value gives it: one that failed, or read
        // nothing there, does not hide what an earlier one read.
        checks: (rows) => {
            const done = rows.filter(c => c.status === 'succeeded').sort((a, b) => Number(b.id) - Number(a.id));
            const newest = pick => done.map(c => texts(pick(c))).find(list => list.length) || [];
            R.add('mrn', newest(c => c.mrn), true);
            R.add('lrn', newest(c => c.lrn), true);
            R.add('container', newest(c => c.container_refs), true);
            R.add('invoice', newest(c => [...texts(c.invoice_refs), ...texts(c.item_invoice_refs)]), true);
        },
        refs: () => found,
    };
    return R;
}

// ── Payments ────────────────────────────────────────────────────────────

/**
 * Each recorded transfer, with the records its lines name and the files they
 * paid. `targets`: what loadSupplierPaymentTargets answers (a target since
 * deleted is absent and says nothing). `docs`: the payment-doc rows shown.
 * `shown`: the key of every file in the list.
 */
function paymentsOf({ rows = [], lines = [], targets = new Map(), extras = [] }, rec, docs, shown) {
    const sourceOf = new Map(extras.filter(e => e.source_kind === 'shipment_document').map(e => [Number(e.id), Number(e.source_id)]));
    return rows.map((p) => {
        const at = { containers: new Set(), pos: new Set(), forwarders: new Set() };
        const paid = new Map();
        const pay = (key, how = null) => { if (shown.has(key) && (!paid.has(key) || how === null)) paid.set(key, how); };
        const box = id => { if (id !== null && id !== undefined) at.containers.add(id); };
        for (const l of lines) {
            if (Number(l.payment_id) !== Number(p.id)) continue;
            const t = targets.get(`${l.target_kind}:${l.target_id}`);
            if (!t) continue;
            box(rec.container(t.shipmentId));
            if (t.purchaseOrderId != null && rec.poById.has(Number(t.purchaseOrderId))) at.pos.add(Number(t.purchaseOrderId));
            if (t.forwarderId != null && rec.forwarderById.has(Number(t.forwarderId))) at.forwarders.add(Number(t.forwarderId));

            if (l.target_kind === 'balance') {
                // Decided for this line alone. target_id is the balance record
                // (shipment_payments.id), which an invoice's payment_id names.
                const recorded = docs.filter(d => d.payment_id != null && Number(d.payment_id) === Number(l.target_id));
                for (const d of recorded) pay(`payment-doc:${Number(d.id)}`);
                const home = rec.container(t.shipmentId);
                if (home !== null && !recorded.some(d => d.doc_kind === 'balance_invoice')) {
                    // Likely, not recorded. Where several fit, all are shown.
                    for (const d of docs) {
                        if (d.doc_kind === 'balance_invoice' && d.payment_id == null && d.supplier_key === t.supplierKey && rec.container(d.shipment_id) === home) {
                            pay(`payment-doc:${Number(d.id)}`, 'matched');
                        }
                    }
                }
            } else if (l.target_kind === 'pi') {
                if (t.invoiceId != null) pay(`pi:${Number(t.invoiceId)}`);
                let split = l.paid_with_json;
                if (typeof split === 'string') { try { split = JSON.parse(split); } catch { split = null; } }
                for (const e of Array.isArray(split) ? split : []) box(rec.ofReference(e && e.shipmentReference));
            } else if (l.target_kind === 'extra' && sourceOf.has(Number(l.target_id))) {
                pay(`payment-doc:${sourceOf.get(Number(l.target_id))}`);
            }
        }
        const sorted = set => [...set].sort((a, b) => a - b);
        return {
            id: Number(p.id), supplier: clean(p.supplier_name), amount: num(p.amount), currency: clean(p.currency),
            paidOn: clean(p.paid_on), bankRef: clean(p.bank_ref),
            containers: sorted(at.containers), pos: sorted(at.pos), forwarders: sorted(at.forwarders),
            paidFiles: [...paid].sort((a, b) => (a[0] < b[0] ? -1 : 1)),
        };
    });
}

// ── The index ───────────────────────────────────────────────────────────

/**
 * The whole answer of GET /api/v1/files.
 *   records          RECORD_SQL's rows by name
 *   payments         PAYMENT_SQL's rows by name, and `targets`
 *   sources, also    each source's rows, and its second query's
 *   checks           CHECKS_SQL's rows
 *   photoForwarders  photoForwarderSql's rows
 *   unavailable      [{ source, reason }]: what could not be read
 */
function buildIndex({ records, payments, sources, also = {}, checks = [], photoForwarders = [], unavailable = [], now = Date.now() }) {
    const rec = recordsOf(records);
    const livePayments = new Set(payments.rows.map(p => Number(p.id)));
    const photoForwarder = new Map(photoForwarders.map(u => [Number(u.id), u.forwarder_id]));
    const invoiceForwarder = invoiceForwarders(rec, payments.forwarderPayees, records.forwarders);

    const files = [];
    const docs = [];
    for (const [source, def] of Object.entries(SOURCES)) {
        const x = { now, checks, photoForwarder, invoiceForwarder, order: rec.order, also: also[source] || [] };
        const newest = new Map();
        const rows = (sources[source] || []).map(row => ({ row, state: stateOf(source, row) })).filter(r => r.state);
        if (def.family) {
            for (const { row } of rows) {
                const key = def.family(row);
                newest.set(key, Math.max(newest.get(key) || 0, Number(row.id)));
            }
        }
        for (const { row, state } of rows) {
            const is = def.file(row, x);
            const L = linker(rec, livePayments);
            def.link(row, L, x);
            const R = referencer();
            if (def.refs) def.refs(row, R, x);
            files.push({
                source,
                id: Number(row.id),
                type: is.type,
                name: is.name || `${source}-${row.id}`,
                contentType: is.contentType ?? null,
                size: is.size ?? null,
                csv: is.csv ?? null,
                at: row.at_iso || null,
                by: is.by ?? null,
                from: is.from ?? 'staff',
                version: is.version ?? null,
                // The newest row, not the highest version: containers that were
                // merged bring versions of their own.
                current: def.family ? newest.get(def.family(row)) === Number(row.id) : is.current ?? true,
                state,
                mayHaveExpired: is.mayHaveExpired ?? false,
                refs: R.refs(),
                caption: is.caption ?? null,
                widen: is.widen ?? true,
                links: L.links(),
            });
            if (source === 'payment-doc') docs.push(row);
        }
    }

    const paid = paymentsOf(payments, rec, docs, new Set(files.map(f => `${f.source}:${f.id}`)));

    const used = { containers: new Set(), forwarders: new Set() };
    for (const kind of Object.keys(used)) {
        for (const f of files) for (const [id] of f.links[kind]) used[kind].add(id);
        for (const p of paid) for (const id of p[kind]) used[kind].add(id);
    }

    const tracking = new Map();
    for (const o of records.orders || []) {
        const at = rec.container(o.shipment_id);
        if (at !== null) tracking.set(at, [...(tracking.get(at) || []), o.external_container_number, o.awb_number]);
    }
    const distinct = (list) => {
        const out = new Map();
        for (const v of list) if (clean(v) && !out.has(fold(v))) out.set(fold(v), clean(v));
        return [...out.values()];
    };

    const pairs = new Map();
    for (const o of rec.orders) {
        if (o.status === 'DESTROYED' || o.purchase_order_id == null || !rec.poById.has(Number(o.purchase_order_id))) continue;
        for (const at of rec.boxesOf.get(Number(o.id)) || []) {
            if (!rec.isCancelled(rec.boxes.get(at))) pairs.set(`${at}|${Number(o.purchase_order_id)}`, [at, Number(o.purchase_order_id)]);
        }
    }

    return {
        generatedAt: new Date(now).toISOString(),
        files,
        containers: [...rec.boxes.values()].filter(s => !rec.isCancelled(s) || used.containers.has(Number(s.id))).map(s => ({
            id: Number(s.id),
            reference: clean(s.reference),
            name: clean(s.name),
            mode: clean(s.mode),
            stage: clean(s.stage),
            tracking: distinct([...(tracking.get(Number(s.id)) || []), s.tracking_ref]),
            bl: distinct([s.bl_number]),
            booking: distinct([s.booking_ref]),
            vessel: clean(s.vessel_name),
            cancelled: rec.isCancelled(s),
        })),
        purchaseOrders: [...rec.poById.values()].map(p => ({ id: Number(p.id), number: clean(p.po_number), supplier: clean(p.supplier), kind: clean(p.kind) || 'stock' })),
        payments: paid,
        forwarders: [...rec.forwarderById.values()].filter(f => !Number(f.deleted) || used.forwarders.has(Number(f.id))).map(f => ({ id: Number(f.id), name: clean(f.name) })),
        onBoard: [...pairs.values()].sort((a, b) => a[0] - b[0] || a[1] - b[1]),
        unavailable: unavailable.map(u => ({ source: u.source, reason: u.reason })),
    };
}

// ── Errors ──────────────────────────────────────────────────────────────

// Errors after which the transaction, or its snapshot, may be gone: server
// shutdown, lock wait, deadlock, a killed query, a table changed under the
// snapshot, a lost connection, a timeout, an idle disconnect.
const ENDS_SNAPSHOT = new Set([1053, 1205, 1213, 1317, 1412, 2006, 2013, 3024, 4031]);

/**
 * What an error reading ONE source means: the reason that source is missing
 * from the list, or null when the whole request must fail (a lost connection, a
 * snapshot that may be gone, or a bug of ours).
 */
function sourceFailure(e) {
    if (!e || e.fatal || !(Number(e.errno) >= 1000) || /^(PROTOCOL_|ECONN|EPIPE|ETIMEDOUT)/.test(String(e.code || ''))) return null;
    if (ENDS_SNAPSHOT.has(e.errno)) return null;
    if (e.errno === 1049 || e.errno === 1146) return 'NOT_SET_UP';
    if (e.errno === 1142 || e.errno === 1143) return 'NO_ACCESS';
    return 'FAILED';
}

module.exports = {
    MAX_INDEX_BYTES, OWN_ROUTE, BUNDLE_ONLY, SOURCES, FILE_TYPES, RECORD_SQL, PAYMENT_SQL, CHECKS_SQL, photoForwarderSql,
    listSql, oneSql, isSource, isLinkSource, targetOf, buildIndex, sourceFailure, texts,
};
