'use strict';

// The rules behind ShipLine's Files page (src/lib/files.js; docs/files.md):
// what each stored file is, which records it belongs to, which references it
// can be found by, and what is never sent. No database, no network.
//
//   npm run test:unit

const { test } = require('node:test');
const assert = require('node:assert/strict');
const F = require('../src/lib/files');

const NOW = Date.parse('2026-11-30T12:00:00Z');
const AT = '2026-11-01T09:00:00Z';
const MRN = '26GB1234567890ABCD';
const OTHER_MRN = '26GB0987654321WXYZ';
const PORTAL_KEY = (folder, n = 1, ext = 'pdf') => `${folder}/00000000-0000-4000-8000-00000000000${n}.${ext}`;

// ── Made-up records ─────────────────────────────────────────────────────

const ship = (id, over = {}) => ({
    id, reference: String(id), name: `Box ${id}`, mode: 'SEA', stage: 'BOOKED', tracking_ref: null, booking_ref: null,
    bl_number: null, vessel_name: null, source_draft_id: null, merged_into_id: null, deleted: 0, ...over,
});
const po = (id, over = {}) => ({ id, po_number: `PO_${id}`, supplier: 'Acme Medical', kind: 'stock', ...over });
const order = (id, poId, shipmentId, over = {}) => ({
    id, purchase_order_id: poId, shipment_id: shipmentId, jf_code: `JF${id}`, status: 'BOOKED',
    external_container_number: null, awb_number: null, ...over,
});

function build(over = {}) {
    const { records = {}, payments = {}, ...rest } = over;
    return F.buildIndex({
        records: {
            shipments: [ship(319), ship(320)],
            drafts: [],
            purchaseOrders: [po(1), po(2, { supplier: 'Beta Ltd' })],
            orders: [order(11, 1, 319), order(12, 2, 320)],
            lines: [],
            forwarders: [{ id: 7, name: 'Quick Freight', deleted: 0 }],
            ...records,
        },
        payments: { rows: [], lines: [], targets: new Map(), extras: [], ...payments },
        sources: {}, also: {}, checks: [], photoForwarders: [], unavailable: [], now: NOW,
        ...rest,
    });
}
const one = (source, row, over = {}) => {
    const { files } = build({ ...over, sources: { ...(over.sources || {}), [source]: [row] } });
    return files.find(f => f.source === source) || null;
};
const linksOf = f => Object.fromEntries(Object.entries(f.links).filter(([, v]) => v.length));
const refsOf = f => f.refs.map(r => [r.kind, r.value, r.read]);

const ROW = {
    'po-pdf': { id: 1, purchase_order_id: 1, version: 2, s3_key: 'purchase-orders/1/PO_1-v2.pdf', file_size: 10, generated_by_email: 'a@us.com', at_iso: AT },
    pi: { id: 2, purchase_order_id: 1, filename: 'PI.pdf', s3_key: 'pi-files/x/PI.pdf', content_type: 'application/pdf', file_size: 11, uploaded_by_email: 'a@us.com', at_iso: AT, pi_submission_id: null },
    'draft-doc': { id: 3, shipment_id: 319, draft_container_name: 'Box 319', version: 1, type: 'supplier-quote', supplier: 'Acme Medical', s3_key: 'd/supplier-quote-v1.pdf', csv_s3_key: 'd/supplier-quote-v1.csv', file_size: 12, csv_file_size: 5, generated_by_email: 'a@us.com', at_iso: AT },
    'qa-doc': { id: 4, ref: 'QA_00001', version: 1, order_ids: [11], order_ids_key: '11', shipment_id: null, s3_key: 'q/QA_00001-v1.pdf', csv_s3_key: null, file_size: 13, csv_file_size: null, generated_by_email: null, at_iso: AT },
    'packing-list': { id: 5, container_kind: 'booked', container_number: '319', draft_container_id: null, supplier_name: 'Acme Medical', filename: 'PL.pdf', content_type: 'application/pdf', file_size: 14, invoice_number: 'INV-5', container_refs: ['ABCD1234567'], version: 1, superseded_by_id: null, source: 'staff', uploaded_by_email: 'a@us.com', at_iso: AT },
    photo: { id: 6, container_kind: 'booked', container_number: '319', draft_container_id: null, filename: 'p.jpg', s3_key: 'container-photos/p.jpg', content_type: 'image/jpeg', file_size: 15, preset: 'Seal', description: 'closed', forwarder_upload_id: null, uploaded_by_email: 'a@us.com', at_iso: AT },
    'payment-doc': { id: 7, shipment_id: 319, purchase_order_id: null, payment_id: null, supplier_payment_id: null, forwarder_id: null, forwarder_upload_id: null, supplier_name: 'Acme Medical', supplier_key: 'acme medical', doc_kind: 'balance_invoice', filename: 'INV.pdf', s3_key: 'shipment-payments/INV.pdf', content_type: 'application/pdf', file_size: 16, invoice_number: 'INV-7', bl_refs: [], container_refs: [], po_refs: [], uploaded_by_email: 'a@us.com', at_iso: AT },
    telex: { id: 8, shipment_id: 319, supplier_name: 'Acme Medical', filename: 'telex.pdf', s3_key: 'telex/t.pdf', content_type: 'application/pdf', file_size: 17, source: 'portal', uploaded_by_email: 's@x.com', at_iso: AT },
    'forwarder-doc': { id: 9, shipment_id: 319, forwarder_id: 7, kind: 'customs_entry', reference: MRN, filename: 'entry.pdf', s3_key: 'forwarder-documents/e.pdf', content_type: 'application/pdf', file_size: 18, forwarder_upload_id: 90, uploaded_by_email: 'f@fwd.com', at_iso: AT },
    clearance: { id: 10, shipment_id: 319, forwarder_id: 7, version: 1, filename: 'ABCD.csv', status: 'sent', created_by_email: 'a@us.com', at_iso: AT },
    'customs-file': { id: 11, shipment_id: 319, kind: null, filename: 'cds.pdf', s3_key: 'customs-checks/u/cds.pdf', content_type: 'application/pdf', file_size: 19, requested_by_email: 'a@us.com', at_iso: AT },
    'qc-report': { id: 12, filename: 'qc.pdf', content_type: 'application/pdf', file_size: 20, supplier: 'Acme (as read)', uploaded_by_email: 'a@us.com', at_iso: AT },
    'visit-file': { id: 13, visit_id: 5, jf_code: null, visit_ref: 'QCV-5', visit_name: 'Acme visit', supplier_name: 'Acme Medical', filename: 'v.png', s3_key: 'qc-visits/v.png', content_type: 'image/png', file_size: 21, uploaded_by_email: null, at_iso: AT },
    'pi-sub': { id: 14, purchase_order_id: 1, po_number: 'PO_1', supplier_name: 'Acme Medical', filename: 'p.pdf', s3_key: PORTAL_KEY('pi'), s3_etag: '"e"', content_type: 'application/pdf', file_size: 22, status: 'submitted', submitted_by_email: 's@x.com', at_iso: AT, created_iso: AT },
    'pl-sub': { id: 15, supplier_name: 'Acme Medical', filename: 'l.pdf', s3_key: PORTAL_KEY('pl'), s3_etag: '"e"', content_type: 'application/pdf', file_size: 23, status: 'submitted', invoice_number: 'INV-15', confirmed_kind: null, confirmed_container_number: null, confirmed_draft_id: null, suggested_kind: 'booked', suggested_container_number: '319', suggested_draft_id: null, submitted_by_email: 's@x.com', at_iso: AT, created_iso: AT },
    'ci-sub': { id: 16, supplier_name: 'Acme Medical', filename: 'c.pdf', s3_key: PORTAL_KEY('ci'), s3_etag: '"e"', content_type: 'application/pdf', file_size: 24, status: 'submitted', invoice_number: 'INV-16', confirmed_shipment_id: null, suggested_shipment_id: 319, submitted_by_email: 's@x.com', at_iso: AT, created_iso: AT },
    'fwd-upload': { id: 17, shipment_id: 319, forwarder_id: 7, kind: 'customs_entry', note: '26gb 1234-5678 90abcd', filename: 'e.pdf', final_key: 'files/fwd/17/t.pdf', content_type: 'application/pdf', file_size: 25, upload_status: 'sent', review_status: 'open', user_email: 'f@fwd.com', at_iso: AT },
    'telex-sub': { id: 18, shipment_id: 319, supplier_payment_id: null, supplier_name: 'Acme Medical', status: 'open', filename: 't.pdf', final_s3_key: `files/sup/18/${PORTAL_KEY('x').slice(2)}`, final_etag: '"e"', content_type: 'application/pdf', file_size: 26, user_email: 's@x.com', at_iso: AT },
    transfer: { id: 19, direction: 'from_supplier', supplier_name: 'Acme Medical', filename: 'x.zip', content_type: 'application/zip', file_size: 27, status: 'sent', sender_email: 's@x.com', at_iso: AT },
};
ROW['signed-pi'] = { ...ROW.pi, id: 21, filename: 'signed.pdf' };
ROW['po-payment'] = { ...ROW.pi, id: 22, filename: 'slip.pdf' };

// ── The shape, and what never leaves ────────────────────────────────────

test('every source has a sample row here, so none is left untested', () => {
    assert.deepEqual(Object.keys(ROW).sort(), Object.keys(F.SOURCES).sort());
});

test('what each source is called and where it belongs', () => {
    const got = {};
    for (const [source, row] of Object.entries(ROW)) {
        const f = one(source, row, {
            also: { 'qc-report': [{ qc_report_id: 12, order_id: 11, jf_code: 'JF11', lot_number: 'L1' }], 'visit-file': [{ visit_id: 5, order_id: 12 }] },
        });
        got[source] = [f.type, f.name, f.from, f.state, linksOf(f)];
    }
    const acme = [['Acme Medical', null]];
    const box = [[319, null]];
    assert.deepEqual(got, {
        'po-pdf': ['po_pdf', 'PO_1-v2.pdf', 'staff', 'filed', { pos: [[1, null]] }],
        pi: ['proforma', 'PI.pdf', 'staff', 'filed', { pos: [[1, null]] }],
        'signed-pi': ['signed_pi', 'signed.pdf', 'staff', 'filed', { pos: [[1, null]] }],
        'po-payment': ['po_payment', 'slip.pdf', 'staff', 'filed', { pos: [[1, null]] }],
        'draft-doc': ['request_to_send', 'supplier-quote-v1.pdf', 'staff', 'filed', { containers: box, suppliers: acme }],
        'qa-doc': ['qa_sheet', 'QA_00001-v1.pdf', 'staff', 'filed', { containers: box, pos: [[1, null]] }],
        'packing-list': ['packing_list', 'PL.pdf', 'staff', 'filed', { containers: box, suppliers: acme }],
        photo: ['container_photo', 'p.jpg', 'staff', 'filed', { containers: box }],
        'payment-doc': ['supplier_invoice', 'INV.pdf', 'staff', 'filed', { containers: box, suppliers: acme }],
        telex: ['telex_release', 'telex.pdf', 'supplier', 'filed', { containers: box, suppliers: acme }],
        'forwarder-doc': ['customs_entry', 'entry.pdf', 'forwarder', 'filed', { containers: box, forwarders: [[7, null]] }],
        clearance: ['clearance_sheet', 'ABCD.csv', 'staff', 'filed', { containers: box, forwarders: [[7, null]] }],
        'customs-file': ['customs_file', 'cds.pdf', 'staff', 'filed', { containers: box }],
        'qc-report': ['qc_report', 'qc.pdf', 'staff', 'filed', { containers: box, pos: [[1, null]] }],
        'visit-file': ['qc_visit_file', 'v.png', 'staff', 'filed', { containers: [[320, null]], pos: [[2, null]], suppliers: acme }],
        'pi-sub': ['proforma', 'p.pdf', 'supplier', 'waiting', { pos: [[1, null]], suppliers: acme }],
        'pl-sub': ['packing_list', 'l.pdf', 'supplier', 'waiting', { containers: [[319, 'suggested']], suppliers: acme }],
        'ci-sub': ['supplier_invoice', 'c.pdf', 'supplier', 'waiting', { containers: [[319, 'suggested']], suppliers: acme }],
        'fwd-upload': ['customs_entry', 'e.pdf', 'forwarder', 'waiting', { containers: box, forwarders: [[7, null]] }],
        'telex-sub': ['telex_release', 't.pdf', 'supplier', 'waiting', { containers: box, suppliers: acme }],
        transfer: ['supplier_file', 'x.zip', 'supplier', 'filed', { suppliers: acme }],
    });
});

test('the index has exactly these keys, and nothing a row carries besides', () => {
    const SECRET = 'SECRET-VALUE';
    const sources = Object.fromEntries(Object.entries(ROW).map(([s, row]) => [s, [{
        ...row, public_url: SECRET, csv_public_url: SECRET, notes: SECRET, comments: SECRET, extract_json: { bank: { iban: SECRET }, rawText: SECRET },
        iban: SECRET, account_number: SECRET, csv: SECRET, decided_note: SECRET, filed_key: SECRET, in_key: SECRET,
        ...(s === 'fwd-upload' ? {} : { note: SECRET }),
    }]]));
    sources['fwd-upload'].push({ ...ROW['fwd-upload'], id: 99, kind: 'invoice', note: SECRET });
    const index = build({
        sources,
        payments: { rows: [{ id: 3, supplier_name: 'Acme Medical', amount: '10.50', currency: 'USD', paid_on: '2026-11-02', bank_ref: 'REF', note: SECRET, created_by_email: SECRET }] },
    });
    const text = JSON.stringify(index);
    assert.equal(text.includes(SECRET), false);
    for (const row of Object.values(ROW)) for (const k of ['s3_key', 'csv_s3_key', 'final_key', 'final_s3_key']) {
        if (row[k]) assert.equal(text.includes(row[k]), false, `${k} ${row[k]}`);
    }
    const keys = o => Object.keys(o).sort();
    assert.deepEqual(keys(index), ['containers', 'files', 'forwarders', 'generatedAt', 'onBoard', 'payments', 'purchaseOrders', 'unavailable']);
    for (const f of index.files) {
        assert.deepEqual(keys(f), ['at', 'by', 'caption', 'contentType', 'csv', 'current', 'from', 'id', 'links', 'mayHaveExpired', 'name', 'refs', 'size', 'source', 'state', 'type', 'version', 'widen']);
        assert.deepEqual(keys(f.links), ['containers', 'forwarders', 'payments', 'pos', 'suppliers']);
        for (const r of f.refs) assert.deepEqual(keys(r), ['kind', 'read', 'value']);
    }
    assert.deepEqual(keys(index.containers[0]), ['bl', 'booking', 'cancelled', 'id', 'mode', 'name', 'reference', 'stage', 'tracking', 'vessel']);
    assert.deepEqual(keys(index.purchaseOrders[0]), ['id', 'kind', 'number', 'supplier']);
    assert.deepEqual(keys(index.payments[0]), ['amount', 'bankRef', 'containers', 'currency', 'forwarders', 'id', 'paidFiles', 'paidOn', 'pos', 'supplier']);
    assert.deepEqual(keys(index.forwarders[0]), ['id', 'name']);
    assert.equal(index.generatedAt, '2026-11-30T12:00:00.000Z');
});

test('no list query selects a public URL, a note it does not need, bank details or a whole extract', () => {
    for (const source of Object.keys(F.SOURCES)) {
        const sql = F.listSql(source, '`jportal`');
        assert.equal(/public_url|\bnotes\b|\bcomments\b|rawText|\$\.bank|iban|account_number|decided_note|\*\s+FROM/i.test(sql), false, source);
        assert.equal(/extract_json(?!, '\$\.(invoiceNumber|blRefs|containerRefs|containerNumbers|poRefs)')/.test(sql), false, source);
        if (source !== 'fwd-upload') assert.equal(/\bd\.note\b/.test(sql), false, source);
    }
    assert.equal(/\bd\.csv\b/.test(F.listSql('clearance', '`jportal`')), false);
    assert.equal(/\bd\.csv\b/.test(F.oneSql('clearance', '`jportal`')), true);
});

// ── What is shown ───────────────────────────────────────────────────────

test('a list and a link read the same rows: the same FROM and WHERE, the link by id as well', () => {
    for (const source of Object.keys(F.SOURCES)) {
        const tail = sql => sql.slice(sql.indexOf(' FROM '));
        assert.equal(tail(F.oneSql(source, '`jportal`')), `${tail(F.listSql(source, '`jportal`'))} AND d.id = ?`, source);
        assert.match(F.listSql(source, '`jportal`'), / WHERE \(.+\)$/s, source);
    }
});

test('the rows each source shows', () => {
    const where = s => F.listSql(s, '`jportal`').replace(/\s+/g, ' ').replace(/^.*? WHERE /, '');
    for (const s of ['po-pdf', 'pi', 'signed-pi', 'po-payment']) assert.equal(where(s), '(d.deleted_at IS NULL AND po.deleted_at IS NULL)');
    for (const s of ['draft-doc', 'qa-doc', 'packing-list', 'photo', 'payment-doc', 'telex', 'forwarder-doc', 'visit-file']) assert.equal(where(s), '(d.deleted_at IS NULL)', s);
    assert.equal(where('qc-report'), "(d.deleted_at IS NULL AND d.status <> 'awaiting_upload')");
    assert.equal(where('clearance'), "(n.status IN ('sent', 'sending'))");
    for (const s of ['pi-sub', 'pl-sub', 'ci-sub']) assert.equal(where(s), "(d.status IN ('submitted', 'rejected', 'withdrawn'))", s);
    assert.equal(where('customs-file'), "(d.source = 'staff' AND d.bucket = 'ours' AND NOT EXISTS (SELECT 1 FROM customs_entry_checks e WHERE e.source = 'staff' AND e.bucket = 'ours' AND e.s3_key = d.s3_key AND e.id < d.id))");
    assert.match(F.listSql('fwd-upload', '`jportal`').replace(/\s+/g, ' '), /WHERE \(d\.upload_status IN \('sent', 'withdrawn'\) AND d\.final_key IS NOT NULL AND d\.final_key <> ''\)$/);
});

test('a supplier file tagged as a telex release is listed once', () => {
    const flat = s => F.listSql(s, '`jportal`').replace(/\s+/g, ' ');
    const live = "f.direction = 'from_supplier' AND f.status = 'sent' AND f.final_s3_key IS NOT NULL AND f.final_s3_key <> ''";
    assert.ok(flat('telex-sub').endsWith(`WHERE (d.status IN ('open', 'rejected') AND ${live})`));
    assert.ok(flat('transfer').endsWith("WHERE (d.status IN ('sent', 'withdrawn') AND NOT EXISTS (SELECT 1 FROM `jportal`.telex_submissions t"
        + " WHERE t.transfer_id = d.id AND (t.status = 'received' OR (t.status IN ('open', 'rejected')"
        + ` AND ${live.replace(/f\./g, 'd.')}))))`));
});

test('forwarder uploads: waiting, sent back and taken back show; accepted and never sent do not', () => {
    const state = over => { const f = one('fwd-upload', { ...ROW['fwd-upload'], ...over }); return f && f.state; };
    assert.equal(state({}), 'waiting');
    assert.equal(state({ review_status: 'rejected' }), 'rejected');
    assert.equal(state({ upload_status: 'withdrawn' }), 'withdrawn');
    assert.equal(state({ review_status: 'received' }), null);
    assert.equal(state({ upload_status: 'draft' }), null);
    assert.equal(state({ final_key: null }), null);
    assert.equal(state({ upload_status: 'withdrawn', final_key: null }), null);
});

test('states of the other uploads and of a clearance sheet', () => {
    for (const s of ['pi-sub', 'pl-sub', 'ci-sub']) {
        assert.deepEqual(['submitted', 'rejected', 'withdrawn', 'imported'].map(status => one(s, { ...ROW[s], status })?.state ?? null),
            ['waiting', 'rejected', 'withdrawn', null], s);
    }
    assert.deepEqual(['open', 'rejected', 'received', 'void'].map(status => one('telex-sub', { ...ROW['telex-sub'], status })?.state ?? null), ['waiting', 'rejected', null, null]);
    assert.deepEqual(['sent', 'withdrawn'].map(status => one('transfer', { ...ROW.transfer, status }).state), ['filed', 'withdrawn']);
    assert.deepEqual(['sent', 'sending', 'failed'].map(status => one('clearance', { ...ROW.clearance, status })?.state ?? null), ['filed', 'unconfirmed', null]);
    // Withdrawn (2026-12-17): still listed for our team, said as withdrawn, whatever the email's status.
    assert.deepEqual(['sent', 'sending'].map(status => one('clearance', { ...ROW.clearance, status, withdrawn_at: '2026-12-17 15:00:00' }).state), ['withdrawn', 'withdrawn']);
    assert.match(F.listSql('clearance', '`jportal`'), /\bd\.withdrawn_at\b/);
});

test('a packing list put back to submitted shows as waiting, whatever packing_list_id it keeps', () => {
    assert.equal(one('pl-sub', { ...ROW['pl-sub'], status: 'submitted', packing_list_id: 5 }).state, 'waiting');
});

test('kinds of document', () => {
    const pay = over => one('payment-doc', { ...ROW['payment-doc'], ...over }).type;
    assert.deepEqual([pay({}), pay({ forwarder_id: 7 }), pay({ doc_kind: 'remittance' }), pay({ doc_kind: 'remittance', forwarder_id: 7 }), pay({ doc_kind: 'other' })],
        ['supplier_invoice', 'forwarder_invoice', 'payment_proof', 'payment_proof', 'payment_paper']);
    assert.deepEqual(['quote', 'forwarder-quote', 'supplier-quote', null].map(type => one('draft-doc', { ...ROW['draft-doc'], type }).type),
        ['delivery_quote', 'quote_request', 'request_to_send', 'delivery_quote']);
    assert.deepEqual(['bill_of_lading', 'customs_draft', 'customs_entry'].map(kind => one('forwarder-doc', { ...ROW['forwarder-doc'], kind }).type),
        ['bill_of_lading', 'customs_draft', 'customs_entry']);
    assert.deepEqual(['invoice', 'loading_photo', 'bill_of_lading'].map(kind => one('fwd-upload', { ...ROW['fwd-upload'], kind }).type),
        ['forwarder_invoice', 'container_photo', 'bill_of_lading']);
    assert.deepEqual([null, 'customs_draft'].map(kind => one('customs-file', { ...ROW['customs-file'], kind }).type), ['customs_file', 'customs_draft']);
    assert.equal(one('transfer', { ...ROW.transfer, direction: 'to_supplier' }).type, 'staff_file');
    assert.equal(one('transfer', { ...ROW.transfer, direction: 'to_supplier' }).from, 'staff');
});

test('a forwarder\'s invoice our team filed by hand, under its name and with no id, is still the forwarder\'s', () => {
    const inv = (over = {}, world = {}) => {
        const f = one('payment-doc', { ...ROW['payment-doc'], supplier_name: 'Quick Freight', ...over }, world);
        return [f.type, linksOf(f)];
    };
    const theirs = ['forwarder_invoice', { containers: [[319, null]], forwarders: [[7, null]] }];
    assert.deepEqual(inv(), theirs);
    // Another spelling of the same company.
    assert.deepEqual(inv({ supplier_name: 'quick freight ltd' }), theirs);
    // The name it is paid under on this container, which the Forwarders list does not have.
    const payees = { payments: { forwarderPayees: [{ shipment_id: 319, forwarder_id: 7, supplier_name: 'QF Shipping' }] } };
    assert.deepEqual(inv({ supplier_name: 'QF Shipping' }, payees), theirs);
    assert.equal(inv({ supplier_name: 'QF Shipping', shipment_id: 320 }, payees)[0], 'supplier_invoice');
    assert.equal(inv({ supplier_name: 'QF Shipping' })[0], 'supplier_invoice');
    // A supplier with goods on board keeps its own paper, whatever the Forwarders list says.
    const onBoard = { records: { orders: [order(11, 1, 319, { supplier: 'Quick Freight Co' })] } };
    assert.deepEqual(inv({}, onBoard), ['supplier_invoice', { containers: [[319, null]], suppliers: [['Quick Freight', null]] }]);
    assert.equal(inv({}, { records: { orders: [order(11, 1, 320, { supplier: 'Quick Freight' })] } })[0], 'forwarder_invoice');
    // Not a forwarder we still list, not on a container, or not an invoice.
    assert.equal(inv({}, { records: { forwarders: [{ id: 7, name: 'Quick Freight', deleted: 1 }] } })[0], 'supplier_invoice');
    assert.equal(inv({ shipment_id: null })[0], 'supplier_invoice');
    assert.deepEqual(inv({ doc_kind: 'remittance' }), ['payment_proof', { containers: [[319, null]], suppliers: [['Quick Freight', null]] }]);
    // The id it was filed with decides first.
    const two = { records: { forwarders: [{ id: 7, name: 'Quick Freight', deleted: 0 }, { id: 8, name: 'Other Freight', deleted: 0 }] } };
    assert.deepEqual(inv({ forwarder_id: 8 }, two), ['forwarder_invoice', { containers: [[319, null]], forwarders: [[8, null]] }]);
});

test('every type a file can have is on the list the page is checked against, and none is there for nothing', () => {
    const seen = new Set();
    const see = (source, over = {}) => seen.add(one(source, { ...ROW[source], ...over }).type);
    for (const s of Object.keys(ROW)) see(s);
    for (const over of [{ forwarder_id: 7 }, { doc_kind: 'remittance' }, { doc_kind: 'other' }]) see('payment-doc', over);
    for (const type of ['quote', 'forwarder-quote']) see('draft-doc', { type });
    for (const kind of ['invoice', 'loading_photo', 'bill_of_lading', 'customs_draft', 'some_new_kind']) see('fwd-upload', { kind });
    see('transfer', { direction: 'to_supplier' });
    assert.deepEqual([...seen].sort(), [...F.FILE_TYPES].sort());
});

test('who a file came from', () => {
    assert.equal(one('pi', { ...ROW.pi, pi_submission_id: 4 }).from, 'supplier');
    assert.equal(one('packing-list', { ...ROW['packing-list'], source: 'portal' }).from, 'supplier');
    assert.equal(one('telex', { ...ROW.telex, source: 'staff' }).from, 'staff');
    assert.equal(one('payment-doc', { ...ROW['payment-doc'], forwarder_upload_id: 4 }).from, 'forwarder');
    // Our team add a forwarder's paper themselves too: that row has no upload
    // behind it, and the email on it is ours (docs/forwarder-containers.md).
    const added = one('forwarder-doc', { ...ROW['forwarder-doc'], forwarder_upload_id: null, kind: 'other', reference: null });
    assert.deepEqual([added.from, added.type, added.links.forwarders, refsOf(added)], ['staff', 'forwarder_paper', [[7, null]], []]);
    const entry = one('forwarder-doc', { ...ROW['forwarder-doc'], forwarder_upload_id: null }, { checks: [check(1, { source: 'document', forwarder_document_id: 9, mrn: OTHER_MRN })] });
    assert.deepEqual([entry.from, refsOf(entry)], ['staff', [['mrn', MRN, false], ['mrn', OTHER_MRN, true]]]);
    const photo = one('photo', { ...ROW.photo, forwarder_upload_id: 44 }, { photoForwarders: [{ id: 44, forwarder_id: 7 }] });
    assert.deepEqual([photo.from, photo.links.forwarders], ['forwarder', [[7, null]]]);
});

test('a photo says what it shows; a CSV beside a PDF is part of the same file', () => {
    assert.equal(one('photo', ROW.photo).caption, 'Seal: closed');
    assert.equal(one('photo', { ...ROW.photo, description: null }).caption, 'Seal');
    assert.equal(one('photo', { ...ROW.photo, preset: null, description: ' ' }).caption, null);
    assert.deepEqual(one('draft-doc', ROW['draft-doc']).csv, { size: 5 });
    assert.equal(one('qa-doc', ROW['qa-doc']).csv, null);
    assert.deepEqual([one('draft-doc', ROW['draft-doc']).contentType, one('clearance', ROW.clearance).contentType], ['application/pdf', 'text/csv']);
});

test('only an unaccepted PI, packing list or invoice older than 180 days may have expired', () => {
    const at = days => new Date(NOW - days * 86400000).toISOString();
    for (const s of ['pi-sub', 'pl-sub', 'ci-sub']) {
        assert.deepEqual([179, 180, 181].map(d => one(s, { ...ROW[s], created_iso: at(d) }).mayHaveExpired), [false, false, true], s);
    }
    assert.equal(one('fwd-upload', { ...ROW['fwd-upload'], created_iso: at(900), at_iso: at(900) }).mayHaveExpired, false);
});

// ── Versions ────────────────────────────────────────────────────────────

test('the newest of a family is current; older ones keep their own ids', () => {
    const cur = (source, rows, over) => build({ ...over, sources: { [source]: rows } }).files.map(f => [f.id, f.current]).sort((a, b) => a[0] - b[0]);
    const pdf = ROW['po-pdf'];
    assert.deepEqual(cur('po-pdf', [{ ...pdf, id: 1, version: 1 }, { ...pdf, id: 2, version: 2 }, { ...pdf, id: 3, version: 1, purchase_order_id: 2 }]), [[1, false], [2, true], [3, true]]);
    const d = ROW['draft-doc'];
    assert.deepEqual(cur('draft-doc', [
        { ...d, id: 1 }, { ...d, id: 2, version: 2 }, { ...d, id: 3, type: 'quote' }, { ...d, id: 4, supplier: 'Beta Ltd' },
        { ...d, id: 5, shipment_id: 320 }, { ...d, id: 6, supplier: null },
    ]), [[1, false], [2, true], [3, true], [4, true], [5, true], [6, true]]);
    const q = ROW['qa-doc'];
    assert.deepEqual(cur('qa-doc', [{ ...q, id: 1 }, { ...q, id: 2, version: 2 }, { ...q, id: 3, order_ids_key: '12' }]), [[1, false], [2, true], [3, true]]);
    const c = ROW.clearance;
    assert.deepEqual(cur('clearance', [{ ...c, id: 1 }, { ...c, id: 2, version: 2 }, { ...c, id: 3, forwarder_id: 8 }]), [[1, false], [2, true], [3, true]]);
    const p = ROW['packing-list'];
    assert.deepEqual(cur('packing-list', [{ ...p, id: 1, superseded_by_id: 2 }, { ...p, id: 2 }]), [[1, false], [2, true]]);
    assert.deepEqual(cur('pi', [{ ...ROW.pi, id: 1 }, { ...ROW.pi, id: 2 }]), [[1, true], [2, true]]);
});

test('after two containers were merged, the newest document is current even when its version is lower', () => {
    const d = ROW['draft-doc'];
    const { files } = build({ sources: { 'draft-doc': [{ ...d, id: 1, version: 3 }, { ...d, id: 2, version: 1 }] } });
    assert.deepEqual(files.map(f => [f.id, f.current]).sort(), [[1, false], [2, true]]);
});

// ── Containers ──────────────────────────────────────────────────────────

test('a merged container leads to the one that replaced it; a dead end or a loop ends', () => {
    const at = (shipments, id) => linksOf(one('telex', { ...ROW.telex, shipment_id: id }, { records: { shipments } })).containers;
    assert.deepEqual(at([ship(1, { merged_into_id: 2, deleted: 1 }), ship(2, { merged_into_id: 3, deleted: 1 }), ship(3)], 1), [[3, null]]);
    assert.deepEqual(at([ship(1, { merged_into_id: 99, deleted: 1 })], 1), [[1, null]]);
    const loop = [ship(1, { merged_into_id: 2, deleted: 1 }), ship(2, { merged_into_id: 3, deleted: 1 }), ship(3, { merged_into_id: 2, deleted: 1 })];
    assert.deepEqual([at(loop, 1), at(loop, 2), at(loop, 3)], [[[2, null]], [[2, null]], [[2, null]]]);
    assert.equal(at([ship(5)], 1), undefined);
});

test('a cancelled container is sent only when a file or a payment is on it, and says so', () => {
    const shipments = [ship(1), ship(2, { stage: 'CANCELLED' }), ship(3, { deleted: 1 }), ship(4, { merged_into_id: 99 }), ship(5, { deleted: 1 })];
    const shown = over => build({ records: { shipments, orders: [] }, ...over }).containers.map(c => [c.id, c.cancelled]).sort();
    assert.deepEqual(shown(), [[1, false]]);
    const rows = [2, 3, 4].map(id => ({ ...ROW.telex, id, shipment_id: id }));
    assert.deepEqual(shown({ sources: { telex: rows } }), [[1, false], [2, true], [3, true], [4, true]]);
    assert.deepEqual(shown({ payments: {
        rows: [{ id: 3, supplier_name: 'A', amount: '1', currency: 'USD', paid_on: null, bank_ref: null }],
        lines: [{ payment_id: 3, target_kind: 'balance', target_id: 9, paid_with_json: null }],
        targets: new Map([['balance:9', { shipmentId: 5, supplierKey: 'a' }]]),
    } }), [[1, false], [5, true]]);
});

test('packing lists and photos find their container by its number or its draft', () => {
    const records = {
        shipments: [ship(319), ship(400, { reference: null, stage: 'DRAFT', name: 'Draft one' }), ship(401, { reference: null, source_draft_id: 52 }), ship(402, { reference: 'AB-9' })],
        drafts: [{ id: 50, name: 'x', container_number: null, shipment_id: 400 }, { id: 52, name: 'y', container_number: null, shipment_id: null }, { id: 53, name: 'z', container_number: 'ab-9', shipment_id: null }],
    };
    for (const source of ['packing-list', 'photo']) {
        const at = over => linksOf(one(source, { ...ROW[source], ...over }, { records })).containers;
        assert.deepEqual(at({}), [[319, null]], source);
        assert.deepEqual(at({ container_number: ' ab-9 ' }), [[402, null]], source);
        assert.deepEqual(at({ container_kind: 'draft', container_number: null, draft_container_id: 50 }), [[400, null]], source);
        assert.deepEqual(at({ container_kind: 'draft', container_number: null, draft_container_id: 52 }), [[401, null]], source);
        assert.deepEqual(at({ container_kind: 'draft', container_number: null, draft_container_id: 53 }), [[402, null]], source);
        assert.equal(at({ container_number: 'no such box' }), undefined, source);
    }
});

test('a draft document with no container id uses the one open draft of that name, never one of two', () => {
    const at = shipments => linksOf(one('draft-doc', { ...ROW['draft-doc'], shipment_id: null, draft_container_name: 'Draft one' }, { records: { shipments, orders: [] } })).containers;
    const draft = (id, over) => ship(id, { stage: 'DRAFT', reference: null, name: 'Draft one', ...over });
    assert.deepEqual(at([draft(1)]), [[1, null]]);
    assert.equal(at([draft(1), draft(2)]), undefined);
    assert.equal(at([draft(1, { stage: 'PLANNED' })]), undefined);
    assert.equal(at([draft(1, { stage: 'BOOKED' })]), undefined);
    assert.equal(at([draft(1, { deleted: 1 })]), undefined);
    assert.equal(at([draft(1, { merged_into_id: 2 })]), undefined);
});

test('a container is found by every number it goes by', () => {
    const { containers } = build({ records: {
        shipments: [ship(1, { deleted: 1, merged_into_id: 319 }), ship(319, { tracking_ref: 'OLD1', booking_ref: 'BK1', bl_number: 'BL1', vessel_name: 'Ever' })],
        orders: [order(1, 1, 319, { external_container_number: ' ABCD1234567 ' }), order(2, 1, 319, { awb_number: '123-456', external_container_number: 'abcd1234567' }), order(3, 1, 1, { awb_number: '999' })],
    } });
    assert.deepEqual(containers, [{
        id: 319, reference: '319', name: 'Box 319', mode: 'SEA', stage: 'BOOKED', tracking: ['ABCD1234567', '123-456', '999', 'OLD1'], bl: ['BL1'], booking: ['BK1'], vessel: 'Ever', cancelled: false,
    }]);
});

test('on board: live lines of booked containers, and the planned lines of open ones', () => {
    const { onBoard } = build({ records: {
        shipments: [ship(1), ship(2, { stage: 'DRAFT' }), ship(3, { stage: 'PLANNED' }), ship(4), ship(5, { deleted: 1, merged_into_id: 1 }), ship(6, { deleted: 1 })],
        purchaseOrders: [po(1), po(2), po(3)],
        orders: [
            order(1, 1, 1), order(2, 1, 1), order(3, 2, 5), order(4, 3, 1, { status: 'DESTROYED' }), order(5, 99, 1), order(6, null, 1),
            order(7, 3, null), order(8, 2, 6),
        ],
        lines: [{ shipment_id: 2, order_id: 7 }, { shipment_id: 3, order_id: 7 }, { shipment_id: 4, order_id: 7 }, { shipment_id: 2, order_id: 4 }, { shipment_id: 2, order_id: 404 }],
    } });
    assert.deepEqual(onBoard, [[1, 1], [1, 2], [2, 3], [3, 3]]);
});

// ── Order lines ─────────────────────────────────────────────────────────

test('files of order lines name exactly their own POs and containers, and take no more', () => {
    // PO 1 is split: line 11 in 319, line 13 in 320.
    const records = { orders: [order(11, 1, 319), order(13, 1, 320), order(14, 2, null, { status: 'DESTROYED' })], lines: [] };
    const qc = one('qc-report', ROW['qc-report'], { records, also: { 'qc-report': [{ qc_report_id: 12, order_id: 11, jf_code: 'JF11', lot_number: ' L1 ' }, { qc_report_id: 77, order_id: 13, jf_code: 'JF13', lot_number: null }] } });
    assert.deepEqual([qc.widen, linksOf(qc), refsOf(qc)], [false, { containers: [[319, null]], pos: [[1, null]] }, [['jf', 'JF11', false], ['lot', 'L1', false]]]);
    const unlinked = one('qc-report', ROW['qc-report'], { records });
    assert.deepEqual([unlinked.widen, linksOf(unlinked)], [false, { suppliers: [['Acme (as read)', 'read']] }]);
    const visit = jf => one('visit-file', { ...ROW['visit-file'], jf_code: jf }, { records, also: { 'visit-file': [{ visit_id: 5, order_id: 11 }, { visit_id: 5, order_id: 13 }, { visit_id: 6, order_id: 14 }] } });
    assert.deepEqual([visit(null).widen, visit(null).links.containers, visit(' jf13 ').links.containers], [false, [[319, null], [320, null]], [[320, null]]]);
    // Visit 6's line is of PO 2: it is not visit 5's.
    assert.deepEqual(visit(null).links.pos, [[1, null]]);
    assert.deepEqual(refsOf(visit(null)), [['visit', 'QCV-5', false], ['visit', 'Acme visit', false]]);
    const qa = one('qa-doc', { ...ROW['qa-doc'], order_ids: '[13, 14, 404]', shipment_id: 319 }, { records });
    assert.deepEqual([qa.widen, linksOf(qa), refsOf(qa)], [false, { containers: [[319, null], [320, null]], pos: [[1, null], [2, null]] }, [['qa', 'QA_00001', false]]]);
    for (const s of ['po-pdf', 'payment-doc', 'forwarder-doc', 'transfer']) assert.equal(one(s, ROW[s]).widen, true, s);
});

test('a line in an open container is on board there', () => {
    const records = { shipments: [ship(2, { stage: 'DRAFT' })], orders: [order(11, 1, null)], lines: [{ shipment_id: 2, order_id: 11 }] };
    assert.deepEqual(one('qa-doc', ROW['qa-doc'], { records }).links.containers, [[2, null]]);
});

// ── Guesses ─────────────────────────────────────────────────────────────

test('a portal suggestion is a guess, only while the upload waits and nothing is confirmed', () => {
    const pl = over => linksOf(one('pl-sub', { ...ROW['pl-sub'], ...over })).containers;
    assert.deepEqual(pl({}), [[319, 'suggested']]);
    assert.deepEqual(pl({ confirmed_kind: 'booked', confirmed_container_number: '320' }), [[320, null]]);
    assert.equal(pl({ status: 'rejected' }), undefined);
    assert.deepEqual(pl({ status: 'withdrawn', confirmed_kind: 'booked', confirmed_container_number: '320' }), [[320, null]]);
    const ci = over => linksOf(one('ci-sub', { ...ROW['ci-sub'], ...over })).containers;
    assert.deepEqual([ci({}), ci({ confirmed_shipment_id: 320 }), ci({ status: 'rejected' })], [[[319, 'suggested']], [[320, null]], undefined]);
});

test('a PO number read off an invoice is a guess, exact, and only when nothing else places the invoice', () => {
    const pos = over => linksOf(one('payment-doc', { ...ROW['payment-doc'], shipment_id: null, po_refs: [' po_1 ', 'PO_1', 'PO_99', 'PO_', null], ...over })).pos;
    assert.deepEqual(pos({}), [[1, 'read']]);
    assert.equal(pos({ shipment_id: 319 }), undefined);
    assert.deepEqual(pos({ purchase_order_id: 2 }), [[2, null]]);
    assert.deepEqual(pos({ purchase_order_id: 99 }), [[1, 'read']]);
});

// ── References ──────────────────────────────────────────────────────────

const check = (id, over) => ({ id, source: 'upload', forwarder_upload_id: null, forwarder_document_id: null, s3_key: 'k', status: 'succeeded', mrn: null, lrn: null, container_refs: null, invoice_refs: null, item_invoice_refs: null, ...over });

test('the MRN typed and the MRN read are both kept when they differ, and once when they agree', () => {
    for (const [label, source, row, key] of [
        ['waiting', 'fwd-upload', ROW['fwd-upload'], { forwarder_upload_id: 17 }],
        ['rejected', 'fwd-upload', { ...ROW['fwd-upload'], review_status: 'rejected' }, { forwarder_upload_id: 17 }],
        ['withdrawn', 'fwd-upload', { ...ROW['fwd-upload'], upload_status: 'withdrawn' }, { forwarder_upload_id: 17 }],
        ['filed, checked as an upload', 'forwarder-doc', ROW['forwarder-doc'], { forwarder_upload_id: 90 }],
        ['filed, checked as a document', 'forwarder-doc', ROW['forwarder-doc'], { source: 'document', forwarder_document_id: 9 }],
    ]) {
        const refs = mrn => refsOf(one(source, row, { checks: [check(1, { ...key, mrn })] }));
        assert.deepEqual(refs(OTHER_MRN), [['mrn', MRN, false], ['mrn', OTHER_MRN, true]], label);
        assert.deepEqual(refs(MRN), [['mrn', MRN, false]], label);
        assert.deepEqual(refs(null), [['mrn', MRN, false]], label);
    }
});

test('a staff customs file carries what was read off it, whatever its shape, from every rerun', () => {
    const own = { source: 'staff', s3_key: ROW['customs-file'].s3_key };
    const refs = checks => refsOf(one('customs-file', ROW['customs-file'], { checks }));
    assert.deepEqual(refs([check(1, { ...own, mrn: 'ODD1' })]), [['mrn', 'ODD1', true]]);
    assert.deepEqual(refs([check(1, { ...own, s3_key: 'another', mrn: MRN })]), []);
    assert.deepEqual(refs([check(1, { source: 'upload', s3_key: own.s3_key, mrn: MRN })]), []);
    // A later run that failed, or read nothing, does not hide an earlier MRN; a later one that read one does.
    assert.deepEqual(refs([check(3, { ...own, status: 'failed', mrn: 'BAD' }), check(1, { ...own, mrn: MRN }), check(2, { ...own })]), [['mrn', MRN, true]]);
    assert.deepEqual(refs([check(2, { ...own, mrn: OTHER_MRN }), check(1, { ...own, mrn: MRN })]), [['mrn', OTHER_MRN, true]]);
});

test('the other references of a customs entry', () => {
    const f = one('customs-file', ROW['customs-file'], { checks: [check(4, {
        source: 'staff', s3_key: ROW['customs-file'].s3_key, mrn: MRN, lrn: '"EC-1"', container_refs: '["ABCD1234567", null, "null", " "]',
        invoice_refs: ['INV-1'], item_invoice_refs: [['inv 1', 'INV-2'], []],
    })] });
    assert.deepEqual(refsOf(f), [['mrn', MRN, true], ['lrn', 'EC-1', true], ['container', 'ABCD1234567', true], ['invoice', 'INV-1', true], ['invoice', 'INV-2', true]]);
});

test('a draft customs entry or an invoice has no typed MRN: its note is only a note', () => {
    for (const kind of ['customs_draft', 'invoice']) assert.deepEqual(refsOf(one('fwd-upload', { ...ROW['fwd-upload'], kind })), [], kind);
    assert.deepEqual(refsOf(one('fwd-upload', { ...ROW['fwd-upload'], note: 'not an mrn' })), []);
});

test('references of invoices, packing lists and portal uploads', () => {
    assert.deepEqual(refsOf(one('payment-doc', { ...ROW['payment-doc'], invoice_number: '"INV-7"', bl_refs: '["BL9"]', container_refs: ['ABCD1234567'], po_refs: ['PO_1'] })),
        [['invoice', 'INV-7', true], ['bl', 'BL9', true], ['container', 'ABCD1234567', true], ['po', 'PO_1', true]]);
    assert.deepEqual(refsOf(one('packing-list', ROW['packing-list'])), [['invoice', 'INV-5', true], ['container', 'ABCD1234567', true]]);
    assert.deepEqual(refsOf(one('pi-sub', ROW['pi-sub'])), [['po', 'PO_1', false]]);
    assert.deepEqual(refsOf(one('pl-sub', ROW['pl-sub'])), [['invoice', 'INV-15', true]]);
    assert.deepEqual(refsOf(one('ci-sub', ROW['ci-sub'])), [['invoice', 'INV-16', true]]);
});

test('text out of stored JSON: parsed or not, nested, and never the word null', () => {
    assert.deepEqual(F.texts('"A"'), ['A']);
    assert.deepEqual(F.texts('00123'), ['00123']);
    assert.deepEqual(F.texts('1e5'), ['1e5']);
    assert.deepEqual(F.texts(['a', ['b', null, 7, { x: 1 }], ' ', 'NULL']), ['a', 'b', '7']);
    assert.deepEqual(F.texts('["a","b"]'), ['a', 'b']);
    assert.deepEqual(F.texts('["broken'), ['["broken']);
    for (const v of [null, undefined, '', 'null', {}]) assert.deepEqual(F.texts(v), []);
});

// ── Payments ────────────────────────────────────────────────────────────

const payment = (id, over = {}) => ({ id, supplier_name: 'Acme Medical', amount: '100.50', currency: 'USD', paid_on: '2026-11-02', bank_ref: 'REF1', ...over });
const line = (payment_id, target_kind, target_id, paid_with_json = null) => ({ payment_id, target_kind, target_id, paid_with_json });
const inv = (id, over = {}) => ({ ...ROW['payment-doc'], id, ...over });
const balance = (shipmentId, supplierKey = 'acme medical') => ({ shipmentId, supplierKey, purchaseOrderId: null });

test('a file belongs to the transfer of supplier_payment_id, and never to one that merely shares a balance record\'s number', () => {
    const payments = { rows: [payment(5), payment(6)], lines: [], targets: new Map() };
    const direct = row => one('payment-doc', row, { payments }).links.payments;
    assert.deepEqual(direct(inv(1, { supplier_payment_id: 5 })), [[5, null]]);
    assert.deepEqual(direct(inv(1, { payment_id: 5 })), []);
    assert.deepEqual(direct(inv(1, { supplier_payment_id: 404 })), []);
    assert.deepEqual(one('telex-sub', { ...ROW['telex-sub'], supplier_payment_id: 6 }, { payments }).links.payments, [[6, null]]);
    assert.deepEqual(one('telex-sub', { ...ROW['telex-sub'], supplier_payment_id: 404 }, { payments }).links.payments, []);
    // Balance record 5 is paid by transfer 6: the invoice is 6's, not 5's.
    const index = build({
        payments: { rows: [payment(5), payment(6)], lines: [line(6, 'balance', 5)], targets: new Map([['balance:5', balance(319)]]) },
        sources: { 'payment-doc': [inv(1, { payment_id: 5 })] },
    });
    assert.deepEqual(index.payments.map(p => [p.id, p.paidFiles]), [[5, []], [6, [['payment-doc:1', null]]]]);
});

test('with no recorded invoice, container and supplier name the likely ones, decided line by line', () => {
    const paid = (docs, lines, targets) => Object.fromEntries(build({
        payments: { rows: [payment(5), payment(6)], lines, targets: new Map(Object.entries(targets)) }, sources: { 'payment-doc': docs },
    }).payments.map(p => [p.id, p.paidFiles]));
    // Two payments and two unassigned invoices: every pair, each a likely match.
    assert.deepEqual(paid([inv(1), inv(2)], [line(5, 'balance', 50), line(6, 'balance', 60)], { 'balance:50': balance(319), 'balance:60': balance(319) }), {
        5: [['payment-doc:1', 'matched'], ['payment-doc:2', 'matched']], 6: [['payment-doc:1', 'matched'], ['payment-doc:2', 'matched']],
    });
    // One transfer, two containers: 319 has its invoice on record, 320 is still matched.
    assert.deepEqual(paid([inv(1, { payment_id: 50 }), inv(2, { shipment_id: 320 }), inv(3)], [line(5, 'balance', 50), line(5, 'balance', 60)], { 'balance:50': balance(319), 'balance:60': balance(320) })[5],
        [['payment-doc:1', null], ['payment-doc:2', 'matched']]);
    // A proof kept on the balance record is linked, and does not stand for its invoice.
    assert.deepEqual(paid([inv(1, { payment_id: 50, doc_kind: 'remittance' }), inv(2)], [line(5, 'balance', 50)], { 'balance:50': balance(319) })[5],
        [['payment-doc:1', null], ['payment-doc:2', 'matched']]);
    // Never another supplier's, another container's, another record's, or another kind of paper.
    assert.deepEqual(paid([inv(1, { supplier_key: 'beta' }), inv(2, { shipment_id: 320 }), inv(3, { payment_id: 77 }), inv(4, { doc_kind: 'other' }), inv(5, { shipment_id: null })],
        [line(5, 'balance', 50)], { 'balance:50': balance(319) })[5], []);
    // A balance whose container is not known is not matched with invoices that have none.
    assert.deepEqual(paid([inv(1, { shipment_id: null }), inv(2, { shipment_id: 404 })], [line(5, 'balance', 50)], { 'balance:50': balance(404) })[5], []);
    // A target since deleted says nothing.
    assert.deepEqual(paid([inv(1, { payment_id: 50 })], [line(5, 'balance', 50)], {})[5], []);
});

test('what each kind of line pays for', () => {
    const index = build({
        records: { purchaseOrders: [po(1), po(2), po(3)] },
        payments: {
            rows: [payment(5)],
            lines: [line(5, 'pi', 70, '[{"shipmentReference":" 320 ","amount":5},{"shipmentReference":"nope","amount":5}]'), line(5, 'po_deposit', 2), line(5, 'extra', 80), line(5, 'extra', 81), line(5, 'qc', 12), line(5, 'balance', 50)],
            targets: new Map([
                ['pi:70', { purchaseOrderId: 1, invoiceId: 2, shipmentId: null }], ['po_deposit:2', { purchaseOrderId: 2, shipmentId: null }],
                ['extra:80', { purchaseOrderId: 404, shipmentId: 319, forwarderId: 7 }], ['extra:81', { purchaseOrderId: null, shipmentId: null, forwarderId: 404 }],
                ['qc:12', { purchaseOrderId: 3, shipmentId: null }], ['balance:50', balance(319)],
            ]),
            extras: [{ id: 80, source_kind: 'shipment_document', source_id: 7 }, { id: 81, source_kind: 'shipment_document', source_id: 404 }, { id: 99, source_kind: 'shipment_document', source_id: 7 }],
        },
        sources: { pi: [ROW.pi], 'payment-doc': [ROW['payment-doc']] },
    });
    assert.deepEqual(index.payments, [{
        id: 5, supplier: 'Acme Medical', amount: 100.5, currency: 'USD', paidOn: '2026-11-02', bankRef: 'REF1',
        containers: [319, 320], pos: [1, 2, 3], forwarders: [7], paidFiles: [['payment-doc:7', null], ['pi:2', null]],
    }]);
});

test('a forwarder since removed from the list is named only where a file still needs it', () => {
    const forwarders = [{ id: 7, name: 'Quick Freight', deleted: 1 }, { id: 8, name: 'Other', deleted: 0 }, { id: 9, name: 'Gone', deleted: 1 }];
    assert.deepEqual(build({ records: { forwarders }, sources: { 'forwarder-doc': [ROW['forwarder-doc']] } }).forwarders.map(f => f.id), [7, 8]);
    assert.deepEqual(build({ records: { forwarders } }).forwarders.map(f => f.id), [8]);
});

test('nothing points at a record that was not sent', () => {
    const index = build({
        records: { purchaseOrders: [po(1)], orders: [order(11, 1, 319), order(12, 2, 320)] },
        sources: { pi: [{ ...ROW.pi, purchase_order_id: 404 }], 'forwarder-doc': [{ ...ROW['forwarder-doc'], forwarder_id: 404, shipment_id: 404 }], 'qa-doc': [{ ...ROW['qa-doc'], order_ids: [12] }] },
    });
    assert.deepEqual(index.files.map(f => [f.source, linksOf(f)]), [['pi', {}], ['qa-doc', { containers: [[320, null]] }], ['forwarder-doc', {}]]);
});

// ── Opening a file ──────────────────────────────────────────────────────

test('the three sources whose opening is recorded are not opened by the link route', () => {
    assert.deepEqual([...F.OWN_ROUTE].sort(), ['packing-list', 'qc-report', 'transfer']);
    for (const s of Object.keys(F.SOURCES)) assert.equal(F.isLinkSource(s), !F.OWN_ROUTE.includes(s), s);
    for (const s of ['nope', '', null, undefined, 'toString', '__proto__', 'constructor']) assert.equal(F.isLinkSource(s), false, String(s));
});

test('a QC report can be put in a ZIP of files, and the other two recorded sources cannot', () => {
    assert.deepEqual(F.BUNDLE_ONLY, ['qc-report']);
    for (const s of Object.keys(F.SOURCES)) {
        assert.equal(F.isLinkSource(s, { bundle: true }), !['packing-list', 'transfer'].includes(s), s);
        assert.equal(F.isLinkSource(s, { bundle: false }), !F.OWN_ROUTE.includes(s), s);
    }
    for (const s of ['nope', '__proto__', 'constructor', null]) assert.equal(F.isLinkSource(s, { bundle: true }), false, String(s));
    const row = { ...ROW['qc-report'], s3_key: 'qc-reports/u/qc.pdf' };
    assert.deepEqual(F.targetOf('qc-report', row, null, { bundle: true }), { store: 'ours', key: 'qc-reports/u/qc.pdf', name: 'qc.pdf', type: 'application/pdf', etag: null });
    assert.equal(F.targetOf('qc-report', row, null), null);
    assert.equal(F.targetOf('qc-report', row, 'csv', { bundle: true }), null);
    for (const s of ['packing-list', 'transfer']) assert.equal(F.targetOf(s, { ...ROW[s], s3_key: 'k' }, null, { bundle: true }), null, s);
    // Its key is read to open it, and never for the list.
    assert.equal(/s3_key/.test(F.listSql('qc-report', '`jportal`')), false);
    assert.equal(/d\.s3_key/.test(F.oneSql('qc-report', '`jportal`')), true);
});

test('where each file is kept, and under which name it is served', () => {
    const t = (s, over = {}, part = null) => F.targetOf(s, { ...ROW[s], ...over }, part);
    const ours = (key, name, type) => ({ store: 'ours', key, name, type, etag: null });
    assert.deepEqual(t('po-pdf'), ours('purchase-orders/1/PO_1-v2.pdf', 'PO_1-v2.pdf', 'application/pdf'));
    assert.deepEqual(t('payment-doc'), ours('shipment-payments/INV.pdf', 'INV.pdf', 'application/pdf'));
    assert.deepEqual(t('draft-doc'), ours('d/supplier-quote-v1.pdf', 'supplier-quote-v1.pdf', 'application/pdf'));
    assert.deepEqual(t('draft-doc', {}, 'csv'), ours('d/supplier-quote-v1.csv', 'supplier-quote-v1.csv', 'text/csv'));
    assert.equal(t('qa-doc', {}, 'csv'), null);
    assert.equal(t('pi', {}, 'csv'), null);
    assert.equal(t('pi', { s3_key: null }), null);
    assert.deepEqual(t('customs-file'), ours('customs-checks/u/cds.pdf', 'cds.pdf', 'application/pdf'));
    assert.deepEqual(t('photo', { content_type: null }).type, null);
    assert.deepEqual(t('clearance', { csv: 'a,b' }), { text: 'a,b', name: 'ABCD.csv', type: 'text/csv' });
    assert.equal(t('clearance', { csv: null }), null);
    for (const s of ['pi', 'pl', 'ci']) {
        assert.deepEqual(t(`${s}-sub`), { store: 'portal', key: PORTAL_KEY(s), name: ROW[`${s}-sub`].filename, type: 'application/pdf', etag: '"e"' });
        assert.equal(t(`${s}-sub`, { s3_key: PORTAL_KEY('xx') }), null, s);
        assert.equal(t(`${s}-sub`, { s3_key: `${s}/../secret.pdf` }), null, s);
    }
    // The forwarder upload's stored ETag is its staging object's, so it is not compared.
    assert.deepEqual(t('fwd-upload', { s3_etag: '"staging"' }), { store: 'portal', key: 'files/fwd/17/t.pdf', name: 'e.pdf', type: 'application/pdf', etag: null });
    for (const final_key of ['files/in/x.pdf', 'files/fwd/../help/x.pdf', 'files/fwd/18/t.pdf', 'files/fwd/17/a/b.pdf', null]) assert.equal(t('fwd-upload', { final_key }), null, String(final_key));
    assert.deepEqual(t('telex-sub'), { store: 'portal', key: ROW['telex-sub'].final_s3_key, name: 't.pdf', type: 'application/pdf', etag: '"e"' });
    assert.equal(t('telex-sub', { final_s3_key: 'files/staff/x.pdf' }), null);
});

test('a row the index hides has nothing to open', () => {
    assert.equal(F.targetOf('fwd-upload', { ...ROW['fwd-upload'], review_status: 'received' }, null), null);
    assert.equal(F.targetOf('pi-sub', { ...ROW['pi-sub'], status: 'imported' }, null), null);
    assert.equal(F.targetOf('clearance', { ...ROW.clearance, status: 'failed', csv: 'a' }, null), null);
    assert.notEqual(F.targetOf('fwd-upload', { ...ROW['fwd-upload'], upload_status: 'withdrawn' }, null), null);
});

// ── Errors ──────────────────────────────────────────────────────────────

test('which errors cost one source, and which cost the whole list', () => {
    const e = (errno, over = {}) => Object.assign(new Error('x'), { errno, sqlState: '42000' }, over);
    assert.deepEqual([1049, 1146].map(n => F.sourceFailure(e(n))), ['NOT_SET_UP', 'NOT_SET_UP']);
    assert.deepEqual([1142, 1143].map(n => F.sourceFailure(e(n))), ['NO_ACCESS', 'NO_ACCESS']);
    assert.deepEqual([1054, 1267, 1271].map(n => F.sourceFailure(e(n))), ['FAILED', 'FAILED', 'FAILED']);
    for (const n of [1053, 1205, 1213, 1317, 1412, 2006, 2013, 3024, 4031]) assert.equal(F.sourceFailure(e(n)), null, String(n));
    assert.equal(F.sourceFailure(e(1146, { fatal: true })), null);
    assert.equal(F.sourceFailure(e(1146, { code: 'PROTOCOL_CONNECTION_LOST' })), null);
    for (const bad of [new Error('bug'), new TypeError('x'), Object.assign(new Error('net'), { errno: -104, code: 'ECONNRESET' }), null, undefined]) assert.equal(F.sourceFailure(bad), null);
});

test('the size limit fits Lambda once the list is base64', () => {
    assert.equal(F.MAX_INDEX_BYTES, 4300000);
    assert.ok(Math.ceil(F.MAX_INDEX_BYTES / 3) * 4 < 6 * 1024 * 1024 - 64 * 1024);
});
