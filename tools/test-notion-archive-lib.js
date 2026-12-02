'use strict';

// The rules of the Notion archive (src/lib/notion-archive.js;
// docs/notion-archive.md): what each Notion heading is, where an MRN is in a
// customs report's text, which blocks of a page are files, and what the Files
// page is sent. No database, no network.
//
//   npm run test:unit

const { test } = require('node:test');
const assert = require('node:assert/strict');
const A = require('../src/lib/notion-archive');

const NOW = Date.parse('2026-12-02T12:00:00Z');

// ── Headings ────────────────────────────────────────────────────────────

test('every heading the Notion pages use is a type, however it was spelled', () => {
    const cases = {
        'Commercial Invoice & Packing List': 'invoice_packing',
        'Proof of Payments': 'payment_proof',
        'Proof of Payment': 'payment_proof',
        BOLs: 'bill_of_lading',
        BOL: 'bill_of_lading',
        'CDS Documents': 'customs_file',
        'Clearance Instructions': 'clearance_sheet',
        'Forwarder Invoice': 'forwarder_invoice',
        'Forwarder INVOICE': 'forwarder_invoice',
        'Fowarder Invoice': 'forwarder_invoice',
        'QC Carton Invoice': 'qc_invoice',
        'QC Carton Inovice': 'qc_invoice',
        'QC Invoices': 'qc_invoice',
        'QC Cartons': 'qc_invoice',
        'QC Units': 'qc_invoice',
    };
    for (const [heading, type] of Object.entries(cases)) assert.equal(A.sectionType(heading), type, heading);
});

test('a heading nobody has seen is no type, and a note is not a heading', () => {
    assert.equal(A.sectionType('Commodity Codes'), null);
    assert.equal(A.sectionType('Europa payment was adjusted with this credit note'), null);
    assert.equal(A.sectionType('Under Paid duty, submitted the Post Clearance Amendment (PCA) to HMRC'), null);
    assert.equal(A.sectionType(''), null);
    assert.equal(A.sectionType(null), null);
});

test('every type a file can have is listed', () => {
    assert.deepEqual([...A.FILE_TYPES].sort(), [
        'archive_paper', 'bill_of_lading', 'clearance_sheet', 'customs_entry', 'customs_file',
        'forwarder_invoice', 'invoice_packing', 'payment_proof', 'qc_invoice',
    ]);
});

// ── The MRN ─────────────────────────────────────────────────────────────

test('an MRN is found run together and in groups of four', () => {
    assert.deepEqual(A.mrnsIn('MRN: 26GBA6NN7S2RWGNAR6 accepted'), ['26GBA6NN7S2RWGNAR6']);
    assert.deepEqual(A.mrnsIn('[1/2] IM D MRN:26GB CHOL 0Q3N 3QZA R0\n\n[3] FORMS'), ['26GBCHOL0Q3N3QZAR0']);
    assert.deepEqual(A.mrnsIn('mrn: 25gb 9gpn b1zm 9ova r7'), ['25GB9GPNB1ZM9OVAR7']);
    // The text of some reports loses a space between two groups (8 of the 173
    // real ones on 2026-12-02): "26GB 9AB1CDEF NARA R9", "MRN:26GB9AB1 CDEF …".
    assert.deepEqual(A.mrnsIn('AM A MRN: 26GB 9AB1CDEF NARA R9\r\n\r\n[3]'), ['26GB9AB1CDEFNARAR9']);
    assert.deepEqual(A.mrnsIn('AM A MRN:26GB9AB1 CDEF NARA R9\r\n'), ['26GB9AB1CDEFNARAR9']);
});

test('the same MRN printed twice is one, and two different ones are both given', () => {
    assert.deepEqual(A.mrnsIn('26GBA6NN7S2RWGNAR6 … MRN:26GB A6NN 7S2R WGNA R6'), ['26GBA6NN7S2RWGNAR6']);
    assert.deepEqual(A.mrnsIn('26GBA6NN7S2RWGNAR6 and 26GBCHOL0Q3N3QZAR0'), ['26GBA6NN7S2RWGNAR6', '26GBCHOL0Q3N3QZAR0']);
});

test('what only looks like an MRN is not one', () => {
    // Ordinary words after "25GB".
    assert.deepEqual(A.mrnsIn('25GB OF DATA TRANSFER'), []);
    // Spaces anywhere but between groups of four, even with a digit at the end.
    assert.deepEqual(A.mrnsIn('26GB AB CDE FGHI JKLM5'), []);
    assert.deepEqual(A.mrnsIn('26GB A6NN7 S2RW GNAR 6'), []);
    // Seventeen and nineteen characters.
    assert.deepEqual(A.mrnsIn('26GBA6NN7S2RWGNAR'), []);
    assert.deepEqual(A.mrnsIn('26GBA6NN7S2RWGNAR61'), []);
    // The last character is a check digit.
    assert.deepEqual(A.mrnsIn('26GBA6NN7S2RWGNARX'), []);
    // Inside a longer code.
    assert.deepEqual(A.mrnsIn('X26GBA6NN7S2RWGNAR6'), []);
    assert.deepEqual(A.mrnsIn(''), []);
    assert.deepEqual(A.mrnsIn(null), []);
});

test('a customs report with exactly one MRN is a customs entry; anything else stays a customs file', () => {
    assert.deepEqual(A.customsRead('MRN:26GB CHOL 0Q3N 3QZA R0'), { type: 'customs_entry', mrn: '26GBCHOL0Q3N3QZAR0', found: 1 });
    assert.deepEqual(A.customsRead('TRANSOCEAN SHIPPING UK LTD'), { type: 'customs_file', mrn: null, found: 0 });
    assert.deepEqual(A.customsRead('26GBA6NN7S2RWGNAR6 26GBCHOL0Q3N3QZAR0'), { type: 'customs_file', mrn: null, found: 2 });
});

// ── A page's blocks ─────────────────────────────────────────────────────

const heading = text => ({ kind: 'heading', text });
const para = text => ({ kind: 'text', text });
const file = (id, name, over = {}) => ({ kind: 'file', id, name, created: '2026-11-01T09:00:00.000Z', ...over });

test('each file takes the heading above it, in the order of the page', () => {
    const plan = A.planPage([
        heading('Commercial Invoice & Packing List'), file('b1', 'CI.pdf'), file('b2', 'PL.pdf'),
        heading('BOLs'), file('b3', 'BL.pdf'),
        heading('CDS Documents'),
        heading('Proof of Payments'), file('b4', 'proof.pdf'),
    ]);
    assert.deepEqual(plan.files.map(f => [f.blockId, f.type, f.sectionLabel, f.position]), [
        ['b1', 'invoice_packing', 'Commercial Invoice & Packing List', 1],
        ['b2', 'invoice_packing', 'Commercial Invoice & Packing List', 2],
        ['b3', 'bill_of_lading', 'BOLs', 3],
        ['b4', 'payment_proof', 'Proof of Payments', 4],
    ]);
    assert.deepEqual(plan.notes, []);
});

test('a line of text that names a kind of paper is a heading for the files under it, until the next real heading', () => {
    const plan = A.planPage([
        heading('Commercial Invoice & Packing List'), file('b1', 'CI.pdf'),
        para('QC Carton Invoice'), file('b2', 'QC.pdf'),
        heading('BOLs'), file('b3', 'BL.pdf'),
    ]);
    assert.deepEqual(plan.files.map(f => [f.blockId, f.type, f.sectionLabel]), [
        ['b1', 'invoice_packing', 'Commercial Invoice & Packing List'],
        ['b2', 'qc_invoice', 'QC Carton Invoice'],
        ['b3', 'bill_of_lading', 'BOLs'],
    ]);
    assert.deepEqual(plan.notes, []);
});

test('any other text is kept as a note, under its heading', () => {
    const plan = A.planPage([
        heading('CDS Documents'), file('b1', 'entry.pdf'),
        para('Under Paid duty, submitted the Post Clearance Amendment (PCA) to HMRC'),
        para('   '),
        heading('Proof of Payments'), para('Europa payment was adjusted with this credit note'),
    ]);
    assert.deepEqual(plan.notes, [
        'CDS Documents: Under Paid duty, submitted the Post Clearance Amendment (PCA) to HMRC',
        'Proof of Payments: Europa payment was adjusted with this credit note',
    ]);
    assert.deepEqual(plan.files.map(f => f.type), ['customs_file']);
});

test('a file under no heading, or under one nobody has seen, is an archive paper', () => {
    const plan = A.planPage([file('b1', 'loose.pdf'), heading('Something New'), file('b2', 'new.pdf')]);
    assert.deepEqual(plan.files.map(f => [f.type, f.sectionLabel]), [['archive_paper', null], ['archive_paper', 'Something New']]);
});

test('a file with no name is named after its block, and one kept outside Notion is left out and said', () => {
    const plan = A.planPage([
        heading('BOLs'), file('abcdef12-0000-4000-8000-000000000001', null),
        file('b2', 'elsewhere.pdf', { external: true }),
    ]);
    assert.deepEqual(plan.files.map(f => f.name), ['notion-abcdef12']);
    assert.deepEqual(plan.skipped, [{ blockId: 'b2', name: 'elsewhere.pdf', reason: 'kept outside Notion' }]);
});

// ── Names and keys ──────────────────────────────────────────────────────

test('the key is the same every time for a block, under its container, with a name S3 takes', () => {
    const key = A.s3Key(312, 'ABCDEF12-0000-4000-8000-000000000001', 'Commercial Invoice JFA LTD (1)é.pdf');
    assert.equal(key, 'notion-archive/312/abcdef12000040008000000000000001/Commercial_Invoice_JFA_LTD_1_.pdf');
    assert.equal(A.s3Key(312, 'ABCDEF12-0000-4000-8000-000000000001', 'Commercial Invoice JFA LTD (1)é.pdf'), key);
    assert.ok(A.isArchiveKey(key));
    assert.ok(!A.isArchiveKey('purchase-orders/1/PO_1.pdf'));
    assert.ok(!A.isArchiveKey('notion-archive/../secrets'));
});

test('a very long name keeps its ending', () => {
    const key = A.s3Key(1, 'b', `${'x'.repeat(300)}.xlsx`);
    assert.ok(key.endsWith('.xlsx'));
    assert.ok(key.split('/').pop().length <= 120);
});

test('the type of a file is told by its name, and by its first bytes for a PDF', () => {
    assert.equal(A.contentTypeOf('a.PDF'), 'application/pdf');
    assert.equal(A.contentTypeOf('a.xlsx'), 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    assert.equal(A.contentTypeOf('a.xls'), 'application/vnd.ms-excel');
    assert.equal(A.contentTypeOf('a.docx'), 'application/vnd.openxmlformats-officedocument.wordprocessingml.document');
    assert.equal(A.contentTypeOf('a.doc'), 'application/msword');
    assert.equal(A.contentTypeOf('a.png'), 'image/png');
    assert.equal(A.contentTypeOf('a.jpeg'), 'image/jpeg');
    assert.equal(A.contentTypeOf('no-ending'), 'application/octet-stream');
    assert.equal(A.contentTypeOf('no-ending', Buffer.from('%PDF-1.7')), 'application/pdf');
    // A name proves nothing: one that says PDF and is not is not shown as one.
    assert.equal(A.contentTypeOf('a.pdf', Buffer.from('PK\u0003\u0004')), 'application/octet-stream');
});

test('a Notion row is a container only with a number', () => {
    const row = (over = {}) => ({
        pageId: 'P1', container: ' CSGU2205870 ', internal: 312, entity: ['JFA', 'HW'], portDate: '2026-11-01',
        created: '2026-09-01T10:00:00.000Z', ...over,
    });
    assert.deepEqual(A.containerOf(row()), {
        notionPageId: 'P1', internalNumber: 312, containerNumber: 'CSGU2205870', entity: 'HW, JFA', portDate: '2026-11-01',
        notionCreatedAt: '2026-09-01 10:00:00',
    });
    assert.equal(A.containerOf(row({ internal: null })), null);
    assert.equal(A.containerOf(row({ internal: 0 })), null);
    assert.equal(A.containerOf(row({ container: '', entity: [], portDate: null })).containerNumber, null);
    assert.equal(A.containerOf(row({ container: '', entity: [], portDate: null })).entity, null);
    // A date with a time keeps its day; anything else is no date.
    assert.equal(A.containerOf(row({ portDate: '2026-11-01T00:00:00.000+00:00' })).portDate, '2026-11-01');
    assert.equal(A.containerOf(row({ portDate: 'soon' })).portDate, null);
});

// ── What the page is sent ───────────────────────────────────────────────

const containerRow = (id, over = {}) => ({ id, internal_number: 300 + id, container_number: `ABCU000000${id}`, entity: 'JFA', port_date: '2026-11-01', notes: null, ...over });
const fileRow = (id, containerId, over = {}) => ({
    id, container_id: containerId, type: 'bill_of_lading', section_label: 'BOLs', filename: `BL-${id}.pdf`, content_type: 'application/pdf',
    file_size: 1000 + id, mrn: null, at_iso: '2026-11-01T09:00:00Z', s3_key: `notion-archive/301/b${id}/BL-${id}.pdf`, ...over,
});

test('the list has every container, and every file in the shape the Files page reads', () => {
    const got = A.buildArchive({ containers: [containerRow(1), containerRow(2)], files: [fileRow(5, 1)], now: NOW });
    assert.deepEqual(got, {
        generatedAt: '2026-12-02T12:00:00.000Z',
        archive: [
            { id: 1, number: 301, container: 'ABCU0000001', entity: 'JFA', portDate: '2026-11-01', notes: null },
            { id: 2, number: 302, container: 'ABCU0000002', entity: 'JFA', portDate: '2026-11-01', notes: null },
        ],
        files: [{
            source: 'notion', id: 5, type: 'bill_of_lading', name: 'BL-5.pdf', contentType: 'application/pdf', size: 1005, csv: null,
            at: '2026-11-01T09:00:00Z', by: null, from: 'archive', version: null, current: true, state: 'filed', mayHaveExpired: false,
            refs: [], caption: null, widen: false,
            links: { containers: [], pos: [], payments: [], suppliers: [], forwarders: [], archive: [[1, null]] },
        }],
        unavailable: [],
    });
});

test('an MRN is a reference read off the document, and a heading that says more than the type is the caption', () => {
    const got = A.buildArchive({
        containers: [containerRow(1)],
        files: [
            fileRow(5, 1, { type: 'customs_entry', section_label: 'CDS Documents', mrn: '26GBCHOL0Q3N3QZAR0' }),
            fileRow(6, 1, { type: 'qc_invoice', section_label: 'QC Carton Invoice' }),
            fileRow(7, 1, { type: 'archive_paper', section_label: null }),
        ],
        now: NOW,
    });
    assert.deepEqual(got.files.map(f => [f.id, f.refs, f.caption]), [
        [5, [{ kind: 'mrn', value: '26GBCHOL0Q3N3QZAR0', read: true }], null],
        [6, [], 'QC Carton Invoice'],
        [7, [], null],
    ]);
});

test('where a file is kept is never sent, and a file of no container is left out', () => {
    const got = A.buildArchive({ containers: [containerRow(1)], files: [fileRow(5, 1), fileRow(6, 99)], now: NOW });
    assert.deepEqual(got.files.map(f => f.id), [5]);
    assert.ok(!JSON.stringify(got).includes('notion-archive/'));
    assert.ok(!JSON.stringify(got).includes('s3_key'));
});

test('a type this server does not know is an archive paper', () => {
    const got = A.buildArchive({ containers: [containerRow(1)], files: [fileRow(5, 1, { type: 'made_up' })], now: NOW });
    assert.equal(got.files[0].type, 'archive_paper');
});

test('a file opens only from the archive folder', () => {
    assert.deepEqual(A.targetOf(fileRow(5, 1)), { key: 'notion-archive/301/b5/BL-5.pdf', name: 'BL-5.pdf', type: 'application/pdf' });
    assert.equal(A.targetOf(fileRow(5, 1, { s3_key: 'purchase-orders/1/PO_1.pdf' })), null);
    assert.equal(A.targetOf(fileRow(5, 1, { s3_key: null })), null);
    assert.equal(A.targetOf(null), null);
});
