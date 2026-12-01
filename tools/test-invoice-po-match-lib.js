'use strict';

// Unit tests for "a commercial invoice must match the PO"
// (src/lib/invoice-po-match.js) and its wiring into the invoice's read. No
// database, no model call, no email.
//   node --test tools/test-invoice-po-match-lib.js

const test = require('node:test');
const assert = require('node:assert/strict');
const L = require('../src/lib/invoice-po-match');
const { compareInvoiceToContainer, matchInvoiceToPo } = require('../src/services/shipment-payment-extract');
const { answersOf, rememberingJudge } = require('../src/services/invoice-description-judge');

const NOW = Date.parse('2026-12-01T12:00:00Z');
const SUPPLIER = 'Suzhou Sunmed Co., Ltd';
const po = (id, lines) => ({ id, poNumber: `PO_00${id}J`, supplier: SUPPLIER, supplierKey: SUPPLIER.toLowerCase(), currency: 'USD', lines });
const CONTEXT = {
    shipment: { reference: '324' },
    purchaseOrders: [
        po(301, [{ jfCode: 'JF1001', productName: 'Nitrile Gloves Medium', quantity: 1000, unitPrice: 2 }]),
        po(302, [{ jfCode: 'JF2001', productName: 'Gauze Swab 10cm', quantity: 500, unitPrice: 1 }]),
    ],
};
const gloves = (over = {}) => ({ poRef: 'PO_00301J', jfCode: 'JF1001', description: 'Nitrile Gloves Medium', qty: 1000, unitPrice: 2, amount: 2000, ...over });
const gauze = (over = {}) => ({ poRef: 'PO_00302J', jfCode: 'JF2001', description: 'Gauze Swab 10cm', qty: 500, unitPrice: 1, amount: 500, ...over });
const DOC = { shipment_id: 74, doc_kind: 'balance_invoice' };

async function match(lines, { answers = new Map(), doc = DOC, context = CONTEXT } = {}) {
    const extract = { documentKind: 'balance_invoice', poRefs: [], lines };
    const check = compareInvoiceToContainer({ extract, context, supplierName: SUPPLIER });
    return matchInvoiceToPo({ doc, extract, check, context, supplierName: SUPPLIER, judge: async () => answers });
}
const kinds = m => m.issues.map(i => i.kind);
const rowOf = (poMatch, decision = null) => ({ ...DOC, extract_json: { invoiceNumber: 'INV-1', poMatch }, po_decision_json: decision });

test('same descriptions and quantities: a match, with nothing to decide', async () => {
    const m = await match([gloves(), gauze()]);
    assert.equal(m.verdict, 'match');
    assert.deepEqual(m.poNumbers.sort(), ['PO_00301J', 'PO_00302J']);
    assert.equal(L.poMatchOf(rowOf(m), NOW).state, 'clear');
});

test('another quantity is flagged; a product split over two invoice lines is added up', async () => {
    const m = await match([gloves({ qty: 900, amount: 1800 }), gauze()]);
    assert.deepEqual(m.issues.map(i => [i.kind, i.po, i.invoice]), [['quantity', 1000, 900]]);
    assert.equal(m.verdict, 'inconsistent');
    assert.equal((await match([gloves({ qty: 990, amount: 1980 }), gloves({ qty: 10, amount: 20 }), gauze()])).verdict, 'match');
});

test('descriptions: the model\'s "same" passes, "different" and "unsure" do not', async () => {
    const lines = [gloves({ description: 'NITRILE EXAM GLOVES SIZE L' }), gauze()];
    const said = verdict => new Map([['0.0', { verdict, reason: 'Size L, not Medium.' }]]);
    assert.equal((await match(lines, { answers: said('same') })).verdict, 'match');
    const different = await match(lines, { answers: said('different') });
    assert.equal(different.verdict, 'inconsistent');
    assert.deepEqual(different.issues.map(i => [i.kind, i.invoice, i.reason]), [['description', 'NITRILE EXAM GLOVES SIZE L', 'Size L, not Medium.']]);
    assert.equal((await match(lines, { answers: said('unsure') })).verdict, 'unverified');
});

test('the PO side is the name the PO prints, not our internal one (container 316)', async () => {
    const context = { ...CONTEXT, purchaseOrders: [po(286, [{
        jfCode: 'HW0482', productName: 'MH-SILVNOTCH-50', poDescription: 'Silver Notched Wire Hangers - Pack of 50', quantity: 1362, unitPrice: 2.02,
    }])] };
    const line = description => ({ poRef: 'PO_00286J', jfCode: 'HW0482', description, qty: 1362, unitPrice: 2.02, amount: 2751.24 });
    for (const code of ['MH-SILVNOTCH-50', 'MH-SILVNOTCH -50']) {
        const m = await match([line(code)], { context });
        assert.equal(m.verdict, 'inconsistent');
        assert.deepEqual(m.issues.map(i => [i.kind, i.po, i.invoice]), [['description', 'Silver Notched Wire Hangers - Pack of 50', code]]);
        assert.equal(L.poMatchOf(rowOf(m), NOW).state, 'needs_decision');
    }
    assert.equal((await match([line('Silver Notched Wire Hangers - Pack of 50')], { context })).verdict, 'match');
    // Words go to the model; a PO that itself prints the code matches it.
    assert.equal((await match([line('Silver wire hanger, 50 pcs')], { context, answers: new Map([['0.0', { verdict: 'same', reason: null }]]) })).verdict, 'match');
    const coded = { ...CONTEXT, purchaseOrders: [po(286, [{ jfCode: 'HW0482', productName: 'MH-SILVNOTCH-50', quantity: 1362, unitPrice: 2.02 }])] };
    assert.equal((await match([line('MH-SILVNOTCH-50')], { context: coded })).verdict, 'match');
});

test('the review before import asks the model once per pair, and again when it had no clear answer', async () => {
    const asked = [];
    let verdict = 'unsure';
    const judge = rememberingJudge(async (pairs) => {
        asked.push(pairs.map(p => p.id));
        return verdict === null ? null : new Map(pairs.map(p => [p.id, { verdict, reason: null }]));
    });
    const pair = (id, invoiceDescription) => ({ id, poDescription: 'Gloves', invoiceDescription, needsModel: true });
    assert.equal((await judge([pair('0.0', 'Nitrile gloves')], {})).get('0.0').verdict, 'unsure');
    verdict = null;
    assert.equal(await judge([pair('0.0', 'Nitrile gloves')], {}), null);
    verdict = 'different';
    await judge([pair('0.0', 'Nitrile gloves')], {});
    // Another shipment numbers its lines differently: the same words are not asked again.
    const again = await judge([pair('3.0', 'Nitrile gloves'), pair('4.0', 'Vinyl gloves')], {});
    assert.equal(again.get('3.0').verdict, 'different');
    assert.deepEqual(asked, [['0.0'], ['0.0'], ['0.0'], ['4.0']]);
});

test('what could not be compared is never a pass', async () => {
    const reworded = [gloves({ description: 'Gloves' }), gauze()];
    assert.deepEqual(kinds(await match(reworded, { answers: null })), ['descriptions_unchecked'], 'the model did not answer');
    assert.deepEqual(kinds(await match(reworded)), ['description_unsure'], 'it left this pair out');
    assert.deepEqual(kinds(await match([gloves({ description: null }), gauze()])), ['description_unsure']);
    assert.deepEqual(kinds(await match([gloves({ qty: null }), gauze()])), ['quantity_unread']);
    assert.deepEqual(kinds(await match([])), ['no_lines']);
});

test('one invoice per PO: another PO\'s goods are not missing from it; its own are', async () => {
    assert.equal((await match([gloves()])).verdict, 'match');
    const context = { ...CONTEXT, purchaseOrders: [po(301, [...CONTEXT.purchaseOrders[0].lines, { jfCode: 'JF1002', productName: 'Face Mask', quantity: 50, unitPrice: 1 }])] };
    assert.deepEqual(kinds(await match([gloves()], { context })), ['not_on_invoice']);
});

test('goods not on the PO are flagged; a charge is not goods', async () => {
    const stranger = { poRef: null, jfCode: null, sku: 'X9', description: 'Bandage', qty: 7, unitPrice: 3, amount: 21 };
    assert.deepEqual(kinds(await match([gloves(), gauze(), stranger])), ['not_on_po']);
    const charge = { poRef: null, jfCode: null, sku: null, description: 'Plate charge', qty: null, unitPrice: null, amount: 80 };
    assert.equal((await match([gloves(), gauze(), charge])).verdict, 'match');
});

test('only a supplier\'s invoice for goods in a container is asked about', async () => {
    for (const doc of [
        { ...DOC, shipment_id: null }, { ...DOC, doc_kind: 'remittance' },
        { ...DOC, forwarder_id: 3 }, { ...DOC, forwarder_upload_id: 9 },
    ]) assert.equal(await match([gloves()], { doc }), null);
    assert.equal(await match([gloves()], { context: { shipment: {}, purchaseOrders: [] } }), null);
});

test('an approval covers the issues that were on screen and no others', async () => {
    const short = await match([gloves({ qty: 900 }), gauze()]);
    const approved = { id: 'd1', decision: 'approved', issueKeys: short.issues.map(i => i.key) };
    assert.equal(L.poMatchOf(rowOf(short), NOW).state, 'needs_decision');
    assert.equal(L.poMatchOf(rowOf(short, approved), NOW).state, 'approved');
    const shorter = await match([gloves({ qty: 800 }), gauze()]);
    assert.equal(L.poMatchOf(rowOf(shorter, approved), NOW).state, 'needs_decision');
});

test('a rejection stands whatever a later read says, until someone approves it', async () => {
    const row = rowOf(await match([gloves(), gauze()]), JSON.stringify({ id: 'd1', decision: 'rejected', issueKeys: [] }));
    const current = L.poMatchOf(row, NOW);
    assert.equal(current.state, 'rejected');
    assert.equal(L.decisionRefusal({ row, current, decision: 'approved', revision: current.revision }), null);
    assert.equal(L.decisionRefusal({ row, current, decision: 'rejected', revision: current.revision }).code, 'ALREADY_DECIDED');
});

test('a read from before this existed asks nothing and holds nothing', () => {
    assert.equal(L.poMatchOf({ ...DOC, extract_json: { check: { verdict: 'differs' } } }, NOW), null);
    assert.equal(L.poMatchOf({ ...DOC, extract_json: null }, NOW), null);
    assert.deepEqual(L.holdingInvoices([{ id: 1, poMatch: null }]), []);
});

test('nobody decides while it is read, on another revision, or when it matches', async () => {
    const row = rowOf(await match([gloves({ qty: 900 }), gauze()]));
    const current = L.poMatchOf(row, NOW);
    const code = (over, revision = current.revision) => L.decisionRefusal({ row, current, decision: 'approved', revision, ...over })?.code;
    assert.equal(code({}), undefined);
    assert.equal(code({}, 'other'), 'STALE');
    assert.equal(code({ row: { ...row, extract_status: 'processing' } }), 'BEING_READ');
    assert.equal(code({ current: { ...current, state: 'clear' } }), 'NOTHING_TO_DECIDE');
});

test('what replaces an invoice that holds a payment', () => {
    const doc = (id, state, invoiceNumber, poNumbers = ['PO_1']) => ({ id, filename: `${id}.pdf`, poMatch: { state, invoiceNumber, poNumbers } });
    const held = docs => L.holdingInvoices(docs).map(d => d.id);
    assert.deepEqual(held([doc(1, 'needs_decision', 'A')]), [1]);
    assert.deepEqual(held([doc(1, 'approved', 'A'), doc(2, 'clear', 'B')]), []);
    assert.deepEqual(held([doc(1, 'rejected', 'A'), doc(2, 'clear', 'B')]), [], 'a later match for the same PO');
    assert.deepEqual(held([doc(1, 'rejected', 'A'), doc(2, 'clear', 'B', ['PO_2'])]), [1], 'another PO');
    assert.deepEqual(held([doc(1, 'rejected', 'A', ['PO_1', 'PO_2']), doc(2, 'clear', 'B')]), [1], 'only one of its POs');
    assert.deepEqual(held([doc(1, 'clear', 'A'), doc(2, 'rejected', 'A')]), [2], 'an earlier one replaces nothing');
    assert.deepEqual(held([doc(1, 'rejected', 'A-1'), doc(2, 'approved', 'a1')]), [], 'approved, same number');
    assert.deepEqual(held([doc(1, 'rejected', 'A'), doc(2, 'approved', 'B')]), [1], 'approved, another number: may be the other half');
    assert.deepEqual(held([doc(1, 'rejected', null, []), doc(2, 'clear', null, [])]), [1], 'nothing ties them together');
});

test('only a supplier\'s balance in a container can be held', () => {
    assert.deepEqual(L.balanceTargetOf('balance:USD:104. AIR FREIGHT|kingphar'), { containerRef: '104. AIR FREIGHT', supplier: 'kingphar' });
    for (const key of ['balance:EUR:-|foreu', 'deposit:306', 'qc:12', null]) assert.equal(L.balanceTargetOf(key), null);
    assert.equal(L.signOffRefusal([]), null);
    assert.equal(L.signOffRefusal([{ filename: 'a.pdf', poMatch: { state: 'rejected' } }]).code, 'INVOICE_NOT_APPROVED');
});

test('a rejection needs a note; an approval does not', () => {
    assert.ok(L.parseDecisionBody({ decision: 'reject', revision: 'r', note: '  ' }).error);
    assert.ok(L.parseDecisionBody({ decision: 'approve' }).error, 'no revision');
    assert.deepEqual(L.parseDecisionBody({ decision: 'approve', revision: 'r' }).value, { decision: 'approved', revision: 'r', note: null });
});

test('an email left sending is unknown after two minutes', () => {
    const at = ms => ({ email: { status: 'sending', to: ['a@b.com'], at: new Date(NOW - ms).toISOString() } });
    assert.equal(L.emailOf(at(1000), NOW).status, 'sending');
    assert.equal(L.emailOf(at(L.EMAIL_STALE_MS + 1000), NOW).status, 'unknown');
    assert.equal(L.emailOf({ email: null }, NOW), null);
});

test('the email escapes what people typed', () => {
    const v = L.buildRejectionVars({ row: { filename: 'a.pdf', shipment_reference: '324' }, invoiceNumber: '<b>1</b>', note: '<script>\nsecond line', portalUrl: 'https://portal.example/' });
    assert.equal(v.body.invoice, '&lt;b&gt;1&lt;/b&gt;');
    assert.ok(v.body.noteHtml.includes('&lt;script&gt;<br>second line'));
    assert.ok(v.body.portalLinkHtml.includes('https://portal.example/invoice-uploads'));
});

test('model answers: strangers ignored, contradictions unsure', () => {
    const out = answersOf({ results: [
        { id: '0.0', verdict: 'same', reason: null }, { id: '0.0', verdict: 'different', reason: 'x' },
        { id: '9.9', verdict: 'same', reason: null }, { id: '1.0', verdict: 'fine', reason: null },
    ] }, [{ id: '0.0' }, { id: '1.0' }]);
    assert.deepEqual([...out], [['0.0', { verdict: 'unsure', reason: null }]]);
});
