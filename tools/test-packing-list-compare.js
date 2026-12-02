'use strict';

// Unit tests for the pure packing-list comparison (no DB, no Gemini).
//   node --test tools/test-packing-list-compare.js

const test = require('node:test');
const assert = require('node:assert/strict');
const {
    comparePackingList, compareDocuments, applySignOffs, toMonth, parseDims, baseJf, parseTypedReference,
    onePerInvoice, isActiveLine, INACTIVE_STATUSES, LIVE_STATUSES,
} = require('../src/services/packing-list-check');
const { approvalState } = require('../src/services/packing-review');

const order = (o) => ({
    id: 1, jf_code: 'JF0001', po_number: 'PO_00001J', lot_number: '0001001', quantity: 100,
    units_per_carton: 50, carton_weight: '10.000', carton_height: '30.000', carton_width: '20.000',
    carton_depth: '40.000', mfg_date: '2026-07-01', exp_date: '2031-06-01', status: 'CONSOLIDATED',
    product_name: 'Thing', ...o,
});
const row = (r) => ({
    jfCode: 'JF0001', poNumber: 'PO_00001J', lotNumber: '0001001', mfgDate: '2026-07', expDate: '2031-06',
    description: 'Thing', cartons: 2, quantity: 100, unit: 'BOX', grossWeightPerCarton: 10,
    netWeightPerCarton: 9, cartonDimensionsCm: '40X20X30', ...r,
});
const pl = (lines, totals = {}) => ({ lines, totalQuantity: null, totalCartons: null, ...totals });

test('helpers', () => {
    assert.equal(toMonth('07.2031'), '2031-07');
    assert.equal(toMonth('2031-7'), '2031-07');
    assert.equal(toMonth('2031-06-01'), '2031-06');
    assert.equal(toMonth(null), null);
    assert.deepEqual(parseDims('59.5X25X4 5'.replace(' ', '')), [25, 45, 59.5]);
    assert.equal(parseDims('junk'), null);
    assert.equal(baseJf('JF0197_FQC'), 'JF0197');
});

test('an exact match has no differences', () => {
    const c = comparePackingList([order()], pl([row()], { totalQuantity: 100, totalCartons: 2 }));
    assert.equal(c.summary.verdict, 'match');
    assert.equal(c.lines[0].status, 'match');
    assert.deepEqual(c.lines[0].differences, []);
    assert.equal(c.extractionCheck.ok, true);
});

test('split rows (full + part carton) sum to one order', () => {
    const c = comparePackingList(
        [order({ quantity: 8080, units_per_carton: 500 })],
        pl([row({ cartons: 16, quantity: 8000 }), row({ cartons: 1, quantity: 80 })])
    );
    assert.equal(c.lines[0].status, 'match');
    assert.equal(c.lines[0].packed.quantity, 8080);
});

test('quantity, lot and expiry differences are errors', () => {
    const c = comparePackingList([order()], pl([row({ quantity: 90, cartons: 2, lotNumber: '0001002', expDate: '2031-07' })]));
    const f = Object.fromEntries(c.lines[0].differences.map(d => [d.field, d.severity]));
    assert.equal(f.quantity, 'error');
    assert.equal(f.lot, 'error');
    assert.equal(f.expDate, 'error');
    assert.equal(c.lines[0].status, 'mismatch');
});

test('lots compare without leading zeros', () => {
    const c = comparePackingList([order({ lot_number: '1001' })], pl([row({ lotNumber: '0001001' })]));
    assert.equal(c.lines[0].status, 'match');
});

test('carton weight/size differences are info only and do not fail the line', () => {
    const c = comparePackingList([order()], pl([row({ grossWeightPerCarton: 12, cartonDimensionsCm: '45X20X30' })]));
    assert.equal(c.lines[0].status, 'match');
    assert.deepEqual(c.lines[0].differences.map(d => d.severity), ['info', 'info']);
});

test('PO missing on the packing list falls back to product code with a warning', () => {
    const c = comparePackingList([order()], pl([row({ poNumber: null })]));
    assert.equal(c.lines.length, 1);
    assert.equal(c.lines[0].matchMethod, 'jf_only');
    assert.equal(c.lines[0].differences[0].field, 'poNumber');
});

test('missing and unexpected lines', () => {
    const c = comparePackingList(
        [order(), order({ id: 2, jf_code: 'JF0002', po_number: 'PO_00002J' })],
        pl([row(), row({ jfCode: 'JF0003', poNumber: 'PO_00003J' })])
    );
    const byStatus = Object.fromEntries(c.lines.map(l => [l.status, l.jfCode]));
    assert.equal(byStatus.missing, 'JF0002');
    assert.equal(byStatus.unexpected, 'JF0003');
    assert.equal(c.summary.discrepancyCount, 2);
});

test('FQC sample orders group with their base product', () => {
    const c = comparePackingList(
        [order({ quantity: 100 }), order({ id: 2, jf_code: 'JF0001_FQC', quantity: 5 })],
        pl([row({ quantity: 105, cartons: 3 })])
    );
    assert.equal(c.lines.length, 1);
    assert.equal(c.lines[0].status, 'match');
});

test('a split line compares against this container\'s share, not the whole order', () => {
    // Draft line: 45,000 of a 192,600 order are in this container.
    const draftLine = order({ quantity: 45000, order_quantity: 192600, allocation_id: 7, units_per_carton: 300 });
    const ok = comparePackingList([draftLine], pl([row({ quantity: 45000, cartons: 150 })]));
    assert.equal(ok.lines[0].status, 'match');
    assert.equal(ok.lines[0].expected.orders[0].quantity, 45000);
    assert.equal(ok.lines[0].expected.orders[0].orderQuantity, 192600);

    const whole = comparePackingList([draftLine], pl([row({ quantity: 192600, cartons: 642 })]));
    const qty = whole.lines[0].differences.find(d => d.field === 'quantity');
    assert.equal(qty.severity, 'error');
    assert.equal(qty.expected, 45000);
    assert.equal(qty.actual, 192600);
});

test('split siblings share their part carton (rounded up once per carton size)', () => {
    // 350 + 470 at 20/ctn = 820 units = 41 cartons, not 18 + 24 = 42.
    const c = comparePackingList(
        [order({ quantity: 350, units_per_carton: 20 }), order({ id: 2, quantity: 470, units_per_carton: 20 })],
        pl([row({ quantity: 820, cartons: 41 })])
    );
    assert.equal(c.lines[0].expected.cartons, 41);
    assert.equal(c.lines[0].status, 'match');
});

test('typed container references', () => {
    assert.deepEqual(parseTypedReference('328'), { seq: 328, mode: 'SEA', bare: true });
    for (const t of ['123. Air Freight', '123. air freight', '123. Airfreight', '123 air freight']) {
        assert.deepEqual(parseTypedReference(t), { seq: 123, mode: 'AIR', bare: false }, t);
    }
    assert.equal(parseTypedReference('324 Sunmed'), null);
    assert.equal(parseTypedReference('MRKU4645188'), null);
    assert.equal(parseTypedReference(''), null);
});

test('rows not adding up to the printed total flag the extraction', () => {
    const c = comparePackingList([order()], pl([row()], { totalQuantity: 150, totalCartons: 2 }));
    assert.equal(c.extractionCheck.ok, false);
    assert.equal(c.summary.verdict, 'differences');
});

// ── Several documents, sign-offs, approval ──────────────────────────────────

test('two packing lists for one supplier are pooled, with a reading check per document', () => {
    const orders = [order({ quantity: 100 }), order({ id: 2, jf_code: 'JF0002', po_number: 'PO_00002J', lot_number: '0002001', quantity: 50 })];
    const docA = { packingListId: 11, filename: 'a.pdf', extracted: pl([row()], { totalQuantity: 100, totalCartons: 2 }) };
    const docB = { packingListId: 12, filename: 'b.pdf', extracted: pl([row({ jfCode: 'JF0002', poNumber: 'PO_00002J', lotNumber: '0002001', quantity: 50, cartons: 1 })], { totalQuantity: 999, totalCartons: 1 }) };
    const c = compareDocuments(orders, [docA, docB]);
    assert.equal(c.summary.matched, 2);
    assert.equal(c.summary.missingFromPackingList, 0);
    assert.equal(c.summary.documents, 2);
    // Each packed row remembers its document.
    assert.equal(c.lines.find(l => l.jfCode === 'JF0002').packed.rows[0].packingListId, 12);
    // b.pdf's rows don't add up to its printed total; a.pdf's do.
    assert.deepEqual(c.documents.map(d => [d.packingListId, d.ok]), [[11, true], [12, false]]);
    assert.equal(c.extractionCheck.ok, false);
    assert.equal(c.summary.verdict, 'differences');
});

test('line keys are stable across matches, misses and extras', () => {
    const c = comparePackingList(
        [order(), order({ id: 2, jf_code: 'JF0002', po_number: 'PO_00002J' })],
        pl([row(), row({ jfCode: 'JF0003', poNumber: 'PO_00003J' })])
    );
    const keys = Object.fromEntries(c.lines.map(l => [l.status, l.lineKey]));
    assert.equal(keys.match, 'JF0001|PO00001J');
    assert.equal(keys.missing, 'JF0002|PO00002J');
    assert.equal(keys.unexpected, 'JF0003|PO00003J');
    for (const l of c.lines) assert.match(l.fingerprint, /^[0-9a-f]{40}$/);
});

test('a sign-off accepts a line while it is unchanged, goes stale when it changes', () => {
    const differ = () => comparePackingList([order()], pl([row({ lotNumber: '0001002' })]));
    const first = differ();
    const line = first.lines[0];
    assert.equal(line.status, 'mismatch');
    const signOff = { id: 1, lineKey: line.lineKey, fingerprint: line.fingerprint, note: 'lot relabelled', signedByEmail: 'a@b' };

    const accepted = applySignOffs(differ(), [signOff]);
    assert.equal(accepted.lines[0].accepted, true);
    assert.equal(accepted.lines[0].signOff.stale, false);
    assert.equal(accepted.summary.signedOff, 1);
    assert.equal(accepted.summary.outstanding, 0);
    assert.equal(accepted.summary.verdict, 'accepted');

    // The quantity now differs too: the old sign-off no longer covers it.
    const changed = applySignOffs(comparePackingList([order()], pl([row({ lotNumber: '0001002', quantity: 90 })])), [signOff]);
    assert.equal(changed.lines[0].accepted, undefined);
    assert.equal(changed.lines[0].signOff.stale, true);
    assert.equal(changed.summary.outstanding, 1);
    assert.equal(changed.summary.verdict, 'differences');

    // The line was fixed: the sign-off is moot, the line just matches.
    const fixed = applySignOffs(comparePackingList([order()], pl([row()])), [signOff]);
    assert.equal(fixed.lines[0].status, 'match');
    assert.equal(fixed.lines[0].signOff.moot, true);
    assert.equal(fixed.summary.verdict, 'match');
});

test('an informational difference does not change a fingerprint', () => {
    const a = comparePackingList([order()], pl([row({ lotNumber: '0001002' })])).lines[0];
    const b = comparePackingList([order()], pl([row({ lotNumber: '0001002', grossWeightPerCarton: 12 })])).lines[0];
    assert.equal(a.fingerprint, b.fingerprint);
});

test('an approval goes stale when a line, or the paperwork, changes', () => {
    const state = (lines, ids) => ({ verdict: 'differences', outstanding: 1, discrepancyCount: 1, packingListIds: ids, lines });
    const snapshot = { overall: { outstanding: 1, suppliersWithoutList: 0 }, suppliers: {
        's:2': { supplierName: 'Sunmed', ...state({ 'JF0001|PO00001J': { status: 'mismatch', fingerprint: 'aaa', accepted: false } }, [1]) },
    } };
    const row = { id: 9, container_kind: 'booked', container_number: '324', snapshot_json: JSON.stringify(snapshot), approved_by_email: 'a@b', approved_at: new Date('2026-09-22T09:00:00Z') };
    const suppliers = [{ supplierKey: 's:2', supplierName: 'Sunmed', onBoard: true, packingLists: [{ id: 1 }] }];

    const same = approvalState(row, suppliers, new Map([['s:2', state({ 'JF0001|PO00001J': { status: 'mismatch', fingerprint: 'aaa', accepted: true } }, [1])]]));
    assert.equal(same.stale, false, 'a later sign-off is not a change to the goods');

    const lineChanged = approvalState(row, suppliers, new Map([['s:2', state({ 'JF0001|PO00001J': { status: 'mismatch', fingerprint: 'bbb', accepted: false } }, [1])]]));
    assert.equal(lineChanged.stale, true);
    assert.deepEqual(lineChanged.changesSinceApproval.map(c => c.kind), ['line_changed']);

    const newDoc = approvalState(row, suppliers, new Map([['s:2', state({ 'JF0001|PO00001J': { status: 'mismatch', fingerprint: 'aaa', accepted: false }, 'JF0002|PO00002J': { status: 'unexpected', fingerprint: 'ccc', accepted: false } }, [1, 2])]]));
    assert.deepEqual(newDoc.changesSinceApproval.map(c => c.kind).sort(), ['documents_changed', 'line_added']);
});

test('a row with no product code matches by PO, else by a unique quantity, with a warning', () => {
    // By quantity: "Tape" 10,000 is the only expected line of 10,000.
    const byQty = comparePackingList(
        [order({ jf_code: 'JF1331', po_number: 'PO_00308J', quantity: 10000, units_per_carton: 100 }), order({ id: 2, jf_code: 'JF0002', po_number: 'PO_00309J', quantity: 500 })],
        pl([row({ jfCode: null, poNumber: null, lotNumber: null, quantity: 10000, cartons: 100, description: 'Tape', mfgDate: null, expDate: null })])
    );
    const tape = byQty.lines.find(l => l.jfCode === 'JF1331');
    assert.equal(tape.matchMethod, 'no_code');
    assert.equal(tape.status, 'mismatch');
    // The row prints no lot either, so that warning stands alongside.
    assert.deepEqual(tape.differences.map(d => d.field).sort(), ['lot', 'productCode']);
    assert.ok(tape.differences.every(d => d.severity === 'warning'));
    assert.equal(byQty.summary.notExpected, 0);
    assert.equal(byQty.summary.missingFromPackingList, 1);   // JF0002

    // By PO, even when the quantity is off.
    const byPo = comparePackingList(
        [order({ jf_code: 'JF1331', po_number: 'PO_00308J', quantity: 10000 })],
        pl([row({ jfCode: null, poNumber: 'PO_00308J', lotNumber: '0001001', quantity: 9000, cartons: 90, description: 'Tape' })])
    );
    assert.equal(byPo.lines[0].matchMethod, 'no_code');
    assert.deepEqual(byPo.lines[0].differences.map(d => d.field).sort(), ['cartons', 'productCode', 'quantity']);

    // Two expected lines of the same quantity: too ambiguous, the row stays unexpected.
    const ambiguous = comparePackingList(
        [order({ jf_code: 'JF1331', quantity: 500 }), order({ id: 2, jf_code: 'JF0002', po_number: 'PO_00309J', quantity: 500 })],
        pl([row({ jfCode: null, poNumber: null, quantity: 500, description: 'Tape' })])
    );
    assert.equal(ambiguous.summary.notExpected, 1);
    assert.equal(ambiguous.summary.missingFromPackingList, 2);
});

test('a supplier\'s own code is no code of ours: the row is matched as a row with no code', () => {
    // Ningbo Yinzhou (container 316): "HW-CC-LINT-WASH_1" 3,024 SETS is our HW0471, the only line of 3,024.
    const c = comparePackingList(
        [order({ jf_code: 'HW0471', po_number: 'PO_00329H', quantity: 3024, units_per_carton: 72 }), order({ id: 2, jf_code: 'HW0001', po_number: 'PO_00330H', quantity: 10 })],
        pl([row({ jfCode: 'HW-CC-LINT-WASH_1', poNumber: 'PO_00329H', quantity: 3024, cartons: 42, description: 'Washable Lint Roller' })])
    );
    const lint = c.lines.find(l => l.jfCode === 'HW0471');
    assert.equal(lint.matchMethod, 'no_code');
    assert.equal(lint.packed.cartons, 42);
    assert.match(lint.differences.find(d => d.field === 'productCode').message, /HW-CC-LINT-WASH_1/);
    assert.equal(c.summary.notExpected, 0);
    // Our own codes still match by code, FQC and any spacing included.
    const ours = comparePackingList([order({ jf_code: 'JF0001' })], pl([row({ jfCode: 'jf 0001' })]));
    assert.equal(ours.lines[0].matchMethod, 'jf_po');
    const hw = comparePackingList([order({ jf_code: 'HW0241', po_number: 'PO_00375H' })], pl([row({ jfCode: 'HW0241', poNumber: '00375H' })]));
    assert.equal(hw.lines[0].matchMethod, 'jf_only');
});

test('a match by quantity alone is refused when the carton counts disagree', () => {
    // Guilin Yoho (container 334): "HW-WH-30-BAR-NAT_12" 1,200 in 150 cartons is not our HW0119
    // "HW-WH-4TIER-NAT_3" 1,200 in 120 cartons, though the quantities agree.
    const c = comparePackingList(
        [order({ id: 1, jf_code: 'HW0119', po_number: 'PO_00389H', quantity: 1200, units_per_carton: 10 })],
        pl([row({ jfCode: 'HW-WH-30-BAR-NAT_12', poNumber: 'Yoho-112', quantity: 1200, cartons: 150 })])
    );
    assert.equal(c.summary.notExpected, 1);
    assert.equal(c.summary.missingFromPackingList, 1);
    // Within 10% (a part carton, a carton miscounted): still placed.
    const close = comparePackingList(
        [order({ id: 1, jf_code: 'HW0119', po_number: 'PO_00389H', quantity: 1200, units_per_carton: 10 })],
        pl([row({ jfCode: null, poNumber: null, quantity: 1200, cartons: 130 })])
    );
    assert.equal(close.lines[0].matchMethod, 'no_code');
    // No carton count on the row, or none of ours: the quantity alone, as before.
    const noCount = comparePackingList(
        [order({ id: 1, jf_code: 'HW0119', quantity: 1200, units_per_carton: null })],
        pl([row({ jfCode: null, poNumber: null, quantity: 1200, cartons: 150 })])
    );
    assert.equal(noCount.lines[0].matchMethod, 'no_code');
    // A match by PO is the PO's: never refused for its cartons.
    const byPo = comparePackingList(
        [order({ id: 1, jf_code: 'HW0207', po_number: 'PO_00357H', quantity: 51000, units_per_carton: 300 })],
        pl([row({ jfCode: null, poNumber: 'PO_00357H', quantity: 5700, cartons: 19 })])
    );
    assert.equal(byPo.lines[0].matchMethod, 'no_code');
});

test('a row with no code our quantity cannot place is placed by its carton count, one candidate only', () => {
    // Intco (container 331): one PO for four products, counted in pieces (450,000 PCS = our 9,000 boxes of 50).
    const lines = [
        order({ id: 1, jf_code: 'JF1240', po_number: 'PO_00343J', quantity: 9000, units_per_carton: 10 }),
        order({ id: 2, jf_code: 'JF1264', po_number: 'PO_00343J', quantity: 8000, units_per_carton: 10 }),
        order({ id: 3, jf_code: 'JF1265', po_number: 'PO_00343J', quantity: 7400, units_per_carton: 10 }),
        order({ id: 4, jf_code: 'JF1266', po_number: 'PO_00343J', quantity: 6500, units_per_carton: 10 }),
    ];
    const c = comparePackingList(lines, pl([
        row({ jfCode: null, poNumber: 'PO_00343J', quantity: 450000, unit: 'PCS', cartons: 900, description: 'JFA Black Diamond Pattern Gloves Extra Large 9g (box of 50)' }),
        row({ jfCode: null, poNumber: 'PO_00343J', quantity: 800000, unit: 'PCS', cartons: 800, description: 'Novagrip Nitrile Exam Glove M4g black Medium' }),
        row({ jfCode: null, poNumber: 'PO_00343J', quantity: 740000, unit: 'PCS', cartons: 740, description: 'Novagrip Nitrile Exam Glove M4g black Large' }),
        row({ jfCode: null, poNumber: 'PO_00343J', quantity: 650000, unit: 'PCS', cartons: 650, description: 'Novagrip Nitrile Exam Glove M4g black Extra Large' }),
    ]));
    assert.deepEqual(c.lines.map(l => [l.jfCode, l.matchMethod, l.packed && l.packed.cartons]).sort(), [
        ['JF1240', 'no_code', 900], ['JF1264', 'no_code', 800], ['JF1265', 'no_code', 740], ['JF1266', 'no_code', 650],
    ]);
    const gloves = c.lines.find(l => l.jfCode === 'JF1240');
    assert.match(gloves.differences.find(d => d.field === 'productCode').message, /by its carton count/);
    // Its quantity is in pieces: still a difference to see, never hidden by the match.
    assert.ok(gloves.differences.some(d => d.field === 'quantity'));

    // Two lines of the same carton count: too ambiguous, nothing placed.
    const tie = comparePackingList(
        [order({ id: 1, jf_code: 'JF0170', quantity: 3008, units_per_carton: 32 }), order({ id: 2, jf_code: 'JF1418', quantity: 3760, units_per_carton: 40 })],
        pl([row({ jfCode: null, poNumber: null, quantity: 15040, cartons: 94 })])
    );
    assert.equal(tie.summary.notExpected, 1);
    // A line with no units per carton has no carton count to match.
    const unknown = comparePackingList([order({ jf_code: 'JF0170', quantity: 3008, units_per_carton: null })], pl([row({ jfCode: null, poNumber: null, quantity: 1, cartons: 94 })]));
    assert.equal(unknown.summary.notExpected, 1);
    // Once a row takes a line by quantity, the carton count picks among the lines left.
    const after = comparePackingList(
        [order({ id: 1, jf_code: 'JF0001', quantity: 100, units_per_carton: 50 }), order({ id: 2, jf_code: 'JF0002', quantity: 300, units_per_carton: 150 })],
        pl([row({ jfCode: null, poNumber: null, quantity: 999, cartons: 2 }), row({ jfCode: null, poNumber: null, quantity: 100, cartons: 2 })])
    );
    assert.deepEqual(after.lines.map(l => [l.jfCode, l.status === 'unexpected' ? 'unexpected' : l.matchMethod]).sort(), [['JF0001', 'no_code'], ['JF0002', 'no_code']]);
    // Every row's quantity is tried before any carton count: a later row's quantity is never
    // lost to an earlier row's cartons.
    const first = comparePackingList(
        [order({ id: 1, jf_code: 'JF0001', quantity: 100, units_per_carton: 50 }), order({ id: 2, jf_code: 'JF0002', quantity: 300, units_per_carton: 100 })],
        pl([row({ jfCode: null, poNumber: null, quantity: 999, cartons: 2 }), row({ jfCode: null, poNumber: null, quantity: 100, cartons: 2 })])
    );
    assert.match(first.lines.find(l => l.jfCode === 'JF0001').differences.find(d => d.field === 'productCode').message, /by quantity/);
    // A part carton is a carton: 101 at 50 a carton is 3 cartons.
    const part = comparePackingList([order({ jf_code: 'JF0001', quantity: 101, units_per_carton: 50 })], pl([row({ jfCode: null, poNumber: null, quantity: 5050, cartons: 3 })]));
    assert.equal(part.lines[0].matchMethod, 'no_code');
    // A line with units per carton of 0 has no carton count either.
    const zero = comparePackingList([order({ jf_code: 'JF0001', quantity: 100, units_per_carton: 0 })], pl([row({ jfCode: null, poNumber: null, quantity: 1, cartons: Infinity })]));
    assert.equal(zero.summary.notExpected, 1);
});

test('a row whose PO is on several lines is placed among those lines first', () => {
    // PO X on two lines, the same quantity on another PO too: the row's PO decides.
    const c = comparePackingList(
        [
            order({ id: 1, jf_code: 'JF0001', po_number: 'PO_X', quantity: 100 }),
            order({ id: 2, jf_code: 'JF0002', po_number: 'PO_X', quantity: 200 }),
            order({ id: 3, jf_code: 'JF0003', po_number: 'PO_Y', quantity: 100 }),
        ],
        pl([row({ jfCode: null, poNumber: 'PO_X', quantity: 100, cartons: 2 })])
    );
    assert.equal(c.lines.find(l => l.jfCode === 'JF0001').matchMethod, 'no_code');
    assert.equal(c.lines.find(l => l.jfCode === 'JF0003').status, 'missing');
});

test('the reader asks for each row\'s printed CBM and its carton size in centimetres, with the unit it was printed in', () => {
    const { RESPONSE_SCHEMA, SYSTEM_INSTRUCTION } = require('../src/services/packing-list-check');
    const line = RESPONSE_SCHEMA.properties.lines.items;
    for (const k of ['cbm', 'cartonDimensionsUnit']) {
        assert.ok(line.required.includes(k), k);
        assert.ok(line.properties[k], k);
    }
    assert.match(SYSTEM_INSTRUCTION, /convert/i);
    assert.match(SYSTEM_INSTRUCTION, /never compute/i);
    // The check carries both to ShipLine with each packed row; a read from before has neither.
    const c = comparePackingList([order()], pl([row({ cbm: 0.048, cartonDimensionsCm: '40X20X30', cartonDimensionsUnit: 'mm' })]));
    assert.equal(c.lines[0].packed.rows[0].cbm, 0.048);
    assert.equal(c.lines[0].packed.rows[0].cartonDimensionsUnit, 'mm');
    const old = comparePackingList([order()], pl([row()]));
    assert.equal(old.lines[0].packed.rows[0].cbm, null);
    assert.equal(old.lines[0].packed.rows[0].cartonDimensionsUnit, null);
    // The unit as one of four, whatever the case; anything else is unknown. A CBM of 0 is none.
    const odd = (u, cbm = 1) => comparePackingList([order()], pl([row({ cartonDimensionsUnit: u, cbm })])).lines[0].packed.rows[0];
    assert.deepEqual(['CM', ' Mm ', 'M', 'inch', 'ft', ''].map(u => odd(u).cartonDimensionsUnit), ['cm', 'mm', 'm', 'in', null, null]);
    assert.equal(odd('cm', 0).cbm, null);
    assert.equal(odd('cm', '2.12').cbm, 2.12);
});

test('a code of ours that is not JF / HW and digits still matches by code', () => {
    // AMF-MINI-BAG is one of our products: a code on the container's own lines is ours.
    const c = comparePackingList([order({ jf_code: 'AMF-MINI-BAG' })], pl([row({ jfCode: 'AMF-MINI-BAG' })]));
    assert.equal(c.lines[0].matchMethod, 'jf_po');
});

test('the same invoice on file twice is counted once: the supplier\'s own file, else the newest', () => {
    const doc = (packingListId, invoiceNumber, over = {}) => ({ packingListId, filename: `PL-${packingListId}.pdf`, extracted: pl([row()], { invoiceNumber }), ...over });

    // A portal upload (not on file yet) of a list staff already filed: one copy counts, not two.
    const upload = doc(null, '26/89165', { mine: true });
    const once = onePerInvoice([doc(14, '26/89165'), upload]);
    assert.deepEqual(once.documents, [upload]);
    assert.deepEqual(once.duplicateInvoices, [{ invoiceNumber: '26/89165', packingListIds: [null, 14], countedPackingListId: null }]);
    const pooled = compareDocuments([order()], once.documents);
    assert.equal(pooled.summary.packedUnits, 100, 'not 200');
    assert.equal(pooled.summary.verdict, 'match');
    assert.equal(pooled.documents[0].mine, true);

    // Staff duplicates: the newest stands; spacing and case do not make it a different invoice.
    const staff = onePerInvoice([doc(20, 'INV 7'), doc(9, 'inv7'), doc(15, 'INV-8')]);
    assert.deepEqual(staff.documents.map(d => d.packingListId), [20, 15]);
    assert.deepEqual(staff.duplicateInvoices.map(d => d.packingListIds), [[20, 9]]);

    // An imported row's own filing beats a newer copy; the stored column wins over the extraction.
    const own = onePerInvoice([doc(30, null, { invoiceNumber: 'A-1' }), doc(12, 'A-1', { mine: true })]);
    assert.deepEqual(own.documents.map(d => d.packingListId), [12]);

    // Two invoices of one shipment, and lists with no invoice read, are all kept.
    const kept = onePerInvoice([doc(1, 'A-1'), doc(2, 'A-2'), doc(3, null), doc(4, null)]);
    assert.equal(kept.documents.length, 4);
    assert.deepEqual(kept.duplicateInvoices, []);
});

test('active lines: not in production yet, or written off, are never expected', () => {
    for (const status of INACTIVE_STATUSES) assert.equal(isActiveLine({ status }), false, status);
    for (const status of [...LIVE_STATUSES, 'ARRIVED_AT_WAREHOUSE', 'IN_WAREHOUSE', 'PARTIALLY_RECEIVED', 'RECEIVED', 'MINTSOFT', null]) {
        assert.equal(isActiveLine({ status }), true, String(status));
    }
});

test('a packed row carries the net weight of a carton as the list gives it (clearance instructions read it)', () => {
    const c = comparePackingList([order()], pl([row({ grossWeightPerCarton: 12, netWeightPerCarton: 10.5 }), row({ netWeightPerCarton: null })]));
    assert.deepEqual(c.lines[0].packed.rows.map(r => r.netWeightPerCarton), [10.5, null]);
});

test('a row with no code of ours is placed by its lot, one row per order of a line on several orders', () => {
    // Guilin Yoho UKHWYOHO-71 (container 334, list 109): the list prints the supplier's own codes and
    // its own PO names ("Yoho-112"), but our lot beside them. HW0265 is one line of two orders
    // (102 on YOHO-95, 60 on PO_00389H) packed as two rows; HW0109 two orders of 1,200 packed as two
    // identical rows. Before, row 14 (10 cartons) fell off the sheet and HW0109 was not placed at all.
    const orders = [
        order({ id: 1, jf_code: 'HW0265', po_number: 'YOHO-95', lot_number: '0265002', quantity: 102, units_per_carton: 6 }),
        order({ id: 2, jf_code: 'HW0265', po_number: 'PO_00389H', lot_number: '0055015', quantity: 60, units_per_carton: 6 }),
        order({ id: 3, jf_code: 'HW0109', po_number: 'PO_00373H', lot_number: '0109008', quantity: 1200, units_per_carton: null }),
        order({ id: 4, jf_code: 'HW0109', po_number: 'PO_00389H', lot_number: '0055015', quantity: 1200, units_per_carton: null }),
        order({ id: 5, jf_code: 'HW0119', po_number: 'PO_00389H', lot_number: '0055015', quantity: 1200, units_per_carton: 10 }),
    ];
    const r = (code, po, lot, cartons, quantity) => row({ jfCode: code, poNumber: po, lotNumber: lot, cartons, quantity, description: code });
    const c = comparePackingList(orders, pl([
        r('HW-WH-44-BAR-CEDAR_10', 'Yoho-95', '0265002', 17, 102),
        r('HW-WH-30-BAR-NAT_12', 'Yoho-111', '0109008', 150, 1200),
        r('HW-WH-30-BAR-NAT_12', 'Yoho-112', '0055015', 150, 1200),
        r('HW-WH-44-BAR-CEDAR_10', 'Yoho-112', '0055015', 10, 60),
        r('HW-WH-4TIER-NAT_3', 'Yoho-112', '0055015', 120, 1200),
    ]));
    assert.equal(c.summary.notExpected, 0);
    assert.equal(c.summary.missingFromPackingList, 0);
    const got = Object.fromEntries(c.lines.map(l => [l.jfCode, [l.packed.cartons, l.packed.quantity, l.placedBy]]));
    // A line says the weakest way any of its rows was placed: row 14 and row 12 by quantity (the lot
    // narrowed nothing there), HW0119 by its lot (one line left on it, quantity and cartons agree).
    assert.deepEqual(got, { HW0265: [27, 162, 'quantity'], HW0109: [300, 2400, 'quantity'], HW0119: [120, 1200, 'lot'] });
    assert.match(c.lines.find(l => l.jfCode === 'HW0119').differences.find(d => d.field === 'productCode').message, /by lot number/);
});

test('a lot is never enough alone: the quantity must agree, and a lot on several lines only narrows', () => {
    // The lot points at one order but the quantity is off: not placed by the lot (a misread lot
    // never forces a match); nothing else places it either.
    const off = comparePackingList(
        [order({ id: 1, jf_code: 'JF0001', po_number: 'PO_A', lot_number: '0001', quantity: 100 }), order({ id: 2, jf_code: 'JF0002', po_number: 'PO_B', lot_number: '0002', quantity: 300 })],
        pl([row({ jfCode: null, poNumber: null, lotNumber: '0001', quantity: 999, cartons: 7 })])
    );
    assert.equal(off.summary.notExpected, 1);
    // One lot over a whole PO (three lines): the quantity decides among those three, never a line
    // of the same quantity on another lot.
    const lines = [
        order({ id: 1, jf_code: 'JF0001', po_number: 'PO_A', lot_number: '0055015', quantity: 100, units_per_carton: null }),
        order({ id: 2, jf_code: 'JF0002', po_number: 'PO_A', lot_number: '0055015', quantity: 200, units_per_carton: null }),
        order({ id: 3, jf_code: 'JF0003', po_number: 'PO_A', lot_number: '0055015', quantity: 300, units_per_carton: null }),
        order({ id: 4, jf_code: 'JF0004', po_number: 'PO_B', lot_number: '0077001', quantity: 200, units_per_carton: null }),
    ];
    const narrow = comparePackingList(lines, pl([row({ jfCode: null, poNumber: 'Supplier-1', lotNumber: '0055015', quantity: 200, cartons: 4 })]));
    assert.equal(narrow.lines.find(l => l.jfCode === 'JF0002').placedBy, 'lot');
    assert.equal(narrow.lines.find(l => l.jfCode === 'JF0004').status, 'missing');
    // Two lines on the lot with the same quantity: still a tie, the row stays unplaced.
    const tie = comparePackingList(
        [...lines.slice(0, 3), order({ id: 5, jf_code: 'JF0005', po_number: 'PO_A', lot_number: '0055015', quantity: 200, units_per_carton: null })],
        pl([row({ jfCode: null, poNumber: 'Supplier-1', lotNumber: '0055015', quantity: 200, cartons: 4 })])
    );
    assert.equal(tie.summary.notExpected, 1);
});

test('a row placed by its PO takes only that PO\'s orders of a line on two POs: the other is left for its own row', () => {
    const c = comparePackingList(
        [
            order({ id: 1, jf_code: 'HW0265', po_number: 'YOHO-95', lot_number: null, quantity: 102, units_per_carton: 6 }),
            order({ id: 2, jf_code: 'HW0265', po_number: 'PO_00389H', lot_number: null, quantity: 60, units_per_carton: 6 }),
            order({ id: 3, jf_code: 'HW0001', po_number: 'PO_00390H', lot_number: null, quantity: 500, units_per_carton: 10 }),
        ],
        pl([
            row({ jfCode: null, poNumber: 'Yoho-95', lotNumber: null, quantity: 102, cartons: 17 }),
            row({ jfCode: null, poNumber: 'Yoho-112', lotNumber: null, quantity: 60, cartons: 10 }),
        ])
    );
    const hw = c.lines.find(l => l.jfCode === 'HW0265');
    assert.deepEqual([hw.packed.cartons, hw.packed.quantity, hw.placedBy], [27, 162, 'quantity']);
    assert.equal(c.summary.notExpected, 0);
});
