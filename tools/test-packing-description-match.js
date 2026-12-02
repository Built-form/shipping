// Packing-list rows with no code of ours, matched to our lines by description
// (src/services/packing-description-match.js) — the pure parts: what is asked,
// which answers are kept, and how a kept answer places the row in the check.
// The model itself is never called here.

const test = require('node:test');
const assert = require('node:assert/strict');
const D = require('../src/services/packing-description-match');
const { compareDocuments } = require('../src/services/packing-list-check');
// One list, id 7, compared with these lines.
const comparePackingList = (orders, extracted, id = 7) => compareDocuments(orders, [{ packingListId: id, filename: null, extracted }]);

const order = (o) => ({
    id: 1, jf_code: 'JF0001', po_number: 'PO_00001J', lot_number: null, quantity: 100,
    units_per_carton: 50, carton_weight: null, carton_height: null, carton_width: null,
    carton_depth: null, mfg_date: null, exp_date: null, status: 'CONSOLIDATED',
    product_name: 'Thing', ...o,
});
const row = (r) => ({
    jfCode: null, poNumber: null, lotNumber: null, mfgDate: null, expDate: null, description: 'Thing',
    cartons: 2, quantity: 100, unit: 'BOX', grossWeightPerCarton: 10, netWeightPerCarton: 9, cartonDimensionsCm: null, ...r,
});
const pl = (lines) => ({ lines, totalQuantity: null, totalCartons: null });
// Ningbo Likesgreen (container 339): two putty rows of 94 cartons and 3,008 each, no codes printed.
const PUTTY = () => [
    order({ id: 1, jf_code: 'JF0170', po_number: 'PO_00342J', quantity: 3008, units_per_carton: 32, product_name: 'THERAPY-PUTTY5-57G Therapy Putty Classic Colours Pack of 5' }),
    order({ id: 2, jf_code: 'JF1418', po_number: 'PO_00342J', quantity: 3008, units_per_carton: 32, product_name: 'Therapy Putty Blue 57g' }),
];
const PUTTY_ROWS = () => [
    row({ description: 'JFA Medical Therapy Putty- Classic Colours-Pack of 5- Therapy Hand Exercise Putty', cartons: 94, quantity: 3008 }),
    row({ description: 'JFA Medical Therapy Putty- Blue-57G Therapy Hand Exercise Putty', cartons: 94, quantity: 3008 }),
];

test('what is asked: the rows left with no code of ours, and the lines left with nothing packed', () => {
    const c = comparePackingList(PUTTY(), pl(PUTTY_ROWS()));
    const q = D.questionOf(c, 7);
    assert.deepEqual(q.rows.map(r => [r.key, r.description, r.cartons, r.quantity]), [
        ['7:0', 'JFA Medical Therapy Putty- Classic Colours-Pack of 5- Therapy Hand Exercise Putty', 94, 3008],
        ['7:1', 'JFA Medical Therapy Putty- Blue-57G Therapy Hand Exercise Putty', 94, 3008],
    ]);
    assert.deepEqual(q.lines.map(l => [l.jfCode, l.cartons, l.quantity]), [['JF0170', 94, 3008], ['JF1418', 94, 3008]]);
    assert.match(q.lines[0].productName, /Classic Colours/);
    // Nothing to ask when either side is empty, or every row has a code of ours.
    assert.equal(D.questionOf(comparePackingList([order()], pl([row({ jfCode: 'JF0001' })])), 7), null);
    assert.equal(D.questionOf(comparePackingList([order()], pl([row({ jfCode: 'JF9999' })])), 7), null, 'our code, not expected: not for the model');
    // Rows of another document in the pool are not this list's to answer for.
    assert.equal(D.questionOf(c, 8), null);
    // A line already placed is not offered; a product left on two POs is one line, its quantities and cartons summed.
    const mixed = comparePackingList(
        [order({ id: 1, jf_code: 'JF0001' }), order({ id: 2, jf_code: 'JF0002', po_number: 'PO_A', quantity: 64, units_per_carton: 32 }), order({ id: 3, jf_code: 'JF0002', po_number: 'PO_B', quantity: 96, units_per_carton: 32 })],
        pl([row({ jfCode: 'JF0001', poNumber: 'PO_00001J' }), row({ description: 'Widget', quantity: 9999, cartons: 99 })])
    );
    assert.deepEqual(D.questionOf(mixed, 7).lines.map(l => [l.jfCode, l.quantity, l.cartons, l.poNumbers.sort()]), [['JF0002', 160, 5, ['PO_A', 'PO_B']]]);
});

test('which answers are kept: sure, one to one, a real row and line, and cartons that agree', () => {
    const q = D.questionOf(comparePackingList(PUTTY(), pl(PUTTY_ROWS())), 7);
    const kept = D.acceptPairs(q, [
        { row: '7:0', jfCode: 'JF0170', sure: true, reason: 'Classic Colours' },
        { row: '7:1', jfCode: 'jf1418', sure: true, reason: 'Blue 57g' },
    ]);
    assert.deepEqual(kept, [
        { row: '7:0', jfCode: 'JF0170', reason: 'Classic Colours' },
        { row: '7:1', jfCode: 'JF1418', reason: 'Blue 57g' },
    ]);
    // Unsure, unknown row, unknown code: dropped.
    assert.deepEqual(D.acceptPairs(q, [{ row: '7:0', jfCode: 'JF0170', sure: false, reason: '' }, { row: '9:9', jfCode: 'JF0170', sure: true, reason: '' }, { row: '7:1', jfCode: 'JF7777', sure: true, reason: '' }]), []);
    // Two rows on one line whose cartons do not add up to it (94 + 94 is not 94), or one row on
    // two lines: neither kept.
    assert.deepEqual(D.acceptPairs(q, [{ row: '7:0', jfCode: 'JF0170', sure: true, reason: '' }, { row: '7:1', jfCode: 'JF0170', sure: true, reason: '' }]), []);
    assert.deepEqual(D.acceptPairs(q, [{ row: '7:0', jfCode: 'JF0170', sure: true, reason: '' }, { row: '7:0', jfCode: 'JF1418', sure: true, reason: '' }]), []);
    // Cartons more than 10% apart: not the same goods, however sure.
    const far = { rows: [{ key: '7:0', cartons: 150 }], lines: [{ jfCode: 'JF0001', cartons: 120 }, { jfCode: 'JF0002', cartons: 150 }] };
    assert.deepEqual(D.acceptPairs(far, [{ row: '7:0', jfCode: 'JF0001', sure: true, reason: '' }]), []);
    // Ours or theirs unknown: the description alone.
    const blind = { rows: [{ key: '7:0', cartons: null }], lines: [{ jfCode: 'JF0001', cartons: 120 }] };
    assert.equal(D.acceptPairs(blind, [{ row: '7:0', jfCode: 'JF0001', sure: true, reason: 'x' }]).length, 1);
    // One row and one line left: nothing to choose between, so the cartons do not decide
    // (Delife "Pill Crusher", 44 cartons for our 38: the difference shows on the line instead).
    const only = { rows: [{ key: '7:0', cartons: 44 }], lines: [{ jfCode: 'JF0970', cartons: 38 }] };
    assert.deepEqual(D.acceptPairs(only, [{ row: '7:0', jfCode: 'JF0970', sure: true, reason: 'pill crusher' }]), [{ row: '7:0', jfCode: 'JF0970', reason: 'pill crusher' }]);
    // Several rows on one line when their cartons add up to it (Guilin Yoho: two rows of 150
    // cartons, our HW0109 on two POs, 300).
    const split = { rows: [{ key: '7:0', cartons: 150 }, { key: '7:1', cartons: 150 }, { key: '7:2', cartons: 10 }], lines: [{ jfCode: 'HW0109', cartons: 300 }, { jfCode: 'HW0001', cartons: 10 }] };
    assert.deepEqual(D.acceptPairs(split, [{ row: '7:0', jfCode: 'HW0109', sure: true, reason: 'a' }, { row: '7:1', jfCode: 'HW0109', sure: true, reason: 'b' }]).map(p => p.row), ['7:0', '7:1']);
    // ... and not when they do not, or when a row's cartons are unknown.
    assert.deepEqual(D.acceptPairs(split, [{ row: '7:0', jfCode: 'HW0109', sure: true, reason: '' }, { row: '7:2', jfCode: 'HW0109', sure: true, reason: '' }]), []);
    const blindSplit = { rows: [{ key: '7:0', cartons: 150 }, { key: '7:1', cartons: null }], lines: [{ jfCode: 'HW0109', cartons: 300 }, { jfCode: 'X', cartons: 1 }] };
    assert.deepEqual(D.acceptPairs(blindSplit, [{ row: '7:0', jfCode: 'HW0109', sure: true, reason: '' }, { row: '7:1', jfCode: 'HW0109', sure: true, reason: '' }]), []);
    // Garbage in: nothing out.
    assert.deepEqual(D.acceptPairs(q, null), []);
    assert.deepEqual(D.acceptPairs(q, [null, 'x', { row: 7 }]), []);
});

test('a kept answer places its row in the check, after every other way, and says so', () => {
    const rows = PUTTY_ROWS();
    D.applyPairs({ lines: rows }, 7, [{ row: '7:0', jfCode: 'JF0170', reason: 'Classic Colours' }, { row: '7:1', jfCode: 'JF1418', reason: 'Blue 57g' }]);
    assert.deepEqual(rows.map(r => r.matchedJfCode), ['JF0170', 'JF1418']);
    const c = comparePackingList(PUTTY(), pl(rows));
    assert.deepEqual(c.lines.map(l => [l.jfCode, l.matchMethod, l.placedBy]).sort(), [['JF0170', 'no_code', 'description'], ['JF1418', 'no_code', 'description']]);
    assert.match(c.lines.find(l => l.jfCode === 'JF0170').differences.find(d => d.field === 'productCode').message, /by description \(Classic Colours\)/);
    // A row placed some other way first keeps that place: the stored answer is not consulted.
    const byQty = [row({ description: 'x', quantity: 100, matchedJfCode: 'JF0002' })];
    const c2 = comparePackingList([order(), order({ id: 2, jf_code: 'JF0002', quantity: 500 })], pl(byQty));
    assert.equal(c2.lines.find(l => l.jfCode === 'JF0001').placedBy, 'quantity');
    // An answer naming a line already taken, or not in the container: the row stays unexpected.
    const gone = comparePackingList([order({ quantity: 7 })], pl([row({ quantity: 999, cartons: 99, matchedJfCode: 'JF4444' })]));
    assert.equal(gone.summary.notExpected, 1);
    // Two rows named for one line are placed together on it.
    const yoho = [row({ jfCode: 'HW-WH-30-BAR-NAT_12', poNumber: 'Yoho-111', quantity: 1200, cartons: 150, matchedJfCode: 'HW0109' }), row({ jfCode: 'HW-WH-30-BAR-NAT_12', poNumber: 'Yoho-112', quantity: 1200, cartons: 150, matchedJfCode: 'HW0109' })];
    const c3 = comparePackingList([order({ id: 1, jf_code: 'HW0109', po_number: 'PO_00373H', quantity: 1200, units_per_carton: 8 }), order({ id: 2, jf_code: 'HW0109', po_number: 'PO_00389H', quantity: 1200, units_per_carton: 8 })], pl(yoho));
    assert.deepEqual([c3.lines.length, c3.lines[0].placedBy, c3.lines[0].packed.cartons], [1, 'description', 300]);
    // An answer for another list's row is not written on this one.
    const mine = [row(), row()];
    D.applyPairs({ lines: mine }, 7, [{ row: '8:0', jfCode: 'JF0001', reason: '' }]);
    assert.deepEqual(mine.map(r => r.matchedJfCode ?? null), [null, null]);
    // Applying again replaces the answers: a row no longer named loses its match.
    D.applyPairs({ lines: rows }, 7, [{ row: '7:1', jfCode: 'JF1418', reason: 'Blue' }]);
    assert.deepEqual(rows.map(r => r.matchedJfCode ?? null), [null, 'JF1418']);
});

test('every way a row with no code is placed is named on the line', () => {
    const c = comparePackingList(
        [order({ id: 1, jf_code: 'JF0001', po_number: 'PO_A', quantity: 100 }), order({ id: 2, jf_code: 'JF0002', po_number: 'PO_B', quantity: 300, units_per_carton: 100 })],
        pl([row({ poNumber: 'PO_A', quantity: 5 }), row({ quantity: 999, cartons: 3 })])
    );
    assert.deepEqual(c.lines.map(l => [l.jfCode, l.placedBy]).sort(), [['JF0001', 'po'], ['JF0002', 'cartons']]);
    const byCode = comparePackingList([order()], pl([row({ jfCode: 'JF0001', poNumber: 'PO_00001J' })]));
    assert.equal(byCode.lines[0].placedBy, null);
});

test('the question put to the model names our lines and the rows, and asks for sure pairs only', () => {
    const q = D.questionOf(comparePackingList(PUTTY(), pl(PUTTY_ROWS())), 7);
    const text = D.promptOf(q);
    for (const s of ['7:0', '7:1', 'JF0170', 'JF1418', 'Classic Colours', '94']) assert.ok(text.includes(s), s);
    assert.match(D.SYSTEM_INSTRUCTION, /size|colour/i);
    assert.deepEqual(D.RESPONSE_SCHEMA.properties.pairs.items.required, ['row', 'jfCode', 'sure', 'reason']);
});
