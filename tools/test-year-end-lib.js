'use strict';

// The year-end cut-off rule (src/lib/year-end.js; docs/year-end.md): which
// consignments were received in the year, which were at sea on the cut-off
// date, which need a person to decide, and which sit just outside. The cases
// are the ones met in the audit of the year ended 30 June 2026, with the
// figures changed. No database, no network.
//
//   npm run test:unit

const { test } = require('node:test');
const assert = require('node:assert/strict');
const Y = require('../src/lib/year-end');

const CUT_OFF = '2026-06-30';
const NOW = Date.parse('2026-12-09T12:00:00Z');

let nextId = 1;
const order = (over = {}) => ({
    id: nextId++, jf_code: 'JF0001', asin: null, product_name: 'Thing', quantity: 100, status: 'RECEIVED',
    po_number: 'ACME-01', supplier: 'ACME', container_number: '280', external_container_number: 'MRSU0461267',
    awb_number: null, vessel_name: null, shipped_date: null, estimated_departure_date: null, actual_ready_date: null,
    delivery_date: null, unit_price: '1.5000', dates: null, ...over,
});
const receipt = (o, at, over = {}) => ({ order_id: o.id, received: o.quantity, quarantined: 0, not_received: 0, first_at: at, last_at: at, not_received_at: null, ...over });
const milestone = (event, on, actual = true, over = {}) => ({ event, is_actual: actual, timestamp: `${on} 12:00:00`, port: { name: 'NINGBO', locode: 'CNNGB' }, vessel: { name: 'PARIS EXPRESS' }, voyage: '623N', ...over });
const box = (number, milestones, over = {}) => ({
    container_number: number, shipping_line: 'Maersk', vessel_name: 'PARIS EXPRESS', voyage: '623N', pol_name: 'NINGBO', pod_name: 'FELIXSTOWE',
    departure_date: null, departure_is_actual: null, arrival_date: null, arrival_is_actual: null, milestones, ...over,
});
const run = (rows = {}) => Y.buildYearEnd({ cutOff: CUT_OFF, now: NOW, orders: [], receipts: [], containers: [], airShipments: [], shipments: [], shipmentLines: [], forwarderBls: [], archive: [], decisions: [], ...rows });
const only = (result) => { assert.equal(result.consignments.length, 1, JSON.stringify(result.consignments.map(c => [c.ref, c.list]))); return result.consignments[0]; };

test('the year runs from the day after last year\'s cut-off to the cut-off', () => {
    const r = run();
    assert.equal(r.cutOff, '2026-06-30');
    assert.equal(r.yearStart, '2025-07-01');
    assert.equal(r.nearDays, 14);
    assert.deepEqual(r.consignments, []);
    assert.equal(Y.yearStartOf('2028-02-29'), '2027-03-01');
});

test('a date is read in London, so a receipt at 23:30 UTC on 30 June is 1 July', () => {
    assert.equal(Y.londonDate('2026-06-30T23:30:00Z'), '2026-07-01');
    assert.equal(Y.londonDate('2026-06-30T22:30:00Z'), '2026-06-30');
    assert.equal(Y.londonDate('2026-12-09T23:30:00Z'), '2026-12-09');
    assert.equal(Y.londonDate(null), null);
});

test('loaded on the vessel before the cut-off and received after it: in transit', () => {
    const o = order();
    const c = only(run({
        orders: [o],
        receipts: [receipt(o, '2026-07-06T09:00:00Z')],
        containers: [box('MRSU0461267', [milestone('GTIN', '2026-05-18'), milestone('LOAD', '2026-05-21'), milestone('DEPA', '2026-05-22'), milestone('ARRV', '2026-07-02', true, { port: { name: 'FELIXSTOWE' } }), milestone('GTOT', '2026-07-06')])],
    }));
    assert.equal(c.list, 'inTransit');
    assert.equal(c.ref, '280');
    assert.equal(c.carrierNumber, 'MRSU0461267');
    assert.equal(c.mode, 'sea');
    assert.equal(c.loadedOn, '2026-05-21');
    assert.equal(c.loadedSource, 'carrier');
    assert.equal(c.arrivedPortOn, '2026-07-02');
    assert.equal(c.gateOutOn, '2026-07-06');
    assert.equal(c.firstReceivedOn, '2026-07-06');
    assert.equal(c.vessel, 'PARIS EXPRESS');
    assert.equal(c.voyage, '623N');
    assert.deepEqual(c.units, { ordered: 100, received: 100, quarantined: 0, notReceived: 0 });
    assert.deepEqual(c.suppliers, ['ACME']);
    assert.equal(c.reason, 'Loaded on the vessel 2026-05-21, received 2026-07-06.');
});

test('loaded on the cut-off date itself counts; the day after does not', () => {
    const a = order({ container_number: '290', external_container_number: 'MRSU8747236' });
    const b = order({ container_number: '289', external_container_number: 'MRSU9221987' });
    const r = run({
        orders: [a, b],
        receipts: [receipt(a, '2026-08-07T09:00:00Z'), receipt(b, '2026-08-17T09:00:00Z')],
        containers: [box('MRSU8747236', [milestone('LOAD', '2026-06-30')]), box('MRSU9221987', [milestone('LOAD', '2026-07-01')])],
    });
    const byRef = Object.fromEntries(r.consignments.map(c => [c.ref, c]));
    assert.equal(byRef['290'].list, 'inTransit');
    assert.equal(byRef['289'].list, 'near');
    assert.equal(byRef['289'].reason, 'Loaded on the vessel 2026-07-01, after the cut-off.');
});

test('loaded more than 14 days after the cut-off is not listed at all', () => {
    const a = order({ external_container_number: 'MRSU9221987' });
    const edge = order({ container_number: '300', external_container_number: 'MRSU0000300' });
    const r = run({
        orders: [a, edge],
        receipts: [receipt(a, '2026-08-17T09:00:00Z'), receipt(edge, '2026-08-17T09:00:00Z')],
        containers: [box('MRSU9221987', [milestone('LOAD', '2026-07-15')]), box('MRSU0000300', [milestone('LOAD', '2026-07-14')])],
    });
    assert.deepEqual(r.consignments.map(c => [c.ref, c.list]), [['300', 'near']]);
});

test('an estimated load date is not a load date', () => {
    const o = order({ status: 'ON_SEA', actual_ready_date: '2026-06-20' });
    const c = only(run({ orders: [o], containers: [box('MRSU0461267', [milestone('LOAD', '2026-06-25', false)])] }));
    assert.equal(c.loadedOn, null);
    assert.equal(c.list, 'toCheck');
});

test('no LOAD event: the carrier\'s actual departure from the port of loading stands in', () => {
    const o = order();
    const c = only(run({
        orders: [o], receipts: [receipt(o, '2026-07-06T09:00:00Z')],
        containers: [box('MRSU0461267', [milestone('DEPA', '2026-06-29')])],
    }));
    assert.equal(c.loadedOn, '2026-06-29');
    assert.equal(c.list, 'inTransit');
});

test('received on or before the cut-off: received in the year, and flagged when it is in the last week', () => {
    const late = order({ container_number: '282', external_container_number: 'TRHU5800520' });
    const early = order({ container_number: '275', external_container_number: 'MSKU4485245' });
    const r = run({
        orders: [late, early],
        receipts: [receipt(late, '2026-06-30T10:00:00Z'), receipt(early, '2026-06-05T10:00:00Z')],
        containers: [box('TRHU5800520', [milestone('LOAD', '2026-06-14')]), box('MSKU4485245', [milestone('LOAD', '2026-04-23')])],
    });
    const byRef = Object.fromEntries(r.consignments.map(c => [c.ref, c]));
    assert.equal(byRef['282'].list, 'received');
    assert.deepEqual(byRef['282'].flags, ['receivedNearCutOff']);
    assert.equal(byRef['282'].reason, 'Received 2026-06-30.');
    assert.equal(byRef['275'].list, 'received');
    assert.deepEqual(byRef['275'].flags, []);
});

test('a receipt late on 30 June UTC is 1 July in London: still in transit at the cut-off', () => {
    const o = order();
    const c = only(run({ orders: [o], receipts: [receipt(o, '2026-06-30T23:30:00Z')], containers: [box('MRSU0461267', [milestone('LOAD', '2026-05-21')])] }));
    assert.equal(c.firstReceivedOn, '2026-07-01');
    assert.equal(c.list, 'inTransit');
});

test('received before the year began is not in this year', () => {
    const o = order();
    const r = run({ orders: [o], receipts: [receipt(o, '2025-06-30T10:00:00Z')] });
    assert.deepEqual(r.consignments, []);
    const first = order();
    assert.equal(only(run({ orders: [first], receipts: [receipt(first, '2025-07-01T10:00:00Z')] })).list, 'received');
});

test('the container is judged by its first receipt, and the last is kept', () => {
    const a = order();
    const b = order({ jf_code: 'JF0002' });
    const c = only(run({
        orders: [a, b],
        receipts: [receipt(a, '2026-06-30T10:00:00Z'), receipt(b, '2026-07-02T10:00:00Z')],
        containers: [box('MRSU0461267', [milestone('LOAD', '2026-05-21')])],
    }));
    assert.equal(c.list, 'received');
    assert.equal(c.firstReceivedOn, '2026-06-30');
    assert.equal(c.lastReceivedOn, '2026-07-02');
    assert.ok(c.flags.includes('receivedAcrossCutOff'));
});

test('no carrier date, booked NOT received after the cut-off: to check, nothing counted as received', () => {
    const o = order({ container_number: '292', external_container_number: null, quantity: 1020, supplier: 'EUROFARM', po_number: 'EUROFARM-10', dates: { ready: '2026-06-17T10:23:00.228Z', received: '2026-07-07T09:16:43.185Z' } });
    const c = only(run({
        orders: [o],
        receipts: [{ order_id: o.id, received: 0, quarantined: 0, not_received: 1020, first_at: null, last_at: null, not_received_at: '2026-07-07T09:16:12Z' }],
        shipments: [{ id: 48, reference: '292', mode: 'SEA', tracking_ref: null, vessel_name: null, bl_number: null, departed_at: null, arrived_at: null }],
        shipmentLines: [{ shipment_id: 48, order_id: o.id }],
        archive: [{ internal_number: 292, container_number: 'ITGB.26.015098', bl_ticked: true, bl_files: 1 }],
    }));
    assert.equal(c.list, 'toCheck');
    assert.equal(c.key, 'shipment:48');
    assert.equal(c.firstReceivedOn, null);
    assert.equal(c.readyOn, '2026-06-17');
    assert.deepEqual(c.units, { ordered: 1020, received: 0, quarantined: 0, notReceived: 1020 });
    // Nothing arrived, so the line is not "short": it was booked as not received.
    assert.deepEqual(c.flags, ['notReceived']);
    assert.deepEqual(c.lines[0].flags, ['notReceived']);
    assert.deepEqual(c.bl, { number: null, forwarderFiles: 0, archiveFiles: 1, ticked: true });
    assert.equal(c.reason, 'No departure date from the carrier. Ready 2026-06-17. Booked as not received 2026-07-07.');
});

test('air with a planned departure before the cut-off and no actual one: to check', () => {
    const o = order({ container_number: '108. Air Freight', external_container_number: '1ZG07Y500412959338', quantity: 500, estimated_departure_date: '2026-06-19', dates: '{"ready":"2026-06-11T14:38:47.801Z"}' });
    const c = only(run({ orders: [o], receipts: [receipt(o, '2026-07-03T08:45:33Z')] }));
    assert.equal(c.mode, 'air');
    assert.equal(c.list, 'toCheck');
    assert.equal(c.plannedDepartureOn, '2026-06-19');
    assert.equal(c.readyOn, '2026-06-11');
    assert.equal(c.reason, 'No departure date from the carrier. Planned departure 2026-06-19. Ready 2026-06-11. Received 2026-07-03.');
});

test('air with the airline\'s actual departure is sorted like a container', () => {
    const o = order({ container_number: '113. Air Freight', external_container_number: '112-08612122', awb_number: '112-08612122' });
    const c = only(run({
        orders: [o], receipts: [receipt(o, '2026-07-02T08:00:00Z')],
        airShipments: [{ awb_number: '11208612122', airline_name: 'China Southern', origin_name: 'Guangzhou', destination_name: 'London Heathrow', departure_date: '2026-06-29', departure_is_actual: 1, arrival_date: '2026-06-30', arrival_is_actual: 1 }],
    }));
    assert.equal(c.mode, 'air');
    assert.equal(c.loadedOn, '2026-06-29');
    assert.equal(c.list, 'inTransit');
    assert.equal(c.carrier, 'China Southern');
});

test('a departure date on the shipment record only is not the carrier\'s word', () => {
    const before = order({ container_number: '284', external_container_number: null });
    const after = order({ container_number: '293', external_container_number: null });
    const r = run({
        orders: [before, after],
        receipts: [receipt(before, '2026-07-09T10:00:00Z'), receipt(after, '2026-08-14T10:00:00Z')],
        shipments: [
            { id: 40, reference: '284', mode: 'SEA', tracking_ref: null, vessel_name: 'PARIS EXPRESS', bl_number: 'BL123', departed_at: '2026-05-26', arrived_at: '2026-07-06' },
            { id: 45, reference: '293', mode: 'SEA', tracking_ref: null, vessel_name: null, bl_number: null, departed_at: '2026-07-04', arrived_at: null },
        ],
        shipmentLines: [{ shipment_id: 40, order_id: before.id }, { shipment_id: 45, order_id: after.id }],
    });
    const byRef = Object.fromEntries(r.consignments.map(c => [c.ref, c]));
    assert.equal(byRef['284'].list, 'toCheck');
    assert.equal(byRef['284'].loadedOn, null);
    assert.deepEqual(byRef['284'].departedHint, { on: '2026-05-26', source: 'shipment' });
    assert.equal(byRef['284'].reason, 'No departure date from the carrier. Shipment record says departed 2026-05-26. Received 2026-07-09.');
    assert.equal(byRef['284'].bl.number, 'BL123');
    assert.equal(byRef['293'].list, 'near');
    assert.equal(byRef['293'].reason, 'Shipment record says departed 2026-07-04, after the cut-off. Not confirmed by the carrier.');
});

test('with no carrier date, a receipt more than 90 days after the cut-off was not in transit on it', () => {
    const late = order({ container_number: 'Austria', external_container_number: null, actual_ready_date: '2026-06-01' });
    assert.deepEqual(run({ orders: [late], receipts: [receipt(late, '2026-09-29T10:00:00Z')] }).consignments, []);
    const edge = order({ container_number: 'Austria', external_container_number: null, actual_ready_date: '2026-06-01' });
    assert.equal(only(run({ orders: [edge], receipts: [receipt(edge, '2026-09-28T10:00:00Z')] })).list, 'toCheck');
});

test('with no carrier date and a ready date after the cut-off: not listed; with no dates at all: to check', () => {
    const after = order({ container_number: 'UPS', external_container_number: null, actual_ready_date: '2026-07-02', estimated_departure_date: '2026-07-05' });
    assert.deepEqual(run({ orders: [after], receipts: [receipt(after, '2026-07-10T10:00:00Z')] }).consignments, []);
    const blank = order({ container_number: 'UPS', external_container_number: null });
    const c = only(run({ orders: [blank], receipts: [receipt(blank, '2026-07-10T10:00:00Z')] }));
    assert.equal(c.list, 'toCheck');
    assert.equal(c.reason, 'No departure date from the carrier. Received 2026-07-10.');
});

test('goods still at the supplier today had not left by the cut-off: not listed', () => {
    const o = order({ status: 'CONSOLIDATED', container_number: '345', external_container_number: null, actual_ready_date: '2026-06-01' });
    assert.deepEqual(run({ orders: [o] }).consignments, []);
});

test('lines with no carrier number join their container; destroyed lines are left out', () => {
    const a = order({ container_number: '284', external_container_number: 'MRSU3099070', supplier: 'SUNMED' });
    const b = order({ container_number: ' 284 ', external_container_number: null, supplier: 'ZYMA', quantity: 40 });
    const gone = order({ container_number: '284', external_container_number: 'MRSU3099070', status: 'DESTROYED', quantity: 7 });
    const c = only(run({
        orders: [a, b, gone],
        receipts: [receipt(a, '2026-07-09T10:00:00Z'), receipt(b, '2026-07-09T11:00:00Z')],
        containers: [box('MRSU3099070', [milestone('LOAD', '2026-05-26')])],
    }));
    assert.equal(c.list, 'inTransit');
    assert.equal(c.lines.length, 2);
    assert.deepEqual(c.suppliers, ['SUNMED', 'ZYMA']);
    assert.equal(c.units.ordered, 140);
});

test('one of our numbers used for two carrier numbers is two consignments', () => {
    const a = order({ container_number: '103', external_container_number: 'AAAU1111111' });
    const b = order({ container_number: '103', external_container_number: 'BBBU2222222' });
    const r = run({
        orders: [a, b],
        receipts: [receipt(a, '2026-07-06T09:00:00Z'), receipt(b, '2026-06-01T09:00:00Z')],
        containers: [box('AAAU1111111', [milestone('LOAD', '2026-05-21')]), box('BBBU2222222', [milestone('LOAD', '2026-04-21')])],
    });
    assert.deepEqual(r.consignments.map(c => [c.key, c.list]).sort(), [['ref:103|AAAU1111111', 'inTransit'], ['ref:103|BBBU2222222', 'received']]);
});

test('a short receipt, quarantine and a line with no receipt rows are told apart', () => {
    const short = order({ container_number: '281', external_container_number: 'UETU5614770', jf_code: 'HW0168', quantity: 5202 });
    const quarantined = order({ container_number: '281', external_container_number: 'UETU5614770', jf_code: 'HW0164', quantity: 1080 });
    const none = order({ container_number: '281', external_container_number: 'UETU5614770', jf_code: 'HW0629', quantity: 126, supplier: null, dates: { received_by_warehouse: '2026-07-03T15:16:53.000Z' } });
    const c = only(run({
        orders: [short, quarantined, none],
        receipts: [receipt(short, '2026-07-03T15:57:20Z', { received: 4103 }), receipt(quarantined, '2026-07-03T15:42:21Z', { quarantined: 20 })],
        containers: [box('UETU5614770', [milestone('LOAD', '2026-05-21')])],
    }));
    assert.deepEqual(c.units, { ordered: 6408, received: 5309, quarantined: 20, notReceived: 0 });
    const byJf = Object.fromEntries(c.lines.map(l => [l.jfCode, l]));
    assert.deepEqual(byJf.HW0168.flags, ['short']);
    assert.equal(byJf.HW0168.received, 4103);
    assert.deepEqual(byJf.HW0164.flags, []);
    assert.equal(byJf.HW0164.quarantined, 20);
    // No receipt rows: the order's own quantity stands, and it says so.
    assert.deepEqual(byJf.HW0629.flags, ['noReceiptRows', 'noSupplier']);
    assert.equal(byJf.HW0629.received, 126);
    assert.deepEqual(c.flags.sort(), ['noBl', 'noReceiptRows', 'noSupplier', 'short']);
});

test('a decision is attached to its consignment, and only one to check can take one', () => {
    const o = order({ container_number: '292', external_container_number: null, actual_ready_date: '2026-06-17' });
    const rows = {
        orders: [o], receipts: [receipt(o, '2026-07-07T09:00:00Z')],
        decisions: [{ id: 3, consignment_key: 'ref:292|', decision: 'include', note: 'B/L dated 24 June', decided_by_email: 'a@b.co', decided_at: '2026-12-09T10:00:00Z' }],
    };
    const c = only(run(rows));
    assert.equal(c.key, 'ref:292|');
    assert.equal(c.list, 'toCheck');
    assert.deepEqual(c.decision, { decision: 'include', note: 'B/L dated 24 June', by: 'a@b.co', at: '2026-12-09T10:00:00Z' });
    assert.equal(Y.canDecide(c), true);
    const transit = order();
    const t = only(run({ orders: [transit], receipts: [receipt(transit, '2026-07-06T09:00:00Z')], containers: [box('MRSU0461267', [milestone('LOAD', '2026-05-21')])] }));
    assert.equal(t.decision, null);
    assert.equal(Y.canDecide(t), false);
});

test('counts and order: each list by its date, counts by list', () => {
    const a = order({ container_number: '290', external_container_number: 'MRSU8747236' });
    const b = order({ container_number: '280', external_container_number: 'MRSU0461267' });
    const r = run({
        orders: [a, b],
        receipts: [receipt(a, '2026-08-07T09:00:00Z'), receipt(b, '2026-07-06T09:00:00Z')],
        containers: [box('MRSU8747236', [milestone('LOAD', '2026-06-30')]), box('MRSU0461267', [milestone('LOAD', '2026-05-21')])],
    });
    assert.deepEqual(r.consignments.map(c => c.ref), ['280', '290']);
    assert.deepEqual(r.counts, { received: 0, inTransit: 2, toCheck: 0, near: 0 });
});

test('the cut-off must be a real date, written YYYY-MM-DD', () => {
    assert.equal(Y.parseCutOff('2026-06-30'), '2026-06-30');
    assert.equal(Y.parseCutOff('2026-02-30'), null);
    assert.equal(Y.parseCutOff('30/06/2026'), null);
    assert.equal(Y.parseCutOff(''), null);
    assert.equal(Y.parseCutOff(undefined), null);
});

test('a decision is include or exclude with a reason, or nothing', () => {
    assert.deepEqual(Y.parseDecision({ decision: 'include', note: '  B/L dated 24 June ' }), { decision: 'include', note: 'B/L dated 24 June' });
    assert.deepEqual(Y.parseDecision({ decision: null }), { decision: null, note: null });
    assert.equal(Y.parseDecision({ decision: 'include', note: ' ' }).error, 'Say why, in a few words.');
    assert.equal(Y.parseDecision({ decision: 'maybe', note: 'x' }).error, 'A decision is include or exclude.');
    assert.equal(Y.parseDecision({ decision: 'exclude', note: 'x'.repeat(501) }).error, 'The reason is at most 500 characters.');
});
