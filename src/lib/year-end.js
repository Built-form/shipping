'use strict';

// The year-end cut-off (docs/year-end.md): for one year-end date, which
// consignments were received in the year, which were already on a vessel or a
// flight on that date and reached the warehouse after it, which a person has
// to decide, and which sit just outside. Pure: the routes
// (src/services/year-end-routes.js) run the queries below and hand the rows to
// buildYearEnd.
//
// The rule, in the order it is applied to a consignment:
//   1. First warehouse receipt on or before the cut-off -> RECEIVED in the
//      year (or an earlier year: not listed).
//   2. Otherwise the carrier's own ACTUAL loaded / departed date decides:
//      on or before the cut-off -> IN TRANSIT; up to NEAR_DAYS after -> NEAR.
//   3. No carrier date: goods that have still not left the supplier today are
//      not listed. A departure date typed on the shipment or the order is a
//      hint, never proof: on or before the cut-off -> TO CHECK; up to
//      NEAR_DAYS after -> NEAR. With no such date, a planned departure or a
//      ready date on or before the cut-off -> TO CHECK.
// An estimated carrier date is never used. Only receipts of type 'received'
// count as received (quarantined units included); 'not_received' bookings are
// reported, never counted.

const NEAR_DAYS = 14;          // loaded this many days after the cut-off is still shown, as "near"
const LAST_WEEK_DAYS = 7;      // received this close before the cut-off is flagged
const CHECK_DAYS = 90;         // received later than this after the cut-off was not in transit on it
const LISTS = ['received', 'inTransit', 'toCheck', 'near'];
const MAX_NOTE = 500;

// Statuses of a line that has left the supplier.
const SHIPPED = new Set(['ON_SEA', 'ON_AIR', 'ARRIVED_AT_WAREHOUSE', 'RECEIVED', 'PARTIALLY_RECEIVED', 'IN_WAREHOUSE', 'MINTSOFT', 'REPACKAGED']);
// Statuses of a line the warehouse has closed.
const CLOSED = new Set(['RECEIVED', 'IN_WAREHOUSE', 'MINTSOFT', 'REPACKAGED']);

const ISO = "'%Y-%m-%dT%H:%i:%sZ'";
const DAY = "'%Y-%m-%d'";

// Each statement is read by one query and joined here, never in SQL: text
// compared across tables is where the proxy's collation bites (README, "Views
// and the proxy's collation").
const SQL = {
    orders: `
        SELECT id, jf_code, asin, product_name, quantity, status, po_number, supplier,
               container_number, external_container_number, awb_number, vessel_name,
               DATE_FORMAT(shipped_date, ${DAY}) AS shipped_date,
               DATE_FORMAT(estimated_departure_date, ${DAY}) AS estimated_departure_date,
               DATE_FORMAT(actual_ready_date, ${DAY}) AS actual_ready_date,
               DATE_FORMAT(delivery_date, ${DAY}) AS delivery_date,
               unit_price, dates
        FROM orders
        WHERE deleted_at IS NULL`,
    receipts: `
        SELECT order_id,
               SUM(CASE WHEN type = 'received' THEN quantity ELSE 0 END) AS received,
               SUM(CASE WHEN type = 'received' AND quarantined = 1 THEN quantity ELSE 0 END) AS quarantined,
               SUM(CASE WHEN type = 'received' THEN 0 ELSE quantity END) AS not_received,
               DATE_FORMAT(MIN(CASE WHEN type = 'received' THEN received_at END), ${ISO}) AS first_at,
               DATE_FORMAT(MAX(CASE WHEN type = 'received' THEN received_at END), ${ISO}) AS last_at,
               DATE_FORMAT(MIN(CASE WHEN type = 'received' THEN NULL ELSE received_at END), ${ISO}) AS not_received_at
        FROM order_receipts
        GROUP BY order_id`,
    // Never `raw` or `route_geojson`: they are most of the table's weight.
    containers: `
        SELECT container_number, shipping_line, vessel_name, voyage, pol_name, pod_name,
               DATE_FORMAT(departure_date, ${DAY}) AS departure_date, departure_is_actual,
               DATE_FORMAT(arrival_date, ${DAY}) AS arrival_date, arrival_is_actual, milestones
        FROM containers`,
    airShipments: `
        SELECT awb_number, airline_name, origin_name, destination_name,
               DATE_FORMAT(departure_date, ${DAY}) AS departure_date, departure_is_actual,
               DATE_FORMAT(arrival_date, ${DAY}) AS arrival_date, arrival_is_actual
        FROM air_shipments`,
    shipments: `
        SELECT id, reference, mode, tracking_ref, vessel_name, bl_number,
               DATE_FORMAT(departed_at, ${DAY}) AS departed_at,
               DATE_FORMAT(arrived_at, ${DAY}) AS arrived_at
        FROM shipments
        WHERE deleted_at IS NULL AND cancelled_at IS NULL AND merged_into_id IS NULL`,
    shipmentLines: 'SELECT shipment_id, order_id FROM shipment_lines',
    forwarderBls: `
        SELECT shipment_id, COUNT(*) AS files
        FROM shipment_forwarder_documents
        WHERE deleted_at IS NULL AND kind = 'bill_of_lading'
        GROUP BY shipment_id`,
    archive: `
        SELECT c.internal_number, c.container_number,
               JSON_EXTRACT(c.properties_json, '$."BOLs Attached"') = true AS bl_ticked,
               (SELECT COUNT(*) FROM notion_archive_files f WHERE f.container_id = c.id AND f.type = 'bill_of_lading') AS bl_files
        FROM notion_archive_containers c`,
    decisions: `
        SELECT id, consignment_key, decision, note, decided_by_email,
               DATE_FORMAT(decided_at, ${ISO}) AS decided_at
        FROM year_end_decisions
        WHERE cut_off = ?`,
    decisionOne: 'SELECT id, decision, note, decided_by_email FROM year_end_decisions WHERE cut_off = ? AND consignment_key = ? FOR UPDATE',
    decisionInsert: 'INSERT INTO year_end_decisions (cut_off, consignment_key, reference, carrier_number, decision, note, decided_by_email, decided_at) VALUES (?, ?, ?, ?, ?, ?, ?, UTC_TIMESTAMP())',
    decisionUpdate: 'UPDATE year_end_decisions SET decision = ?, note = ?, decided_by_email = ?, decided_at = UTC_TIMESTAMP() WHERE id = ?',
    decisionDelete: 'DELETE FROM year_end_decisions WHERE id = ?',
};

// The sources a list can be built without. Each says what is lost.
const OPTIONAL = ['airShipments', 'forwarderBls', 'archive', 'decisions'];

const LONDON = new Intl.DateTimeFormat('en-CA', { timeZone: 'Europe/London', year: 'numeric', month: '2-digit', day: '2-digit' });

// The London calendar day of a UTC moment ('2026-06-30T23:30:00Z' is 1 July).
function londonDate(iso) {
    if (!iso) return null;
    const t = Date.parse(iso);
    return Number.isNaN(t) ? null : LONDON.format(new Date(t));
}

const pad = n => String(n).padStart(2, '0');
const fmt = d => `${d.getUTCFullYear()}-${pad(d.getUTCMonth() + 1)}-${pad(d.getUTCDate())}`;
const utc = day => new Date(`${day}T00:00:00Z`);
const addDays = (day, n) => { const d = utc(day); d.setUTCDate(d.getUTCDate() + n); return fmt(d); };

function parseCutOff(value) {
    if (typeof value !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(value)) return null;
    const d = utc(value);
    return Number.isNaN(d.getTime()) || fmt(d) !== value ? null : value;
}

// The day after last year's cut-off. A month-end stays a month-end, so a year
// ending 29 February follows one that ended 28 February.
function yearStartOf(cutOff) {
    const d = utc(cutOff);
    const [y, m, day] = [d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate()];
    const lastOf = (yy, mm) => new Date(Date.UTC(yy, mm + 1, 0)).getUTCDate();
    const prevDay = day === lastOf(y, m) ? lastOf(y - 1, m) : Math.min(day, lastOf(y - 1, m));
    return addDays(fmt(new Date(Date.UTC(y - 1, m, prevDay))), 1);
}

function parseDecision(body) {
    const decision = body ? body.decision : undefined;
    if (decision === null || decision === undefined || decision === '') return { decision: null, note: null };
    if (decision !== 'include' && decision !== 'exclude') return { error: 'A decision is include or exclude.' };
    const note = typeof body.note === 'string' ? body.note.trim() : '';
    if (!note) return { error: 'Say why, in a few words.' };
    if (note.length > MAX_NOTE) return { error: `The reason is at most ${MAX_NOTE} characters.` };
    return { decision, note };
}

const trim = v => (v == null ? '' : String(v).trim());
const tight = v => trim(v).toUpperCase().replace(/[^A-Z0-9]/g, '');
const num = v => (v == null || v === '' ? null : Number(v));
const least = list => list.filter(Boolean).sort()[0] || null;
const most = list => list.filter(Boolean).sort().pop() || null;
const json = (v) => {
    if (v == null) return null;
    if (typeof v !== 'string') return v;
    try { return JSON.parse(v); } catch { return null; }
};
const day10 = v => (v ? String(v).slice(0, 10) : null);

function modeOf(shipment, ref, lines) {
    const m = trim(shipment && shipment.mode).toLowerCase();
    if (m === 'sea' || m === 'air' || m === 'road') {
        // A road or air consignment was often opened as SEA; its name says so.
        if (m === 'sea' && /\bair\b/i.test(ref)) return 'air';
        if (m === 'sea' && /\broad\b/i.test(ref)) return 'road';
        return m;
    }
    if (/\bair\b/i.test(ref) || lines.some(l => trim(l.awb_number))) return 'air';
    if (/\broad\b/i.test(ref)) return 'road';
    return 'sea';
}

function seaTracking(box) {
    const ms = (json(box.milestones) || []).filter(m => m && m.is_actual && m.timestamp);
    const first = event => ms.find(m => m.event === event);
    const last = event => ms.filter(m => m.event === event).pop();
    const load = first('LOAD');
    const depa = first('DEPA');
    const loadedOn = day10(load && load.timestamp) || day10(depa && depa.timestamp) || (Number(box.departure_is_actual) === 1 ? day10(box.departure_date) : null);
    const from = load || depa || {};
    return {
        loadedOn,
        arrivedPortOn: day10(last('ARRV') && last('ARRV').timestamp) || (Number(box.arrival_is_actual) === 1 ? day10(box.arrival_date) : null),
        gateOutOn: day10(last('GTOT') && last('GTOT').timestamp),
        carrier: box.shipping_line || null,
        vessel: (from.vessel && from.vessel.name) || box.vessel_name || null,
        voyage: from.voyage || box.voyage || null,
        pol: box.pol_name || null,
        pod: box.pod_name || null,
    };
}

function airTracking(flight) {
    return {
        loadedOn: Number(flight.departure_is_actual) === 1 ? day10(flight.departure_date) : null,
        arrivedPortOn: Number(flight.arrival_is_actual) === 1 ? day10(flight.arrival_date) : null,
        gateOutOn: null,
        carrier: flight.airline_name || null,
        vessel: null,
        voyage: null,
        pol: flight.origin_name || null,
        pod: flight.destination_name || null,
    };
}

const NO_TRACKING = { loadedOn: null, arrivedPortOn: null, gateOutOn: null, carrier: null, vessel: null, voyage: null, pol: null, pod: null };

function lineOf(o, r) {
    const dates = json(o.dates) || {};
    const flags = [];
    let received = 0;
    let firstOn = null;
    let lastOn = null;
    let source = null;
    if (r) {
        received = Number(r.received) || 0;
        firstOn = londonDate(r.first_at);
        lastOn = londonDate(r.last_at);
        source = firstOn ? 'receipt' : null;
    } else if (CLOSED.has(o.status)) {
        // Closed with no receipt rows (lines from before receipts were kept):
        // the order's own quantity and dates stand, and the line says so.
        received = Number(o.quantity) || 0;
        firstOn = londonDate(dates.received_by_warehouse) || londonDate(dates.received) || day10(o.delivery_date);
        lastOn = firstOn;
        source = londonDate(dates.received_by_warehouse) || londonDate(dates.received) ? 'order' : (firstOn ? 'deliveryDate' : null);
        flags.push('noReceiptRows');
    }
    const ordered = Number(o.quantity) || 0;
    const notReceived = r ? Number(r.not_received) || 0 : 0;
    if (r && received > 0 && received < ordered) flags.push('short');
    if (r && received > ordered) flags.push('over');
    if (notReceived > 0) flags.push('notReceived');
    if (!trim(o.supplier)) flags.push('noSupplier');
    return {
        line: {
            orderId: o.id, jfCode: o.jf_code || null, asin: o.asin || null, productName: o.product_name || null,
            po: trim(o.po_number) || null, supplier: trim(o.supplier) || null, status: o.status,
            ordered, received, quarantined: r ? Number(r.quarantined) || 0 : 0, notReceived,
            unitPrice: num(o.unit_price), flags,
        },
        firstOn, lastOn, source,
        notReceivedOn: r ? londonDate(r.not_received_at) : null,
        readyOn: least([day10(o.actual_ready_date), londonDate(dates.ready)]),
    };
}

// Lines of one of our numbers, split by carrier number when the number was used twice.
function groupLines(orders) {
    const byRef = new Map();
    for (const o of orders) {
        if (o.status === 'DESTROYED') continue;
        const ref = trim(o.container_number);
        // A line on no container is listed only once it has left the supplier, by its PO.
        if (!ref && !SHIPPED.has(o.status)) continue;
        const refKey = ref || `(no container) ${trim(o.po_number) || `order ${o.id}`}`;
        if (!byRef.has(refKey)) byRef.set(refKey, []);
        byRef.get(refKey).push(o);
    }
    const groups = [];
    for (const [ref, lines] of byRef) {
        const carrierOf = o => trim(o.external_container_number).toUpperCase() || trim(o.awb_number).toUpperCase();
        const carriers = [...new Set(lines.map(carrierOf).filter(Boolean))];
        if (carriers.length <= 1) {
            groups.push({ ref, carrierNumber: carriers[0] || null, lines });
            continue;
        }
        for (const carrierNumber of carriers) groups.push({ ref, carrierNumber, lines: lines.filter(o => carrierOf(o) === carrierNumber) });
        const loose = lines.filter(o => !carrierOf(o));
        if (loose.length) groups.push({ ref, carrierNumber: null, lines: loose, loose: true });
    }
    return groups;
}

function buildYearEnd({ cutOff, now = Date.now(), orders, receipts, containers, airShipments = [], shipments, shipmentLines, forwarderBls = [], archive = [], decisions = [], unavailable = [] }) {
    const yearStart = yearStartOf(cutOff);
    const nearEnd = addDays(cutOff, NEAR_DAYS);
    const lastWeek = addDays(cutOff, -(LAST_WEEK_DAYS - 1));
    const checkEnd = addDays(cutOff, CHECK_DAYS);

    const receiptOf = new Map(receipts.map(r => [r.order_id, r]));
    const boxOf = new Map(containers.map(c => [tight(c.container_number), c]));
    const flightOf = new Map(airShipments.map(a => [tight(a.awb_number), a]));
    const shipmentById = new Map(shipments.map(s => [s.id, s]));
    const shipmentsOfOrder = new Map();
    for (const l of shipmentLines) {
        if (!shipmentById.has(l.shipment_id)) continue;
        if (!shipmentsOfOrder.has(l.order_id)) shipmentsOfOrder.set(l.order_id, []);
        shipmentsOfOrder.get(l.order_id).push(l.shipment_id);
    }
    const blFilesOf = new Map(forwarderBls.map(b => [b.shipment_id, Number(b.files) || 0]));
    const decisionOf = new Map(decisions.map(d => [d.consignment_key, d]));

    const consignments = [];
    for (const group of groupLines(orders)) {
        const { ref, carrierNumber } = group;
        const built = group.lines.map(o => lineOf(o, receiptOf.get(o.id)));
        const lines = built.map(b => b.line);

        // The shipment most of its lines are on.
        const tally = new Map();
        for (const o of group.lines) for (const id of shipmentsOfOrder.get(o.id) || []) tally.set(id, (tally.get(id) || 0) + 1);
        const shipmentId = [...tally].sort((a, b) => b[1] - a[1] || a[0] - b[0]).map(([id]) => id)[0] || null;
        const shipment = shipmentId ? shipmentById.get(shipmentId) : null;

        const mode = modeOf(shipment, ref, group.lines);
        const box = carrierNumber ? boxOf.get(tight(carrierNumber)) : null;
        const flight = carrierNumber ? flightOf.get(tight(carrierNumber)) : null;
        const tracking = box ? seaTracking(box) : flight ? airTracking(flight) : NO_TRACKING;

        const firstReceivedOn = least(built.map(b => b.firstOn));
        const lastReceivedOn = most(built.map(b => b.lastOn));
        const notReceivedOn = least(built.map(b => b.notReceivedOn));
        const readyOn = least(built.map(b => b.readyOn));
        const plannedDepartureOn = least(group.lines.map(o => day10(o.estimated_departure_date)));
        const shippedOn = least(group.lines.map(o => day10(o.shipped_date)));
        const departedHint = shipment && shipment.departed_at ? { on: day10(shipment.departed_at), source: 'shipment' }
            : shippedOn ? { on: shippedOn, source: 'order' } : null;
        const shipped = group.lines.some(o => SHIPPED.has(o.status));

        const filed = archive.filter(a => String(a.internal_number) === ref
            && (!carrierNumber || !trim(a.container_number) || tight(a.container_number) === tight(carrierNumber)));
        const bl = {
            number: trim(shipment && shipment.bl_number) || null,
            forwarderFiles: shipmentId ? blFilesOf.get(shipmentId) || 0 : 0,
            archiveFiles: filed.reduce((n, a) => n + (Number(a.bl_files) || 0), 0),
            ticked: filed.some(a => Number(a.bl_ticked) === 1 || a.bl_ticked === true),
        };
        const hasBl = Boolean(bl.number || bl.forwarderFiles || bl.archiveFiles || bl.ticked);

        const { loadedOn } = tracking;
        const moved = mode === 'air' ? 'Departed with the airline' : 'Loaded on the vessel';
        const receivedWords = firstReceivedOn ? `Received ${firstReceivedOn}.` : notReceivedOn ? `Booked as not received ${notReceivedOn}.` : 'Not received yet.';
        const flags = [];
        let list = null;
        let reason = null;

        if (firstReceivedOn && firstReceivedOn <= cutOff) {
            if (firstReceivedOn >= yearStart) {
                list = 'received';
                reason = `Received ${firstReceivedOn}.`;
                if (firstReceivedOn >= lastWeek) flags.push('receivedNearCutOff');
                if (lastReceivedOn > cutOff) flags.push('receivedAcrossCutOff');
            }
        } else if (loadedOn) {
            if (loadedOn <= cutOff) {
                list = 'inTransit';
                reason = `${moved} ${loadedOn}, ${firstReceivedOn ? `received ${firstReceivedOn}` : notReceivedOn ? `booked as not received ${notReceivedOn}` : 'not received yet'}.`;
            } else if (loadedOn <= nearEnd) {
                list = 'near';
                reason = `${moved} ${loadedOn}, after the cut-off.`;
            }
        } else if (shipped && !(firstReceivedOn && firstReceivedOn > checkEnd)) {
            const said = departedHint ? (departedHint.source === 'shipment' ? `Shipment record says departed ${departedHint.on}` : `Order says shipped ${departedHint.on}`) : null;
            if (departedHint && departedHint.on > cutOff) {
                if (departedHint.on <= nearEnd) {
                    list = 'near';
                    reason = `${said}, after the cut-off. Not confirmed by the carrier.`;
                }
            } else {
                const planned = plannedDepartureOn && plannedDepartureOn <= cutOff ? plannedDepartureOn : null;
                const ready = readyOn && readyOn <= cutOff ? readyOn : null;
                const undated = !departedHint && !plannedDepartureOn && !readyOn;
                if (departedHint || planned || ready || undated) {
                    list = 'toCheck';
                    reason = ['No departure date from the carrier.', said && `${said}.`, planned && `Planned departure ${planned}.`, ready && `Ready ${ready}.`, receivedWords].filter(Boolean).join(' ');
                }
            }
        }
        if (!list) continue;

        if ((list === 'inTransit' || list === 'toCheck') && !hasBl) flags.push('noBl');
        for (const l of lines) for (const f of l.flags) if (!flags.includes(f)) flags.push(f);

        const key = shipmentId ? `shipment:${shipmentId}` : `ref:${ref}|${carrierNumber || ''}`;
        const saved = list === 'toCheck' ? decisionOf.get(key) : null;
        consignments.push({
            key, ref, carrierNumber, mode, shipmentId, list, reason, flags,
            carrier: tracking.carrier, vessel: tracking.vessel || trim(shipment && shipment.vessel_name) || trim(group.lines[0].vessel_name) || null,
            voyage: tracking.voyage, pol: tracking.pol, pod: tracking.pod,
            loadedOn, loadedSource: loadedOn ? 'carrier' : null,
            departedHint, plannedDepartureOn, readyOn,
            arrivedPortOn: tracking.arrivedPortOn, gateOutOn: tracking.gateOutOn,
            firstReceivedOn, lastReceivedOn, notReceivedOn,
            bl,
            suppliers: [...new Set(lines.map(l => l.supplier).filter(Boolean))].sort(),
            units: {
                ordered: lines.reduce((n, l) => n + l.ordered, 0),
                received: lines.reduce((n, l) => n + l.received, 0),
                quarantined: lines.reduce((n, l) => n + l.quarantined, 0),
                notReceived: lines.reduce((n, l) => n + l.notReceived, 0),
            },
            decision: saved ? { decision: saved.decision, note: saved.note, by: saved.decided_by_email, at: saved.decided_at } : null,
            lines,
        });
    }

    const dateOf = c => (c.list === 'received' ? c.firstReceivedOn
        : c.list === 'inTransit' ? c.loadedOn
            : c.list === 'near' ? c.loadedOn || (c.departedHint && c.departedHint.on)
                : c.firstReceivedOn || c.notReceivedOn) || '9999';
    consignments.sort((a, b) => LISTS.indexOf(a.list) - LISTS.indexOf(b.list)
        || dateOf(a).localeCompare(dateOf(b))
        || a.ref.localeCompare(b.ref, 'en', { numeric: true })
        || String(a.carrierNumber).localeCompare(String(b.carrierNumber)));

    const counts = Object.fromEntries(LISTS.map(l => [l, consignments.filter(c => c.list === l).length]));
    return { generatedAt: new Date(now).toISOString(), cutOff, yearStart, nearDays: NEAR_DAYS, counts, consignments, unavailable };
}

// Only a consignment the rule could not sort takes a person's decision.
const canDecide = consignment => Boolean(consignment) && consignment.list === 'toCheck';

module.exports = {
    NEAR_DAYS, CHECK_DAYS, LISTS, MAX_NOTE, SQL, OPTIONAL,
    londonDate, parseCutOff, yearStartOf, parseDecision, buildYearEnd, canDecide,
};
