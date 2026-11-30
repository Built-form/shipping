'use strict';

// What the lines of recorded transfers to suppliers point at. Moved here
// unchanged from src/handlers/orders.js, so that a tool can use it without
// loading that file: orders.js writes to the database as it loads (it gives
// suppliers with no portal code one).

const shipmentPaymentsService = require('./shipment-payments');
const extrasLib = require('../lib/payment-extras');

// Resolve what each line points at. Keyed `${kind}:${id}`; a missing entry is
// a target that no longer exists.
async function loadSupplierPaymentTargets(conn, lines) {
    const out = new Map();
    const idsOf = kind => [...new Set(lines.filter(l => l.kind === kind).map(l => l.id))];
    const balIds = idsOf('balance');
    if (balIds.length) {
        const ph = balIds.map(() => '?').join(',');
        const [rows] = await conn.query(
            `SELECT p.*, (SELECT COALESCE(SUM(a.amount), 0) FROM shipment_payment_allocations a WHERE a.payment_id = p.id) AS allocated
               FROM shipment_payments p WHERE p.id IN (${ph}) AND p.deleted_at IS NULL`, balIds
        );
        for (const r of rows) {
            out.set(`balance:${r.id}`, {
                kind: 'balance', id: r.id, amount: Number(r.amount), currency: r.currency, status: r.status,
                supplier: r.supplier_name, supplierKey: r.supplier_key, settledBy: r.settled_by_payment_id ?? null, paidOn: r.paid_on || null,
                allocated: Number(r.allocated) || 0, label: r.shipment_reference || String(r.shipment_id), source: r.source || 'manual',
                shipmentId: r.shipment_id, shipmentReference: r.shipment_reference, invoiceNumber: r.invoice_number || null,
                purchaseOrderId: null, poNumber: null, paymentType: null,
            });
        }
    }
    const piIds = idsOf('pi');
    if (piIds.length) {
        const ph = piIds.map(() => '?').join(',');
        const [rows] = await conn.query(
            `SELECT p.*, po.po_number, po.supplier AS po_supplier, i.pi_submission_id
               FROM purchase_order_invoice_payments p
               JOIN purchase_orders po ON po.id = p.purchase_order_id AND po.deleted_at IS NULL
               JOIN purchase_order_invoices i ON i.id = p.purchase_order_invoice_id AND i.deleted_at IS NULL
              WHERE p.id IN (${ph})`, piIds
        );
        for (const r of rows) {
            out.set(`pi:${r.id}`, {
                kind: 'pi', id: r.id, amount: r.amount_due != null ? Number(r.amount_due) : null,
                currency: (r.currency || '').toUpperCase() || null, status: r.payment_status,
                supplier: r.po_supplier, supplierKey: shipmentPaymentsService.supplierKey(r.po_supplier), settledBy: r.settled_by_payment_id ?? null,
                label: r.po_number, purchaseOrderId: r.purchase_order_id, poNumber: r.po_number,
                paymentType: r.payment_type || null, invoiceId: r.purchase_order_invoice_id,
                shipmentId: null, shipmentReference: null, invoiceNumber: null,
                // isPayable's inputs: a portal PI is payable only once its bank details are verified.
                piSubmissionId: r.pi_submission_id ?? null, bankVerificationStatus: r.bank_verification_status ?? null,
            });
        }
    }
    const poIds = idsOf('po_deposit');
    if (poIds.length) {
        const ph = poIds.map(() => '?').join(',');
        const [rows] = await conn.query(
            `SELECT po.id, po.po_number, po.supplier, po.currency,
                    (SELECT COUNT(*) FROM purchase_order_invoice_payments q
                       JOIN purchase_order_invoices i ON i.id = q.purchase_order_invoice_id AND i.deleted_at IS NULL
                      WHERE q.purchase_order_id = po.id AND q.payment_type IN ('deposit', 'full')) AS deposit_pis
               FROM purchase_orders po WHERE po.id IN (${ph}) AND po.deleted_at IS NULL`, poIds
        );
        for (const r of rows) {
            out.set(`po_deposit:${r.id}`, {
                kind: 'po_deposit', id: r.id, amount: null, currency: (r.currency || '').toUpperCase() || null, status: null,
                supplier: r.supplier, supplierKey: shipmentPaymentsService.supplierKey(r.supplier), settledBy: null,
                label: r.po_number, purchaseOrderId: r.id, poNumber: r.po_number, paymentType: 'deposit',
                depositPis: Number(r.deposit_pis) || 0, shipmentId: null, shipmentReference: null, invoiceNumber: null,
            });
        }
    }
    const extraIds = idsOf('extra');
    if (extraIds.length) {
        const [rows] = await conn.query(
            `SELECT e.*, po.po_number FROM payment_extras e LEFT JOIN purchase_orders po ON po.id = e.purchase_order_id
              WHERE e.id IN (${extraIds.map(() => '?').join(',')}) AND e.deleted_at IS NULL`, extraIds
        );
        for (const r of rows) {
            out.set(`extra:${r.id}`, {
                kind: 'extra', id: r.id, amount: Number(r.amount), currency: r.currency, status: r.status,
                supplier: r.supplier_name, supplierKey: r.supplier_key, settledBy: r.settled_by_payment_id ?? null, paidOn: r.paid_on || null,
                label: extrasLib.lineLabel(r), purchaseOrderId: r.purchase_order_id ?? null, poNumber: r.po_number || null,
                paymentType: null, shipmentId: r.shipment_id ?? null, shipmentReference: r.shipment_reference || null, invoiceNumber: null,
                extraKind: r.kind, ridesWith: r.rides_with, forwarderId: r.forwarder_id ?? null,
            });
        }
    }
    const qcIds = idsOf('qc');
    if (qcIds.length) {
        const [rows] = await conn.query(
            `SELECT o.id, o.jf_code, o.asin, o.quantity, o.unit_price, o.purchase_order_id, po.po_number, po.supplier, po.currency
               FROM orders o JOIN purchase_orders po ON po.id = o.purchase_order_id AND po.deleted_at IS NULL
              WHERE o.id IN (${qcIds.map(() => '?').join(',')}) AND o.deleted_at IS NULL`, qcIds
        );
        for (const r of rows) {
            const code = [r.jf_code, r.asin].find(v => /_FQC$/i.test(String(v || '').trim())) || null;
            const value = r.quantity != null && r.unit_price != null ? Math.round(Number(r.quantity) * Number(r.unit_price) * 100) / 100 : null;
            out.set(`qc:${r.id}`, {
                // amount: the line's value — the most any transfers can put on it.
                kind: 'qc', id: r.id, amount: code ? value : null, currency: (r.currency || '').toUpperCase() || null, status: null,
                supplier: r.supplier, supplierKey: shipmentPaymentsService.supplierKey(r.supplier), settledBy: null,
                label: `${r.po_number} QC units ${String(code || r.jf_code || r.asin || '').trim().replace(/_FQC$/i, '')}`,
                purchaseOrderId: r.purchase_order_id, poNumber: r.po_number, paymentType: null,
                shipmentId: null, shipmentReference: null, invoiceNumber: null,
                isQcUnit: !!code,
            });
        }
    }
    const repackagedIds = idsOf('repackaged');
    if (repackagedIds.length) {
        const [rows] = await conn.query(
            `SELECT o.id, o.jf_code, o.asin, o.quantity, o.unit_price, o.status, o.purchase_order_id, po.po_number, po.supplier, po.currency
               FROM orders o JOIN purchase_orders po ON po.id = o.purchase_order_id AND po.deleted_at IS NULL
              WHERE o.id IN (${repackagedIds.map(() => '?').join(',')}) AND o.deleted_at IS NULL`, repackagedIds
        );
        for (const r of rows) {
            const value = r.quantity != null && r.unit_price != null ? Math.round(Number(r.quantity) * Number(r.unit_price) * 100) / 100 : null;
            out.set(`repackaged:${r.id}`, {
                // amount: the line's value — the most any transfers can put on it.
                kind: 'repackaged', id: r.id, amount: value, currency: (r.currency || '').toUpperCase() || null, status: null,
                supplier: r.supplier, supplierKey: shipmentPaymentsService.supplierKey(r.supplier), settledBy: null,
                label: `${r.po_number} combined / repackaged ${String(r.jf_code || r.asin || '').trim()}`,
                purchaseOrderId: r.purchase_order_id, poNumber: r.po_number, paymentType: null,
                shipmentId: null, shipmentReference: null, invoiceNumber: null,
                isRepackaged: r.status === 'REPACKAGED',
            });
        }
    }
    return out;
}

module.exports = { loadSupplierPaymentTargets };
