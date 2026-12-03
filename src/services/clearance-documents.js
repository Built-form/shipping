'use strict';

// What a container is still short of before its clearance instructions can be
// made (docs/clearance-instructions.md, "Packing lists and invoices first"):
// each supplier with lines on board needs a packing list read and a commercial
// invoice (a balance invoice on the INVOICES tab). The rule is
// CI.missingDocumentsOf; this reads what it needs for one shipment.

const CI = require('../lib/clearance-instructions');
const P = require('./packing-list-check');
const R = require('./packing-review');

async function readMissingDocuments(conn, shipment) {
    const ref = String(shipment?.reference ?? '').trim();
    const found = ref ? await P.resolveContainer(conn, { containerNumber: ref }) : null;
    // No lines found under the shipment's number: no supplier to ask anything of.
    if (!found || !found.container) return [];
    const suppliers = await P.loadContainerSuppliers(conn, found.container);
    if (!suppliers.length) return [];
    const lists = await R.loadPackingLists(conn, found.container, { includeSuperseded: false });
    const [invoices] = await conn.query(
        `SELECT supplier_name FROM shipment_payment_documents
          WHERE shipment_id = ? AND doc_kind = 'balance_invoice' AND deleted_at IS NULL`,
        [Number(shipment.id)]
    );
    return CI.missingDocumentsOf({
        suppliers,
        packingLists: lists.map(l => ({ supplierKey: l.supplier_key, status: l.status })),
        invoices: invoices.map(i => ({ supplierName: i.supplier_name })),
    });
}

module.exports = { readMissingDocuments };
