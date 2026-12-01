'use strict';

// Seed commercial_invoice_rejected (category 'Supplier portal'): the email to
// a supplier whose commercial invoice was rejected because it does not match
// the PO (src/services/invoice-decision-routes.js, docs/invoice-po-match.md).
// INSERT IGNORE: an existing row is never overwritten.

const { COMMERCIAL_INVOICE_REJECTED_TEMPLATE: t } = require('../../lib/email-template-defaults');

exports.up = async (conn, { log }) => {
    const [r] = await conn.query(
        `INSERT IGNORE INTO email_templates (template_key, name, category, description, subject, body_html)
         VALUES (?, ?, ?, ?, ?, ?)`,
        [t.key, t.name, t.category || null, t.description || null, t.subject || null, t.bodyHtml]
    );
    log(r.affectedRows ? `${t.key} created` : `${t.key} already existed`);
};
