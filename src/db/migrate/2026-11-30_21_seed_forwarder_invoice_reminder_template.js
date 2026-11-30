'use strict';

// Seed forwarder_invoice_reminder (category 'Supplier portal', the automatic
// emails): the email that asks a forwarder for its invoice two weeks before a
// container's ETA, when it has not sent one on the portal
// (src/services/forwarder-invoice-reminders.js,
// docs/forwarder-invoice-reminders.md). INSERT IGNORE, as
// 2026-11-18_20_seed_ready_date_reminder_template.js: an existing row is never
// overwritten.

const { FORWARDER_INVOICE_REMINDER_TEMPLATE: t } = require('../../lib/email-template-defaults');

exports.up = async (conn, { log }) => {
    const [r] = await conn.query(
        `INSERT IGNORE INTO email_templates (template_key, name, category, description, subject, body_html)
         VALUES (?, ?, ?, ?, ?, ?)`,
        [t.key, t.name, t.category || null, t.description || null, t.subject || null, t.bodyHtml]
    );
    log(r.affectedRows ? `${t.key} created` : `${t.key} already existed`);
};
