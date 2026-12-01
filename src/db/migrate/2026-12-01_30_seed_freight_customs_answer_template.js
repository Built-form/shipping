'use strict';

// Seed freight_customs_answer (category 'Freight'): the email that tells the
// forwarder handling a container's customs our answer to a customs file: a
// draft entry approved or declined, the submitted entry approved or sent back
// for changes (src/services/forwarder-upload-routes.js,
// docs/forwarder-containers.md "The customs entry, in two steps").
// INSERT IGNORE: an existing row is never overwritten.

const { FREIGHT_CUSTOMS_ANSWER_TEMPLATE: t } = require('../../lib/email-template-defaults');

exports.up = async (conn, { log }) => {
    const [r] = await conn.query(
        `INSERT IGNORE INTO email_templates (template_key, name, category, description, subject, body_html)
         VALUES (?, ?, ?, ?, ?, ?)`,
        [t.key, t.name, t.category || null, t.description || null, t.subject || null, t.bodyHtml]
    );
    log(r.affectedRows ? `${t.key} created` : `${t.key} already existed`);
};
