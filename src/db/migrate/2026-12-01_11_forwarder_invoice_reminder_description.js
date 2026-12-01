'use strict';

// The forwarder invoice reminder is repeated every other day (the user,
// 2026-12-01; docs/forwarder-invoice-reminders.md). The template's description,
// which ShipLine's templates manager shows, still said it is sent once.
//
// Only the description is written, and only where it is still exactly the one
// 2026-11-30_21 seeded. The subject and the body are never touched: they say
// nothing about how often, and ops may have edited them.
//
// Runs once. A database seeded after this change already holds the new text.

const { FORWARDER_INVOICE_REMINDER_TEMPLATE: t } = require('../../lib/email-template-defaults');

// What 2026-11-30_21 seeded, word for word.
const SEEDED = 'Sent automatically to a forwarder two weeks before a container’s ETA, once, when it has not uploaded its invoice for that container on the supplier portal. One email per forwarder covers every container that became due. The containers, each with its ETA and a link to its page, and a button to the supplier portal are appended automatically. Tokens: {forwarder} {containers} {count}.';

exports.SEEDED = SEEDED;

exports.up = async (conn, { log }) => {
    const [r] = await conn.query(
        'UPDATE email_templates SET description = ? WHERE template_key = ? AND deleted_at IS NULL AND description = ?',
        [t.description, t.key, SEEDED]
    );
    log(r.affectedRows ? `${t.key}: description updated` : `${t.key}: description left as it is (already new, or edited)`);
};
