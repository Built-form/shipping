'use strict';

// Let the supplier portal read the customs papers our team added for a
// forwarder (2026-12-01_32, docs/forwarder-containers.md "The customs entry,
// in two steps"): SELECT on the one view, portal_forwarder_customs_papers_v.
// The portal's db/grants/jportal_app.sql carries the same statement.
//
// Only where the portal's login exists on this server (a GRANT to a missing
// account is error 1133). GRANT is idempotent, so a re-run changes nothing.
//
// Nothing else is granted: not the table under the view, and no write.

const PORTAL_USER = 'jportal_app';
const PORTAL_HOST = '%';

const VIEWS = ['portal_forwarder_customs_papers_v'];

exports.VIEWS = VIEWS;

exports.up = async (conn, { log }) => {
    const [users] = await conn.query(
        'SELECT 1 FROM mysql.user WHERE user = ? AND host = ?',
        [PORTAL_USER, PORTAL_HOST]
    );
    if (!users.length) {
        log(`no '${PORTAL_USER}'@'${PORTAL_HOST}' on this server; no grants to apply`);
        return;
    }
    const [[{ schema }]] = await conn.query('SELECT DATABASE() AS `schema`');
    const to = `'${PORTAL_USER}'@'${PORTAL_HOST}'`;
    for (const view of VIEWS) {
        await conn.query(`GRANT SELECT ON \`${schema}\`.${view} TO ${to}`);
    }
    log(`${to} granted the portal forwarder customs papers view on ${schema}`);
};
