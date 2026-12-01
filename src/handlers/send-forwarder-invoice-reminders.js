require('dotenv').config();
const log = require('../lib/logger');
const { getPool, closePool } = require('../db');
const { runForwarderInvoiceReminders } = require('../services/forwarder-invoice-reminders');
const { HOLD_INBOX } = require('../lib/forwarder-invoice-reminders');

// ── Forwarder invoice reminder sweep ────────────────────────────────────────
// Scheduled on working days (serverless.yml: sendForwarderInvoiceReminders).
// From two weeks before a container's ETA, each forwarder attached to it whose
// invoice we do not have (not on the supplier portal, and not filed by our
// team) is emailed a link to the container's page, and again every other day
// until it is in: one email per forwarder
// (docs/forwarder-invoice-reminders.md, src/services/forwarder-invoice-reminders.js).
//
// ON HOLD until further notice (2026-11-30): every email goes to HOLD_INBOX
// (src/lib/forwarder-invoice-reminders.js) instead of the forwarder.
//
// A forwarder is emailed at most once in two days (claimed before its email
// goes), so an extra run sends nothing twice. Optional event payload:
//   { dryRun: true }  report who would be emailed about what; send and write nothing
//   { force: true }   run at a weekend too
//   { today: 'YYYY-MM-DD' }  the day to run as (default: today, Europe/London)
exports.handler = async (event) => {
    try {
        log.info('[send-forwarder-invoice-reminders] starting');
        const opts = {};
        if (event?.dryRun === true) opts.dryRun = true;
        if (event?.force === true) opts.force = true;
        if (typeof event?.today === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(event.today)) opts.today = event.today;
        const summary = await runForwarderInvoiceReminders(getPool(), opts);
        log.info('[send-forwarder-invoice-reminders] done', { ...summary, emails: undefined });
        return { statusCode: 200, body: JSON.stringify({ message: 'Forwarder invoice reminders processed', summary }) };
    } catch (err) {
        log.error('[send-forwarder-invoice-reminders] failed', err);
        return { statusCode: 500, body: JSON.stringify({ error: err.message }) };
    }
};

// Local runner: `node src/handlers/send-forwarder-invoice-reminders.js --dry-run`
// (--force runs at a weekend too). Without --dry-run it SENDS, so it must be
// told which database and which portal it is about to use, as the ready-date
// runner is (send-ready-date-reminders.js):
//   --confirm-host <DB_HOST> --confirm-portal <SUPPLIER_PORTAL_URL>
// .env can pair the live database with the test portal's address, and every
// link in the emails is that portal's.
if (require.main === module) {
    const args = process.argv.slice(2);
    const valueOf = flag => (args.includes(flag) ? String(args[args.indexOf(flag) + 1] || '') : '');
    const trim = v => String(v || '').trim().replace(/\/+$/, '');
    const dryRun = args.includes('--dry-run');
    const host = trim(process.env.DB_HOST);
    const portal = trim(process.env.SUPPLIER_PORTAL_URL);
    if (!dryRun && (trim(valueOf('--confirm-host')) !== host || trim(valueOf('--confirm-portal')) !== portal || !host || !portal)) {
        console.error(HOLD_INBOX
            ? `Refused: this would SEND emails (on hold: to ${HOLD_INBOX} only, not to forwarders). It is set to use`
            : 'Refused: this would SEND emails to forwarders. It is set to use');
        console.error(`  database  ${host || '(DB_HOST unset)'}`);
        console.error(`  portal    ${portal || '(SUPPLIER_PORTAL_URL unset)'}   <- every link in the emails`);
        console.error('If both are right, run it again with');
        console.error(`  --confirm-host ${host} --confirm-portal ${portal}`);
        console.error('or add --dry-run to see who would be emailed.');
        process.exit(2);
    }
    exports.handler({ dryRun, force: args.includes('--force') })
        .then((result) => console.log(JSON.stringify(JSON.parse(result.body), null, 2)))
        .catch((err) => { console.error('Fatal:', err); process.exit(1); })
        .finally(() => closePool());
}
