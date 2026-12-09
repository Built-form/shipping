'use strict';

// The year-end cut-off page (docs/year-end.md): what was received in a
// financial year, what was at sea on its last day, and what a person has to
// decide. The rule itself is src/lib/year-end.js.
//
//   GET /api/v1/year-end?cutOff=YYYY-MM-DD
//          { generatedAt, cutOff, yearStart, nearDays, counts, consignments,
//            unavailable, canDecide, decisionsReady }
//          Each consignment is on one list: received, inTransit, toCheck or
//          near. Reads only. Before the decisions table exists the lists
//          still come, with unavailable [{ source: 'decisions', reason:
//          'NOT_SET_UP' }] and decisionsReady false.
//   PUT /api/v1/year-end/decision   { cutOff, key, decision, note }
//          decision 'include' | 'exclude' with a note, or null to take it
//          back. Only a consignment on the toCheck list takes one: the lists
//          are rebuilt in the same transaction and anything else is refused
//          with 409 NOT_TO_CHECK. Answers { key, decision }.
//
// Both are for admin and accountant users: the page holds what was bought and
// from whom, and a decision changes what the accounts count. The server is the
// only check; the menu entry is hidden from everybody else for tidiness.
// Every refusal carries `error` and `code`: ShipLine takes a 404 without
// `error` for a route that is not deployed.

const Y = require('../lib/year-end');
const { sourceFailure } = require('../lib/files');

const MAY_USE = new Set(['admin', 'accountant']);
const READS = ['orders', 'receipts', 'containers', 'shipments', 'shipmentLines', 'airShipments', 'forwarderBls', 'archive', 'decisions'];
const MAX_KEY = 190;

class Refusal extends Error {
    constructor(status, code, error, extra = {}) {
        super(error);
        this.status = status;
        this.body = { error, code, ...extra };
    }
}

function registerYearEndRoutes(app, deps) {
    const { withConnection, recordAuditStrict, log, now = () => Date.now() } = deps;

    const route = (label, fn) => async (req, res) => {
        res.set('Cache-Control', 'no-store');
        try {
            if (!MAY_USE.has(req.userType)) throw new Refusal(403, 'NOT_ALLOWED', 'The year-end cut-off is for admin and accountant users.');
            await fn(req, res);
        } catch (e) {
            if (e instanceof Refusal) {
                if (e.status >= 500) log.error(`[${label}]`, e.body.code, e.body.error);
                return res.status(e.status).json(e.body);
            }
            log.error(`[${label}]`, e);
            res.status(500).json({ error: 'An internal error occurred.', code: 'INTERNAL' });
        }
    };

    // Every source, read once. One the rule can do without is named in
    // `unavailable` and read as empty; one it needs fails the request.
    async function read(conn, label, cutOff) {
        const rows = {};
        const unavailable = [];
        for (const name of READS) {
            try {
                [rows[name]] = await conn.query(Y.SQL[name], name === 'decisions' ? [cutOff] : undefined);
            } catch (e) {
                const reason = Y.OPTIONAL.includes(name) ? sourceFailure(e) : null;
                if (!reason) throw e;
                // The code only: an error's message can quote what it was reading.
                if (reason !== 'NOT_SET_UP') log.error(`[${label}] a source could not be read`, { source: name, reason, errno: e.errno, code: e.code });
                rows[name] = [];
                unavailable.push({ source: name, reason });
            }
        }
        return Y.buildYearEnd({ cutOff, now: now(), ...rows, unavailable });
    }

    const cutOffOf = (value) => {
        const cutOff = Y.parseCutOff(value);
        if (!cutOff) throw new Refusal(400, 'BAD_CUT_OFF', 'The cut-off is a date, written YYYY-MM-DD.');
        if (cutOff > Y.londonDate(new Date(now()).toISOString())) throw new Refusal(400, 'CUT_OFF_IN_FUTURE', 'That date has not come yet: what is received by it is not known.');
        return cutOff;
    };

    app.get('/api/v1/year-end', route('GET /year-end', async (req, res) => {
        const cutOff = cutOffOf(req.query.cutOff);
        const started = now();
        const result = await withConnection(conn => read(conn, 'GET /year-end', cutOff));
        log.info('[GET /year-end]', { cutOff, ms: now() - started, counts: result.counts, unavailable: result.unavailable });
        res.json({ ...result, canDecide: true, decisionsReady: !result.unavailable.some(u => u.source === 'decisions') });
    }));

    app.put('/api/v1/year-end/decision', route('PUT /year-end/decision', async (req, res) => {
        const body = req.body || {};
        const cutOff = cutOffOf(body.cutOff);
        const key = typeof body.key === 'string' ? body.key : '';
        if (!key || key.length > MAX_KEY) throw new Refusal(400, 'BAD_KEY', 'Say which consignment the decision is for.');
        const parsed = Y.parseDecision(body);
        if (parsed.error) throw new Refusal(400, 'BAD_DECISION', parsed.error);
        const { decision, note } = parsed;
        const userEmail = req.userEmail;

        const answer = await withConnection(async (conn) => {
            await conn.beginTransaction();
            try {
                // The lists as they are now: a decision is only for a
                // consignment the rule could not sort.
                const result = await read(conn, 'PUT /year-end/decision', cutOff);
                if (result.unavailable.some(u => u.source === 'decisions')) {
                    throw new Refusal(503, 'NOT_SET_UP', 'Decisions cannot be saved yet: the year_end_decisions table has not been created on this server.');
                }
                const consignment = result.consignments.find(c => c.key === key);
                if (!consignment) throw new Refusal(404, 'UNKNOWN_CONSIGNMENT', 'That consignment is not on the lists for this cut-off.');
                if (!Y.canDecide(consignment)) {
                    throw new Refusal(409, 'NOT_TO_CHECK', 'This consignment is sorted by its dates, so it does not take a decision. Reload the page.', { list: consignment.list });
                }

                const [[saved]] = await conn.query(Y.SQL.decisionOne, [cutOff, key]);
                const audit = { entityType: 'year_end_decision', userEmail };
                if (!decision) {
                    if (saved) {
                        await conn.query(Y.SQL.decisionDelete, [saved.id]);
                        await recordAuditStrict(conn, { ...audit, entityId: saved.id, action: 'delete', before: { cutOff, key, reference: consignment.ref, decision: saved.decision, note: saved.note, by: saved.decided_by_email }, after: null });
                    }
                } else if (saved) {
                    await conn.query(Y.SQL.decisionUpdate, [decision, note, userEmail, saved.id]);
                    await recordAuditStrict(conn, { ...audit, entityId: saved.id, action: 'update', before: { decision: saved.decision, note: saved.note }, after: { decision, note } });
                } else {
                    const [inserted] = await conn.query(Y.SQL.decisionInsert, [cutOff, key, consignment.ref, consignment.carrierNumber, decision, note, userEmail]);
                    await recordAuditStrict(conn, { ...audit, entityId: inserted.insertId, action: 'create', before: null, after: { cutOff, key, reference: consignment.ref, decision, note } });
                }
                await conn.commit();
                return { key, decision: decision ? { decision, note, by: userEmail, at: new Date(now()).toISOString() } : null };
            } catch (e) {
                await conn.rollback();
                throw e;
            }
        });
        res.json(answer);
    }));
}

module.exports = { registerYearEndRoutes };
