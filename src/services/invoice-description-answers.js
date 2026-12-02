'use strict';

// The AI's answers on invoice descriptions, kept in invoice_description_answers
// (migration 2026-12-02_20) so every Lambda shares them (the user, 2026-12-02).
//
// The portal's review is an HTTP request, and the HTTP API stops waiting at 30 s;
// the model can take longer. The Lambda carries on after the gateway gives up, so
// nothing cuts the model off any more: its answer is written here when it comes.
// The review says "still comparing" and asks again; the next request, on any
// Lambda, reads the answer, or sees it is on its way and waits for it instead of
// asking the model a second time.
//
// A pair is claimed before the model is asked (INSERT, or taking over a claim
// older than STALE_MS: that Lambda stopped), so two requests never ask for the
// same pair at once. A failed ask removes its claims: the next request asks again.

const crypto = require('crypto');
const J = require('./invoice-description-judge');

const STALE_MS = 5 * 60 * 1000;
const POLL_MS = 1500;
// The answers depend on the prompt and the models: a change asks again.
const VERSION = crypto.createHash('sha256')
    .update(JSON.stringify([J.SYSTEM_INSTRUCTION, J.JUDGE_MODELS])).digest('hex').slice(0, 16);

const keyOf = p => crypto.createHash('sha256').update(JSON.stringify([VERSION, p.poDescription, p.invoiceDescription])).digest('hex');

/** Thrown when `waitMs` ran out while another request's answer was on its way. */
class StillComparing extends Error {
    constructor() { super('The AI is still answering.'); this.code = 'STILL_COMPARING'; }
}

const isMissingTable = e => Boolean(e) && (e.code === 'ER_NO_SUCH_TABLE' || e.errno === 1146);

/**
 * A judge (same contract as judgeDescriptions: Map(id → { verdict, reason }), or
 * null when the model did not answer) that reads and writes the shared answers.
 *   waitMs  how long to wait for answers another request is getting; then
 *           StillComparing. Without it, waits until they come or go stale.
 * The model call itself is never cut short: a caller that cannot wait responds
 * and lets it finish (ci-submission-routes.js).
 */
function storedJudge({ withConnection, judge = J.judgeDescriptions, log, now = Date.now, sleep = ms => new Promise(r => setTimeout(r, ms)) }) {
    return async (pairs, { waitMs = null } = {}) => {
        const needed = pairs.filter(p => p.needsModel);
        if (!needed.length) return new Map();
        const keys = new Map(needed.map(p => [p.id, keyOf(p)]));
        const deadline = waitMs == null ? null : now() + waitMs;
        const out = new Map();
        // Asked by this request and left out of the model's answer: not asked
        // again (the check counts it as not confirmed).
        const leftOut = new Set();
        const claim = crypto.randomBytes(16).toString('hex');
        try {
            for (;;) {
                const open = needed.filter(p => !out.has(p.id) && !leftOut.has(p.id));
                if (!open.length) return out;
                const openKeys = [...new Set(open.map(p => keys.get(p.id)))];
                // Read what is known, and claim what nobody is asking for.
                const rows = await withConnection(async (conn) => {
                    for (const p of open) {
                        await conn.query(
                            `INSERT IGNORE INTO invoice_description_answers (pair_key, status, claim, po_text, invoice_text, started_at)
                             VALUES (?, 'pending', ?, ?, ?, NOW(3))`,
                            [keys.get(p.id), claim, String(p.poDescription).slice(0, 1000), String(p.invoiceDescription).slice(0, 2000)]
                        );
                    }
                    await conn.query(
                        `UPDATE invoice_description_answers SET claim = ?, started_at = NOW(3)
                          WHERE pair_key IN (?) AND status = 'pending' AND started_at < NOW(3) - INTERVAL ? SECOND`,
                        [claim, openKeys, STALE_MS / 1000]
                    );
                    const [r] = await conn.query(
                        `SELECT pair_key, status, claim, verdict, reason FROM invoice_description_answers WHERE pair_key IN (?)`, [openKeys]
                    );
                    return new Map(r.map(x => [x.pair_key, x]));
                });
                for (const p of open) {
                    const r = rows.get(keys.get(p.id));
                    if (r && r.status === 'done') out.set(p.id, { verdict: r.verdict, reason: r.reason || null });
                }
                const mine = open.filter(p => !out.has(p.id) && rows.get(keys.get(p.id))?.claim === claim);
                if (mine.length) {
                    const answers = await judge(mine);
                    await withConnection(async (conn) => {
                        for (const p of mine) {
                            const a = answers && answers.get(p.id);
                            if (a) {
                                out.set(p.id, a);
                                await conn.query(
                                    `UPDATE invoice_description_answers SET status = 'done', verdict = ?, reason = ?, model = ?, answered_at = NOW(3)
                                      WHERE pair_key = ? AND claim = ?`,
                                    [a.verdict, a.reason, a.model || null, keys.get(p.id), claim]
                                );
                            } else {
                                leftOut.add(p.id);
                                await conn.query(`DELETE FROM invoice_description_answers WHERE pair_key = ? AND claim = ? AND status = 'pending'`, [keys.get(p.id), claim]);
                            }
                        }
                    });
                    if (answers === null) return null;
                    continue;
                }
                // The rest are on their way from another request.
                if (deadline != null && now() + POLL_MS > deadline) throw new StillComparing();
                await sleep(POLL_MS);
            }
        } catch (e) {
            if (!isMissingTable(e)) throw e;
            // Migration not applied here yet: ask the model directly, as before.
            if (log) log.warn('[invoice-description-answers] table missing; asking the model directly');
            return judge(needed);
        }
    };
}

module.exports = { storedJudge, StillComparing, keyOf, VERSION, STALE_MS };
