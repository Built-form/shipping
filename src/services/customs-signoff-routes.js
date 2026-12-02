'use strict';

// /api/v1/customs-signoffs — the customs checklist on a booked container.
//
// Someone goes through every document on CHECKLIST (every paper ShipLine
// receives or uses for a container) and types their name to say they have
// checked them all. Until a container has a live sign-off, ShipLine shows a
// customs-officer icon on its card. Reopening soft-deletes the sign-off and
// the icon returns.
//
// Each item is signed as 'checked', or — for a paper that is not on file —
// as 'not_needed' with a reason. ShipLine decides which rows have no file
// (it holds the Files index); this route insists on the reason. Signing
// while an AI check shows ISSUES or CHECK needs a note (issues_note).
//
// Ticks are saved before signing (container_customs_signoff_progress), so a
// check can be done over several visits. The list says, for each sign-off,
// whether papers arrived after it (changedSince): the card then says so.
//
// Not the AI customs-ENTRY check (/api/v1/shipments/:id/customs-checks,
// /api/v1/customs-checks/:id): this is a person's sign-off over all papers.
//
// Rows are kept under the container number, so a rename moves them
// (shipment-rename.js PAPER_TABLES).
//
// Registered from orders.js; authed through the greedy /api/v1/{proxy+} route.

const P = require('./packing-list-check');

// The documents on the checklist, in the order they are shown. The labels are
// copied onto each sign-off, so editing this list never rewrites an old one;
// a new item only applies to sign-offs made after it. ShipLine maps each key
// to the Files page's types for its quick links (customsSignoffDocs.ts).
const CHECKLIST = [
    { key: 'purchase_order', label: 'Purchase order(s)' },
    { key: 'proforma_invoice', label: 'Proforma invoice / signed PI' },
    { key: 'commercial_invoice', label: 'Commercial (supplier) invoice(s)' },
    { key: 'packing_list', label: 'Packing list(s)' },
    { key: 'qc_report', label: 'QC report(s)' },
    { key: 'container_photos', label: 'Container photos' },
    { key: 'bill_of_lading', label: 'Bill of lading' },
    { key: 'telex_release', label: 'Telex release' },
    { key: 'customs_draft', label: 'Draft customs entry' },
    { key: 'customs_entry', label: 'Customs entry' },
    { key: 'clearance_sheet', label: 'Clearance sheet' },
    { key: 'forwarder_invoice', label: 'Forwarder invoice' },
];
const KEYS = new Set(CHECKLIST.map(i => i.key));
const STATES = new Set(['checked', 'not_needed']);
const REASON_MIN = 3;
const NOTE_MIN = 5;
const SNAPSHOT_MAX_BYTES = 60000;
// A paper filed in the same moment as the sign-off is not "after" it.
const CHANGED_GRACE_MS = 5000;

const iso = v => v?.toISOString?.() ?? v ?? null;
const clip = (v, n) => (typeof v === 'string' && v.trim() ? v.trim().slice(0, n) : null);
const fold = v => String(v ?? '').trim().toUpperCase();
const ms = v => { const t = v instanceof Date ? v.getTime() : new Date(v).getTime(); return Number.isFinite(t) ? t : null; };

function parseJson(v, fallback) {
    if (v == null) return fallback;
    if (typeof v !== 'string') return v;
    try { return JSON.parse(v); } catch { return fallback; }
}
const parseItems = v => { const a = parseJson(v, []); return Array.isArray(a) ? a : []; };
const parseObject = v => { const o = parseJson(v, null); return o && typeof o === 'object' && !Array.isArray(o) ? o : null; };

// An item as stored: an old row has no state and reads as checked.
const itemToJson = i => ({
    key: String(i?.key ?? ''), label: String(i?.label ?? i?.key ?? ''),
    state: i?.state === 'not_needed' ? 'not_needed' : 'checked',
    reason: i?.state === 'not_needed' ? (i.reason || null) : null,
});

const signoffToJson = (r, { full = false } = {}) => ({
    id: r.id,
    containerNumber: r.container_number,
    items: parseItems(r.items).map(itemToJson),
    checkedByName: r.checked_by_name,
    checkedByEmail: r.checked_by_email || null,
    issuesNote: r.issues_note || null,
    createdAt: iso(r.created_at),
    // The list leaves the snapshot out: only the pop-up compares it.
    ...(full ? { snapshot: parseObject(r.snapshot) } : {}),
});

// { key: { state, reason } } for known keys only; a not_needed keeps its
// (possibly unfinished) reason so typing is never lost.
function cleanProgress(raw) {
    const out = {};
    if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return out;
    for (const [key, v] of Object.entries(raw)) {
        if (!KEYS.has(key) || !v || !STATES.has(v.state)) continue;
        out[key] = v.state === 'not_needed' ? { state: 'not_needed', reason: clip(v.reason, 300) || '' } : { state: 'checked' };
    }
    return out;
}

// What the pop-up saw at sign-off, kept as it was sent but bounded.
function cleanSnapshot(raw) {
    if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return null;
    const strings = (v, n) => (Array.isArray(v) ? v.filter(s => typeof s === 'string').slice(0, n).map(s => s.slice(0, 80)) : []);
    const files = {};
    for (const [key, list] of Object.entries(raw.files && typeof raw.files === 'object' ? raw.files : {})) {
        if (KEYS.has(key)) files[key] = strings(list, 500);
    }
    const names = {};
    for (const [k, v] of Object.entries(raw.names && typeof raw.names === 'object' ? raw.names : {}).slice(0, 2000)) {
        if (typeof v === 'string') names[String(k).slice(0, 80)] = v.slice(0, 120);
    }
    const ai = {};
    for (const [k, v] of Object.entries(raw.ai && typeof raw.ai === 'object' ? raw.ai : {}).slice(0, 20)) {
        if (typeof v === 'string') ai[String(k).slice(0, 40)] = v.slice(0, 20);
    }
    let out = { files, names, ai };
    if (Buffer.byteLength(JSON.stringify(out)) > SNAPSHOT_MAX_BYTES) out = { files, names: {}, ai };
    if (Buffer.byteLength(JSON.stringify(out)) > SNAPSHOT_MAX_BYTES) out = { files: {}, names: {}, ai };
    return out;
}

function registerCustomsSignoffRoutes(app, deps) {
    const { withConnection, recordAudit, auditLogSchemaReady, log } = deps;

    // A booked container's number from what the caller typed, or a failure.
    // Drafts have no customs sign-off.
    async function bookedNumber(conn, typed) {
        const raw = String(typed ?? '').trim();
        if (!raw) return { fail: { status: 400, error: 'containerNumber is required.', code: 'BAD_FIELD' } };
        const r = await P.resolveContainer(conn, { containerNumber: raw });
        if (!r || r.ambiguous || r.container.kind !== 'booked') {
            return { fail: { status: 404, code: 'CONTAINER_NOT_FOUND', error: `No booked container matches ${raw}.` } };
        }
        return { containerNumber: r.container.containerNumber };
    }

    const liveSignoff = async (conn, containerNumber) => {
        const [rows] = await conn.query(
            `SELECT * FROM container_customs_signoffs
              WHERE container_kind = 'booked' AND container_number = ? AND deleted_at IS NULL
              ORDER BY id DESC LIMIT 1`,
            [containerNumber]
        );
        return rows[0] || null;
    };

    const progressRow = async (conn, containerNumber) => {
        const [rows] = await conn.query(
            `SELECT * FROM container_customs_signoff_progress
              WHERE container_kind = 'booked' AND container_number = ?
              ORDER BY id DESC LIMIT 1`,
            [containerNumber]
        );
        return rows[0] || null;
    };

    // The newest paper of each kind per container, for the sign-offs given:
    // Map<FOLDED container number, { <kind words>: ms }>. Each source is read
    // by its own plain query and joined here (text from different tables is
    // never compared in SQL: collations). Fail-soft: a source that cannot be
    // read is left out, and says nothing changed.
    async function latestPapers(conn, containerNumbers) {
        const out = new Map();
        const refs = [...new Set(containerNumbers.map(n => String(n ?? '').trim()).filter(Boolean))];
        if (!refs.length) return out;
        const note = (ref, kind, at) => {
            const t = ms(at);
            if (t == null) return;
            const k = fold(ref);
            const m = out.get(k) || out.set(k, {}).get(k);
            if (!(m[kind] >= t)) m[kind] = t;
        };
        const soft = async (label, fn) => {
            try { await fn(); } catch (e) { log.warn?.(`[customs-signoffs] changed-since: ${label} not read`, e.code || e.message); }
        };

        let refOf = new Map();
        await soft('shipments', async () => {
            const [ships] = await conn.query(`SELECT id, reference FROM shipments WHERE reference IN (?)`, [refs]);
            refOf = new Map(ships.map(s => [Number(s.id), s.reference]));
        });
        const ids = [...refOf.keys()];
        const byShipment = [
            ['shipment_payment_documents', 'invoice or payment paper', 'deleted_at IS NULL'],
            ['shipment_telex_releases', 'telex release', 'deleted_at IS NULL'],
            ['shipment_forwarder_documents', 'forwarder document', 'deleted_at IS NULL'],
            ['customs_entry_checks', 'customs-entry check', '1 = 1'],
        ];
        for (const [table, kind, live] of ids.length ? byShipment : []) {
            await soft(table, async () => {
                const [rows] = await conn.query(
                    `SELECT shipment_id AS k, MAX(created_at) AS at FROM ${table}
                      WHERE ${live} AND shipment_id IN (?) GROUP BY shipment_id`, [ids]);
                for (const r of rows) note(refOf.get(Number(r.k)), kind, r.at);
            });
        }
        for (const [table, kind] of [['packing_lists', 'packing list'], ['container_photos', 'photo']]) {
            await soft(table, async () => {
                const [rows] = await conn.query(
                    `SELECT container_number AS k, MAX(created_at) AS at FROM ${table}
                      WHERE container_kind = 'booked' AND deleted_at IS NULL AND container_number IN (?)
                      GROUP BY container_number`, [refs]);
                for (const r of rows) note(r.k, kind, r.at);
            });
        }
        await soft('order_qc_reports', async () => {
            const [rows] = await conn.query(
                `SELECT TRIM(o.container_number) AS k, MAX(q.created_at) AS at
                   FROM order_qc_reports q JOIN orders o ON o.id = q.order_id
                  WHERE o.deleted_at IS NULL AND TRIM(o.container_number) IN (?)
                  GROUP BY TRIM(o.container_number)`, [refs]);
            for (const r of rows) note(r.k, 'QC report', r.at);
        });
        return out;
    }

    // { at, kinds } when papers arrived after the sign-off, else null.
    function changedSince(row, papers) {
        const signed = ms(row.created_at);
        const seen = papers.get(fold(row.container_number));
        if (signed == null || !seen) return null;
        const after = Object.entries(seen).filter(([, t]) => t > signed + CHANGED_GRACE_MS);
        if (!after.length) return null;
        return { at: new Date(Math.max(...after.map(([, t]) => t))).toISOString(), kinds: after.map(([k]) => k).sort() };
    }

    const sendFail = (res, f) => res.status(f.status).json({ error: f.error, code: f.code, ...(f.payload || {}) });

    // GET /api/v1/customs-signoffs                      → every live sign-off, and every
    //                                                     check in progress (the board)
    // GET /api/v1/customs-signoffs?containerNumber=314  → that container's sign-off (or
    //                                                     null), saved ticks and history
    // Both carry the checklist, so the pop-up needs no second request.
    app.get('/api/v1/customs-signoffs', async (req, res) => {
        try {
            const typed = req.query.containerNumber;
            if (typed != null && String(typed).trim()) {
                const out = await withConnection(async (conn) => {
                    const b = await bookedNumber(conn, typed);
                    if (b.fail) return b;
                    const [all] = await conn.query(
                        `SELECT * FROM container_customs_signoffs
                          WHERE container_kind = 'booked' AND container_number = ? ORDER BY id DESC`,
                        [b.containerNumber]
                    );
                    const live = all.find(r => r.deleted_at == null) || null;
                    const papers = live ? await latestPapers(conn, [b.containerNumber]) : new Map();
                    return { containerNumber: b.containerNumber, all, live, papers, progress: live ? null : await progressRow(conn, b.containerNumber) };
                });
                if (out.fail) return sendFail(res, out.fail);
                return res.json({
                    checklist: CHECKLIST,
                    containerNumber: out.containerNumber,
                    signoff: out.live ? { ...signoffToJson(out.live, { full: true }), changedSince: changedSince(out.live, out.papers) } : null,
                    progress: out.progress ? {
                        items: cleanProgress(parseObject(out.progress.items)),
                        updatedByEmail: out.progress.updated_by_email || null,
                        updatedAt: iso(out.progress.updated_at || out.progress.created_at),
                    } : null,
                    history: out.all.map(r => ({
                        id: r.id, checkedByName: r.checked_by_name, checkedByEmail: r.checked_by_email || null, createdAt: iso(r.created_at),
                        issuesNote: r.issues_note || null,
                        reopenedAt: iso(r.deleted_at), reopenedByEmail: r.deleted_by_email || null,
                    })),
                });
            }
            const out = await withConnection(async (conn) => {
                const [rows] = await conn.query(
                    `SELECT * FROM container_customs_signoffs
                      WHERE container_kind = 'booked' AND deleted_at IS NULL
                      ORDER BY id`
                );
                const [progress] = await conn.query(
                    `SELECT container_number, items FROM container_customs_signoff_progress
                      WHERE container_kind = 'booked' ORDER BY id`
                );
                return { rows, progress, papers: await latestPapers(conn, rows.map(r => r.container_number)) };
            });
            const signed = new Set(out.rows.map(r => fold(r.container_number)));
            const ticked = new Map();   // the newest row per container wins
            for (const p of out.progress) {
                if (signed.has(fold(p.container_number))) continue;
                const items = cleanProgress(parseObject(p.items));
                const done = Object.values(items).filter(i => i.state === 'checked' || (i.reason || '').trim().length >= REASON_MIN).length;
                ticked.set(fold(p.container_number), { containerNumber: p.container_number, ticked: done });
            }
            res.json({
                checklist: CHECKLIST,
                data: out.rows.map(r => ({ ...signoffToJson(r), changedSince: changedSince(r, out.papers) })),
                progress: [...ticked.values()].filter(p => p.ticked > 0),
            });
        } catch (error) {
            log.error('[GET /customs-signoffs]', error);
            res.status(500).json({ error: 'An internal error occurred.' });
        }
    });

    // PUT /api/v1/customs-signoffs/progress  Body: { containerNumber, items: { key: { state, reason } } }
    // Saves the ticks so far (no sign-off yet). An empty `items` clears them.
    app.put('/api/v1/customs-signoffs/progress', async (req, res) => {
        try {
            const b = req.body || {};
            const items = cleanProgress(b.items);
            const out = await withConnection(async (conn) => {
                const c = await bookedNumber(conn, b.containerNumber);
                if (c.fail) return c;
                if (await liveSignoff(conn, c.containerNumber)) {
                    return { fail: { status: 409, code: 'ALREADY_SIGNED_OFF', error: `Container ${c.containerNumber} is already signed off.` } };
                }
                const row = await progressRow(conn, c.containerNumber);
                if (!Object.keys(items).length) {
                    if (row) await conn.query(`DELETE FROM container_customs_signoff_progress WHERE container_kind = 'booked' AND container_number = ?`, [c.containerNumber]);
                } else if (row) {
                    await conn.query(`UPDATE container_customs_signoff_progress SET items = ?, updated_by_email = ? WHERE id = ?`,
                        [JSON.stringify(items), req.userEmail || null, row.id]);
                } else {
                    await conn.query(
                        `INSERT INTO container_customs_signoff_progress (container_kind, container_number, items, updated_by_email)
                         VALUES ('booked', ?, ?, ?)`,
                        [c.containerNumber, JSON.stringify(items), req.userEmail || null]);
                }
                return { containerNumber: c.containerNumber };
            });
            if (out.fail) return sendFail(res, out.fail);
            res.json({ containerNumber: out.containerNumber, items });
        } catch (error) {
            log.error('[PUT /customs-signoffs/progress]', error);
            res.status(500).json({ error: 'An internal error occurred.' });
        }
    });

    // POST /api/v1/customs-signoffs
    // Body: { containerNumber, checkedByName,
    //         items: [{ key, state: 'checked' | 'not_needed', reason? }…]   (a bare key = checked),
    //         issuesNote?, snapshot?: { files, names, ai } }
    // Every item on the checklist must be answered, a not_needed with a reason,
    // and a name typed. A snapshot whose AI checks show 'bad' or 'warn' needs issuesNote.
    app.post('/api/v1/customs-signoffs', async (req, res) => {
        try {
            await auditLogSchemaReady;
            const b = req.body || {};
            const name = clip(b.checkedByName, 100);
            if (!name) return res.status(400).json({ error: 'Type your name to sign off.', code: 'NAME_REQUIRED' });

            const sent = new Map();
            for (const raw of Array.isArray(b.items) ? b.items : []) {
                const i = typeof raw === 'string' ? { key: raw, state: 'checked' } : raw;
                if (i && KEYS.has(i.key) && STATES.has(i.state ?? 'checked')) sent.set(i.key, { state: i.state ?? 'checked', reason: clip(i.reason, 300) });
            }
            const missing = CHECKLIST.filter(i => !sent.has(i.key));
            if (missing.length) {
                return res.status(400).json({
                    error: `Every document must be ticked. Not ticked: ${missing.map(i => i.label).join(', ')}.`,
                    code: 'NOT_ALL_TICKED', missing: missing.map(i => i.key),
                });
            }
            const noReason = CHECKLIST.filter(i => sent.get(i.key).state === 'not_needed' && (sent.get(i.key).reason || '').length < REASON_MIN);
            if (noReason.length) {
                return res.status(400).json({
                    error: `Say why these are not needed: ${noReason.map(i => i.label).join(', ')}.`,
                    code: 'REASON_REQUIRED', missing: noReason.map(i => i.key),
                });
            }
            const snapshot = cleanSnapshot(b.snapshot);
            const issuesNote = clip(b.issuesNote, 2000);
            const open = snapshot ? Object.entries(snapshot.ai).filter(([, tone]) => tone === 'bad' || tone === 'warn').map(([k]) => k) : [];
            if (open.length && (issuesNote || '').length < NOTE_MIN) {
                return res.status(400).json({
                    error: 'An AI check still shows issues: add a note saying why it is fine to sign.',
                    code: 'NOTE_REQUIRED', open,
                });
            }

            const out = await withConnection(async (conn) => {
                const c = await bookedNumber(conn, b.containerNumber);
                if (c.fail) return c;
                const existing = await liveSignoff(conn, c.containerNumber);
                if (existing) {
                    return { fail: { status: 409, code: 'ALREADY_SIGNED_OFF',
                        error: `Container ${c.containerNumber} was already signed off by ${existing.checked_by_name}.` } };
                }
                const items = CHECKLIST.map(i => {
                    const s = sent.get(i.key);
                    return { key: i.key, label: i.label, state: s.state, ...(s.state === 'not_needed' ? { reason: s.reason } : {}) };
                });
                const [ins] = await conn.query(
                    `INSERT INTO container_customs_signoffs
                        (container_kind, container_number, items, checked_by_name, checked_by_email, issues_note, snapshot)
                     VALUES ('booked', ?, ?, ?, ?, ?, ?)`,
                    [c.containerNumber, JSON.stringify(items), name, req.userEmail || null, issuesNote, snapshot ? JSON.stringify(snapshot) : null]
                );
                await conn.query(`DELETE FROM container_customs_signoff_progress WHERE container_kind = 'booked' AND container_number = ?`, [c.containerNumber]);
                await recordAudit(conn, {
                    entityType: 'container_customs_signoff', entityId: ins.insertId, action: 'create', before: null,
                    after: {
                        containerNumber: c.containerNumber, checkedByName: name, issuesNote,
                        checked: items.filter(i => i.state === 'checked').map(i => i.key),
                        notNeeded: items.filter(i => i.state === 'not_needed').map(i => ({ key: i.key, reason: i.reason })),
                        openAiChecks: open,
                    },
                    userEmail: req.userEmail,
                });
                const [rows] = await conn.query(`SELECT * FROM container_customs_signoffs WHERE id = ?`, [ins.insertId]);
                return { row: rows[0] };
            });
            if (out.fail) return sendFail(res, out.fail);
            res.status(201).json({ signoff: { ...signoffToJson(out.row, { full: true }), changedSince: null } });
        } catch (error) {
            log.error('[POST /customs-signoffs]', error);
            res.status(500).json({ error: 'An internal error occurred.' });
        }
    });

    // DELETE /api/v1/customs-signoffs/:id — reopen: the sign-off is soft-deleted
    // and the icon shows on the container's card again. It stays in the history.
    app.delete('/api/v1/customs-signoffs/:id(\\d+)', async (req, res) => {
        try {
            await auditLogSchemaReady;
            const id = Number(req.params.id);
            const ok = await withConnection(async (conn) => {
                const [rows] = await conn.query(`SELECT * FROM container_customs_signoffs WHERE id = ? AND deleted_at IS NULL`, [id]);
                if (!rows.length) return false;
                await conn.query(`UPDATE container_customs_signoffs SET deleted_at = NOW(), deleted_by_email = ? WHERE id = ?`, [req.userEmail || null, id]);
                await recordAudit(conn, {
                    entityType: 'container_customs_signoff', entityId: id, action: 'delete',
                    before: { containerNumber: rows[0].container_number, checkedByName: rows[0].checked_by_name }, after: null,
                    userEmail: req.userEmail,
                });
                return true;
            });
            if (!ok) return res.status(404).json({ error: `Customs sign-off ${id} not found.`, code: 'NOT_FOUND' });
            res.status(204).end();
        } catch (error) {
            log.error('[DELETE /customs-signoffs/:id]', error);
            res.status(500).json({ error: 'An internal error occurred.' });
        }
    });
}

module.exports = { registerCustomsSignoffRoutes, CHECKLIST };
