'use strict';

// /api/v1/customs-signoffs — the customs checklist on a booked container.
//
// Someone ticks every document on CHECKLIST (every paper ShipLine receives or
// uses for a container) and types their name to say they have checked them
// all. Until a container has a live sign-off, ShipLine shows a customs-officer
// icon on its card. Reopening soft-deletes the sign-off and the icon returns.
//
// Not the AI customs-ENTRY check (/api/v1/shipments/:id/customs-checks,
// /api/v1/customs-checks/:id): this is a person's sign-off over all papers.
//
// Rows are kept under the container number (container_customs_signoffs), so a
// rename moves them (shipment-rename.js PAPER_TABLES).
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

const iso = v => v?.toISOString?.() ?? v ?? null;
const clip = (v, n) => (typeof v === 'string' && v.trim() ? v.trim().slice(0, n) : null);

function parseItems(v) {
    if (Array.isArray(v)) return v;
    try { const a = JSON.parse(v); return Array.isArray(a) ? a : []; } catch { return []; }
}

const signoffToJson = r => ({
    id: r.id,
    containerNumber: r.container_number,
    items: parseItems(r.items),
    checkedByName: r.checked_by_name,
    checkedByEmail: r.checked_by_email || null,
    createdAt: iso(r.created_at),
});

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

    const sendFail = (res, f) => res.status(f.status).json({ error: f.error, code: f.code });

    // GET /api/v1/customs-signoffs                      → every live sign-off (the board)
    // GET /api/v1/customs-signoffs?containerNumber=314  → that container's, or null
    // Both carry the checklist, so the pop-up needs no second request.
    app.get('/api/v1/customs-signoffs', async (req, res) => {
        try {
            const typed = req.query.containerNumber;
            if (typed != null && String(typed).trim()) {
                const out = await withConnection(async (conn) => {
                    const b = await bookedNumber(conn, typed);
                    if (b.fail) return b;
                    return { containerNumber: b.containerNumber, row: await liveSignoff(conn, b.containerNumber) };
                });
                if (out.fail) return sendFail(res, out.fail);
                return res.json({ checklist: CHECKLIST, containerNumber: out.containerNumber, signoff: out.row ? signoffToJson(out.row) : null });
            }
            const rows = await withConnection(async (conn) => {
                const [r] = await conn.query(
                    `SELECT * FROM container_customs_signoffs
                      WHERE container_kind = 'booked' AND deleted_at IS NULL
                      ORDER BY id`
                );
                return r;
            });
            res.json({ checklist: CHECKLIST, data: rows.map(signoffToJson) });
        } catch (error) {
            log.error('[GET /customs-signoffs]', error);
            res.status(500).json({ error: 'An internal error occurred.' });
        }
    });

    // POST /api/v1/customs-signoffs  Body: { containerNumber, items: [key…], checkedByName }
    // Every item on the checklist must be ticked, and a name typed.
    app.post('/api/v1/customs-signoffs', async (req, res) => {
        try {
            await auditLogSchemaReady;
            const b = req.body || {};
            const name = clip(b.checkedByName, 100);
            if (!name) return res.status(400).json({ error: 'Type your name to sign off.', code: 'NAME_REQUIRED' });
            const ticked = new Set(Array.isArray(b.items) ? b.items.map(String) : []);
            const missing = CHECKLIST.filter(i => !ticked.has(i.key));
            if (missing.length) {
                return res.status(400).json({
                    error: `Every document must be ticked. Not ticked: ${missing.map(i => i.label).join(', ')}.`,
                    code: 'NOT_ALL_TICKED', missing: missing.map(i => i.key),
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
                const items = CHECKLIST.map(i => ({ key: i.key, label: i.label }));
                const [ins] = await conn.query(
                    `INSERT INTO container_customs_signoffs
                        (container_kind, container_number, items, checked_by_name, checked_by_email)
                     VALUES ('booked', ?, ?, ?, ?)`,
                    [c.containerNumber, JSON.stringify(items), name, req.userEmail || null]
                );
                await recordAudit(conn, {
                    entityType: 'container_customs_signoff', entityId: ins.insertId, action: 'create', before: null,
                    after: { containerNumber: c.containerNumber, checkedByName: name, items: items.map(i => i.key) },
                    userEmail: req.userEmail,
                });
                const [rows] = await conn.query(`SELECT * FROM container_customs_signoffs WHERE id = ?`, [ins.insertId]);
                return { row: rows[0] };
            });
            if (out.fail) return sendFail(res, out.fail);
            res.status(201).json({ signoff: signoffToJson(out.row) });
        } catch (error) {
            log.error('[POST /customs-signoffs]', error);
            res.status(500).json({ error: 'An internal error occurred.' });
        }
    });

    // DELETE /api/v1/customs-signoffs/:id — reopen: the sign-off is soft-deleted
    // and the icon shows on the container's card again.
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
