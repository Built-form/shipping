'use strict';

// Packing-list rows with no code of ours, matched to our lines by description
// (user, 2026-12-02: "packing lists without jfcodes? can we not try to match
// them based on description?").
//
// The comparison (packing-list-check.js compareDocuments) places a row with no
// code of ours by its PO, its quantity, then its carton count, each only when
// exactly one line fits. What is left after that — two rows of the same
// cartons and quantity (Ningbo Likesgreen's two putties), a supplier counting
// in pieces where we count boxes, a row naming its goods only in words — is put
// to the model ONCE, when the list is read: these rows, these lines with
// nothing packed, which row is which line. Only answers it is sure of, one row
// to one line, whose carton counts agree within 10% when both are known, are
// kept. They are stored on the list's own rows (`matchedJfCode`,
// `matchedReason` in extract_json), so a check recomputed later places the row
// without asking again, and always after every other way: a row the PO,
// quantity or cartons already place keeps that place. Each such line says
// "matched … by description (reason)" for someone to check.
//
// questionOf / promptOf / acceptPairs / applyPairs are pure; askModel calls
// Gemini (the packing-list reader's own model and tier).

const { GoogleGenAI } = require('@google/genai');
const log = require('../lib/logger');
const { withGeminiRetry } = require('./supplier-email-check');

const MODEL = process.env.PACKING_MATCH_GEMINI_MODEL || process.env.PACKING_LIST_GEMINI_MODEL || 'gemini-3.8-flash';
const TIER = process.env.PACKING_LIST_GEMINI_TIER === undefined ? 'priority' : process.env.PACKING_LIST_GEMINI_TIER.trim();
/** Carton counts further apart than this (a share of ours) are other goods, however sure the model is. */
const CARTON_TOLERANCE = 0.1;

const SYSTEM_INSTRUCTION = `You match rows of a supplier's PACKING LIST to a UK medical-supplies importer's own product lines. The rows print no product code of the importer's, only the supplier's description (sometimes the supplier's own code), quantity and cartons.

You are given the rows still unmatched, each with a key, and the importer's lines still unmatched, each with its JF code and product name. Return one entry per row you can match: { row: the row's key, jfCode: the line's JF code, sure, reason }.

- Match on what the goods ARE: product type, size (1ML vs 3ML, Medium vs Large, 30 vs 45 cm), colour, pack size, variant. Two rows differing only in size or colour are different lines.
- sure: true only when the description clearly names that line's product and no other line fits as well. When in doubt, sure: false. A wrong match is worse than none.
- Quantities may be counted differently (pieces on the list, boxes on our line): do not rely on them. Cartons usually agree.
- Never match one row to two lines. Two rows may be one line when they are the same product (the same description, often on two POs): then name that line for both.
- reason: a few words saying what decided it ("Blue 57g", "Extra Large, box of 50").
- Leave out rows you cannot match.`;

const RESPONSE_SCHEMA = {
    type: 'object',
    additionalProperties: false,
    properties: {
        pairs: {
            type: 'array',
            items: {
                type: 'object',
                additionalProperties: false,
                properties: {
                    row: { type: 'string' },
                    jfCode: { type: 'string' },
                    sure: { type: 'boolean' },
                    reason: { type: 'string' },
                },
                required: ['row', 'jfCode', 'sure', 'reason'],
            },
        },
    },
    required: ['pairs'],
};

const codeKey = s => String(s ?? '').toUpperCase().replace(/[\s\-_.]/g, '');

/**
 * What to ask about one packing list: its rows the comparison left unplaced
 * with no code of ours, and the lines of the comparison left with nothing
 * packed (one per product: a product on two POs is one line, as the comparison
 * places it). Null when there is nothing on either side.
 */
function questionOf(comparison, packingListId) {
    const all = (comparison && comparison.lines) || [];
    const rows = all
        .filter(l => l.status === 'unexpected' && l.noCodeOfOurs)
        .flatMap(l => (l.packed && l.packed.rows) || [])
        .filter(r => r.packingListId === packingListId)
        .map(r => ({
            key: `${packingListId}:${r.index}`, description: r.description || null, printedCode: r.jfCode || null,
            poNumber: r.poNumber || null, quantity: r.quantity ?? null, unit: r.unit || null, cartons: r.cartons ?? null,
        }));
    const byJf = new Map();
    for (const l of all.filter(x => x.status === 'missing' && x.jfCode)) {
        const k = codeKey(l.jfCode);
        const orders = (l.expected && l.expected.orders) || [];
        const cartons = orders.length && orders.every(o => o.cartons != null) ? orders.reduce((s, o) => s + Number(o.cartons), 0) : null;
        const have = byJf.get(k);
        if (!have) {
            byJf.set(k, { jfCode: l.jfCode, productName: l.productName || null, poNumbers: [...(l.poNumbers || [])], quantity: (l.expected && l.expected.quantity) || 0, cartons });
            continue;
        }
        have.poNumbers.push(...(l.poNumbers || []));
        have.quantity += (l.expected && l.expected.quantity) || 0;
        have.cartons = have.cartons === null || cartons === null ? null : have.cartons + cartons;
    }
    const lines = [...byJf.values()];
    return rows.length && lines.length ? { rows, lines } : null;
}

/** The question as text for the model. */
function promptOf(q) {
    const rows = q.rows.map(r => `- row ${r.key}: "${r.description ?? ''}"${r.printedCode ? ` (their code ${r.printedCode})` : ''}; ${r.quantity ?? '?'} ${r.unit ?? ''} in ${r.cartons ?? '?'} cartons${r.poNumber ? `; PO ${r.poNumber}` : ''}`);
    const lines = q.lines.map(l => `- ${l.jfCode}: "${l.productName ?? ''}"; ${l.quantity} units${l.cartons != null ? ` in ${l.cartons} cartons` : ''}; PO ${l.poNumbers.join(', ') || '-'}`);
    return `Packing-list rows still unmatched:\n${rows.join('\n')}\n\nOur lines still unmatched:\n${lines.join('\n')}`;
}

/**
 * The model's answer, kept only where it is sure and both row and line are real, each row on one
 * line only. A line may take one row, or several whose cartons add up to it (a product on two POs
 * packed as two rows: Guilin Yoho 150 + 150 for our 300); the cartons must agree within 10% when
 * both are known, except when one row and one line are all that was asked: then nothing is chosen
 * between, and a difference shows on the line instead (Delife: 44 cartons for our 38).
 */
function acceptPairs(q, pairs) {
    if (!q || !Array.isArray(pairs)) return [];
    const rowAt = new Map(q.rows.map(r => [r.key, r]));
    const lineAt = new Map(q.lines.map(l => [codeKey(l.jfCode), l]));
    const sure = pairs.filter(p => p && typeof p === 'object' && p.sure === true && typeof p.row === 'string' && rowAt.has(p.row) && lineAt.has(codeKey(p.jfCode)));
    const perRow = sure.reduce((m, p) => m.set(p.row, (m.get(p.row) || 0) + 1), new Map());
    const byLine = new Map();
    for (const p of sure.filter(x => perRow.get(x.row) === 1)) {
        const k = codeKey(p.jfCode);
        if (!byLine.has(k)) byLine.set(k, []);
        byLine.get(k).push(p);
    }
    const onlyChoice = q.rows.length === 1 && q.lines.length === 1;
    const near = (theirs, ours) => Math.abs(theirs - ours) / ours <= CARTON_TOLERANCE;
    const kept = [];
    for (const [k, its] of byLine) {
        const ours = Number(lineAt.get(k).cartons);
        const theirs = its.map(p => Number(rowAt.get(p.row).cartons));
        if (its.length > 1) {
            if (!(ours > 0) || !theirs.every(n => n > 0) || !near(theirs.reduce((a, n) => a + n, 0), ours)) continue;
        } else if (!onlyChoice && theirs[0] > 0 && ours > 0 && !near(theirs[0], ours)) {
            continue;
        }
        kept.push(...its);
    }
    const order = new Map(q.rows.map((r, i) => [r.key, i]));
    return kept
        .sort((a, b) => order.get(a.row) - order.get(b.row))
        .map(p => ({ row: p.row, jfCode: lineAt.get(codeKey(p.jfCode)).jfCode, reason: String(p.reason || '').slice(0, 120) }));
}

/** Store kept answers on the list's own rows (replacing any earlier ones). Mutates `extracted`. */
function applyPairs(extracted, packingListId, pairs) {
    const lines = (extracted && extracted.lines) || [];
    for (const l of lines) { delete l.matchedJfCode; delete l.matchedReason; }
    for (const p of pairs || []) {
        const [id, index] = String(p.row).split(':').map(Number);
        if (id !== packingListId || !lines[index]) continue;
        lines[index].matchedJfCode = p.jfCode;
        lines[index].matchedReason = p.reason || null;
    }
    return extracted;
}

/** Ask the model. Throws on a failed call; the caller decides what a failure costs. */
async function askModel(q, { model = MODEL } = {}) {
    const ai = new GoogleGenAI({ apiKey: process.env.GEMINI_API_KEY });
    const startedAt = Date.now();
    const response = await withGeminiRetry(`packing-match(${model})`, () => ai.models.generateContent({
        model,
        contents: [{ text: promptOf(q) }],
        config: {
            temperature: 0, maxOutputTokens: 8192, systemInstruction: SYSTEM_INSTRUCTION,
            responseMimeType: 'application/json', responseSchema: RESPONSE_SCHEMA,
            ...(TIER ? { serviceTier: TIER } : {}),
        },
    }), 3);
    const text = typeof response.text === 'function' ? response.text() : response.text;
    const parsed = JSON.parse(String(text || '{}'));
    log.info('[packing-description-match] asked', { model, ms: Date.now() - startedAt, rows: q.rows.length, lines: q.lines.length, pairs: (parsed.pairs || []).length });
    return { pairs: parsed.pairs || [], model };
}

/**
 * Match one packing list's leftover rows by description and store the kept
 * answers on `extracted`. Never throws: no key, nothing to ask or a failed
 * call leaves the list as the comparison placed it. Returns the kept pairs.
 */
async function matchByDescription(comparison, packingListId, extracted, { ask = askModel } = {}) {
    const q = questionOf(comparison, packingListId);
    if (!q) return [];
    if (ask === askModel && !process.env.GEMINI_API_KEY) return [];
    try {
        const { pairs } = await ask(q);
        const kept = acceptPairs(q, pairs);
        applyPairs(extracted, packingListId, kept);
        return kept;
    } catch (e) {
        log.warn('[packing-description-match] not matched', { packingListId, error: e.message });
        return [];
    }
}

module.exports = { SYSTEM_INSTRUCTION, RESPONSE_SCHEMA, CARTON_TOLERANCE, questionOf, promptOf, acceptPairs, applyPairs, askModel, matchByDescription };
