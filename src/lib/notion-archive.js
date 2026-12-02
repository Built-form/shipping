'use strict';

// The Notion archive (docs/notion-archive.md): the containers and papers our
// team kept in the Notion database "Import (Container)" before ShipLine held
// them, copied here ONCE by tools/import-notion-archive.js and shown on the
// Files page under "Notion archive".
//
// It is apart from everything else on purpose. Its two tables are written by
// that tool only and read by src/services/notion-archive-routes.js only: no
// order, container, payment or portal reads them, and no row goes into a live
// document table. An archive container is not a shipment, even when ShipLine
// has a container of the same number.
//
// Pure: no DB, no AWS, no network.

const ISO = "'%Y-%m-%dT%H:%i:%sZ'";
const PDF = 'application/pdf';
const BINARY = 'application/octet-stream';
const KEY_PREFIX = 'notion-archive';

// Every `type` an archive file can have. ShipLine has a label for each, and a
// test there that reads this list (src/components/files/fileTypes.test.ts).
// Five are types the live list has too, so the page's Type filter finds both.
const FILE_TYPES = Object.freeze([
    'invoice_packing', 'qc_invoice', 'bill_of_lading', 'customs_entry', 'customs_file', 'clearance_sheet',
    'payment_proof', 'forwarder_invoice', 'archive_paper',
]);
// Where the heading says more than the type does, it is sent as the caption.
const CAPTIONED = Object.freeze(['qc_invoice', 'archive_paper']);

const clean = (v) => { const s = String(v ?? '').trim(); return s || null; };
const num = v => (v === null || v === undefined || v === '' ? null : Number(v));

// ── Headings ────────────────────────────────────────────────────────────

// The headings as people typed them over 17 months: plurals, capitals and
// misspellings ("Fowarder Invoice", "QC Carton Inovice") are all in the pages.
const SECTIONS = Object.freeze([
    [/^commercial invoices? (and )?packing lists?$/, 'invoice_packing'],
    [/^proofs? of payments?$/, 'payment_proof'],
    [/^(bols?|bills? of lading)$/, 'bill_of_lading'],
    // A customs_entry once an MRN is read off it (customsRead).
    [/^cds( documents?)?$/, 'customs_file'],
    [/^clearance instructions?$/, 'clearance_sheet'],
    [/^fo?r?wa?r?der invoices?$/, 'forwarder_invoice'],
    [/^qc (cartons?|invoices?|units?)( \w+)?$/, 'qc_invoice'],
]);

/** The type of the files under a Notion heading, or null for one nobody has seen. */
function sectionType(heading) {
    const words = String(heading ?? '').toLowerCase().replace(/&/g, ' and ').replace(/[^a-z0-9]+/g, ' ').trim();
    if (!words) return null;
    const hit = SECTIONS.find(([pattern]) => pattern.test(words));
    return hit ? hit[1] : null;
}

// ── The MRN ─────────────────────────────────────────────────────────────

// 18 characters: the year, GB, 13 letters or digits and a check digit. CDS
// reports print it run together, or in groups of four ("26GB CHOL 0Q3N 3QZA
// R0"), and a PDF's text can lose the space between two groups. So a space is
// allowed between groups of four and nowhere else: allowed anywhere, "25GB OF
// DATA TRANSFER" would be an MRN.
const MRN_SHAPE = /(?<![A-Z0-9])\d{2}GB(?: {0,2}[A-Z0-9]{4}){3} {0,2}[A-Z0-9]\d(?![A-Z0-9])/g;

/** Every different MRN in a document's text, in the order they are met. */
function mrnsIn(text) {
    const upper = String(text ?? '').toUpperCase();
    return [...new Set([...upper.matchAll(MRN_SHAPE)].map(m => m[0].replace(/ /g, '')))];
}

/**
 * What a paper from "CDS Documents" is, by its text: a customs entry with its
 * MRN when exactly one is in it. With none (a letter, a scan, another
 * country's declaration) or several, it stays a customs file with no MRN:
 * nobody is there to say which one is right.
 */
function customsRead(text) {
    const found = mrnsIn(text);
    return found.length === 1 ? { type: 'customs_entry', mrn: found[0], found: 1 } : { type: 'customs_file', mrn: null, found: found.length };
}

// ── A page's blocks ─────────────────────────────────────────────────────

/**
 * The files and notes of one Notion page, from its blocks in the order of the
 * page (a sub-page's blocks in place of the sub-page):
 *   { kind: 'heading', text }
 *   { kind: 'text', text }
 *   { kind: 'file', id, name, created, external }
 * A file takes the heading above it. A line of text that names a kind of paper
 * ("QC Carton Invoice", typed as text under the invoices) is a heading for the
 * files under it, until the next real heading. Any other text is a note.
 */
function planPage(blocks) {
    const files = [];
    const notes = [];
    const skipped = [];
    let section = { label: null, type: null };
    let sub = null;
    for (const b of blocks || []) {
        const text = clean(b.text);
        if (b.kind === 'heading') {
            if (!text) continue;
            section = { label: text, type: sectionType(text) };
            sub = null;
        } else if (b.kind === 'text') {
            if (!text) continue;
            const type = sectionType(text);
            if (type) sub = { label: text, type };
            else notes.push(section.label ? `${section.label}: ${text}` : text);
        } else if (b.kind === 'file') {
            const name = clean(b.name);
            if (b.external) { skipped.push({ blockId: b.id, name, reason: 'kept outside Notion' }); continue; }
            const at = sub || section;
            files.push({
                blockId: b.id,
                type: at.type || 'archive_paper',
                sectionLabel: at.label,
                name: name || `notion-${String(b.id).replace(/-/g, '').slice(0, 8)}`,
                created: clean(b.created),
                position: files.length + 1,
            });
        }
    }
    return { files, notes, skipped };
}

// ── Names and keys ──────────────────────────────────────────────────────

const MAX_KEY_NAME = 120;

/** A name S3, a URL and Windows all take: the ending is kept, the rest cut to fit. */
function safeName(name) {
    const safe = String(name ?? '').replace(/[^A-Za-z0-9._-]+/g, '_').replace(/^\.+/, '') || 'file';
    if (safe.length <= MAX_KEY_NAME) return safe;
    const dot = safe.lastIndexOf('.');
    const ending = dot > 0 && safe.length - dot <= 12 ? safe.slice(dot) : '';
    return safe.slice(0, MAX_KEY_NAME - ending.length) + ending;
}

/** Where a block's file is kept. The same every time, so a second run of the
 *  import writes over its own file and never makes another. */
function s3Key(internalNumber, blockId, name) {
    const block = String(blockId ?? '').toLowerCase().replace(/[^a-z0-9]/g, '');
    return `${KEY_PREFIX}/${Number(internalNumber)}/${block}/${safeName(name)}`;
}
const isArchiveKey = key => /^notion-archive\/\d+\/[a-z0-9]+\/[A-Za-z0-9._-]+$/.test(String(key ?? ''));

const TYPES_BY_ENDING = Object.freeze({
    pdf: PDF,
    xlsx: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
    xls: 'application/vnd.ms-excel',
    docx: 'application/vnd.openxmlformats-officedocument.wordprocessingml.document',
    doc: 'application/msword',
    csv: 'text/csv',
    png: 'image/png',
    jpg: 'image/jpeg',
    jpeg: 'image/jpeg',
});

/**
 * A file's type, by its name. `head`: its first bytes, when they are known. A
 * PDF is shown in the page, so it is one only when it starts as one: a name
 * proves nothing.
 */
function contentTypeOf(name, head = null) {
    const m = /\.([A-Za-z0-9]{1,5})$/.exec(String(name ?? ''));
    const byName = (m && Object.hasOwn(TYPES_BY_ENDING, m[1].toLowerCase()) ? TYPES_BY_ENDING[m[1].toLowerCase()] : null) || BINARY;
    if (!head) return byName;
    const isPdf = Buffer.from(head).subarray(0, 5).toString('latin1') === '%PDF-';
    if (isPdf) return byName === BINARY ? PDF : byName;
    return byName === PDF ? BINARY : byName;
}

/** A Notion row as a container to keep, or null: one with no number of ours
 *  (an empty placeholder row) is not imported. */
function containerOf(row) {
    const number = Number(row && row.internal);
    if (!Number.isSafeInteger(number) || number <= 0) return null;
    const day = /^(\d{4}-\d{2}-\d{2})/.exec(String(row.portDate ?? ''));
    const created = /^(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2}:\d{2})/.exec(String(row.created ?? ''));
    return {
        notionPageId: String(row.pageId),
        internalNumber: number,
        containerNumber: clean(row.container),
        entity: [...(row.entity || [])].map(clean).filter(Boolean).sort().join(', ') || null,
        portDate: day ? day[1] : null,
        notionCreatedAt: created ? `${created[1]} ${created[2]}` : null,
    };
}

// ── What the Files page is sent ─────────────────────────────────────────

const CONTAINERS_SQL = `SELECT id, internal_number, container_number, entity, DATE_FORMAT(port_date, '%Y-%m-%d') AS port_date, notes
    FROM notion_archive_containers ORDER BY internal_number DESC, id`;
const FILE_COLUMNS = `d.id, d.container_id, d.type, d.section_label, d.filename, d.content_type, d.file_size, d.mrn,
    DATE_FORMAT(d.notion_created_at, ${ISO}) AS at_iso`;
const FILES_SQL = `SELECT ${FILE_COLUMNS} FROM notion_archive_files d ORDER BY d.container_id, d.position, d.id`;
/** One file by its id (one \`?\`), with where it is kept. */
const ONE_SQL = 'SELECT d.id, d.filename, d.content_type, d.s3_key FROM notion_archive_files d WHERE d.id = ?';

/**
 * The whole answer of GET /api/v1/files/archive. Each file has the shape of a
 * file of GET /api/v1/files, so the page lists both the same way; its one link
 * is to its archive container (`links.archive`). Built field by field: where a
 * file is kept is never copied in.
 */
function buildArchive({ containers = [], files = [], unavailable = [], now = Date.now() }) {
    const known = new Set(containers.map(c => Number(c.id)));
    return {
        generatedAt: new Date(now).toISOString(),
        archive: containers.map(c => ({
            id: Number(c.id),
            number: num(c.internal_number),
            container: clean(c.container_number),
            entity: clean(c.entity),
            portDate: clean(c.port_date),
            notes: clean(c.notes),
        })),
        files: files.filter(f => known.has(Number(f.container_id))).map((f) => {
            const type = FILE_TYPES.includes(f.type) ? f.type : 'archive_paper';
            return {
                source: 'notion',
                id: Number(f.id),
                type,
                name: clean(f.filename) || `notion-${f.id}`,
                contentType: clean(f.content_type),
                size: num(f.file_size),
                csv: null,
                at: f.at_iso || null,
                by: null,
                from: 'archive',
                version: null,
                current: true,
                state: 'filed',
                mayHaveExpired: false,
                // Read off the document's own text by the import, never typed.
                refs: clean(f.mrn) ? [{ kind: 'mrn', value: clean(f.mrn), read: true }] : [],
                caption: CAPTIONED.includes(type) ? clean(f.section_label) : null,
                widen: false,
                links: { containers: [], pos: [], payments: [], suppliers: [], forwarders: [], archive: [[Number(f.container_id), null]] },
            };
        }),
        unavailable: unavailable.map(u => ({ source: u.source, reason: u.reason })),
    };
}

/** Where a file is kept, for the link route: { key, name, type }, or null when
 *  there is nothing of the archive's to open. */
function targetOf(row) {
    if (!row || !isArchiveKey(row.s3_key)) return null;
    return { key: row.s3_key, name: clean(row.filename) || String(row.s3_key).split('/').pop(), type: clean(row.content_type) };
}

module.exports = {
    FILE_TYPES, KEY_PREFIX, CONTAINERS_SQL, FILES_SQL, ONE_SQL,
    sectionType, mrnsIn, customsRead, planPage, safeName, s3Key, isArchiveKey, contentTypeOf, containerOf, buildArchive, targetOf,
};
