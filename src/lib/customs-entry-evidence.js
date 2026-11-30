'use strict';

// Customs-entry check (2026-11-30): the entry against the container's OTHER
// PAPERS, beside what src/lib/customs-entry-compare.js does against our own
// records. Each paper is the authority for one thing:
//
//   bills of lading      cartons and gross weight
//   commercial invoices  the value of the goods
//   freight invoice      the cost of shipping the entry adds to that value
//
// (Commodity codes and duty have JFPRO, or the clearance instructions sent: that
// check is in the compare file, which has the pairing of items and rows.)
//
// Why it matters: our own records price goods at units × our order price and
// count cartons from our carton specs. An entry that agrees with the supplier's
// invoice and the bill of lading is RIGHT even where our records say otherwise
// (a printing-plate charge on the invoice, a carton of spare packaging), and it
// is then our records that want correcting. So the compare file asks here who
// vouches for what (`vouch`, `chargeFor`) before it calls a figure a difference.
//
// Pure: no database, no model. What it is given (`evidence`) is loaded and, for
// a bill of lading, read by src/services/customs-entry-check.js.

const VALUE = Object.freeze({ abs: 1, rel: 0.001 });
// A bill of lading often prints weights to the kilo.
const KG = Object.freeze({ abs: 1, rel: 0.005 });
const CENTS = 0.05;

const text = v => (typeof v === 'string' || typeof v === 'number' ? String(v).replace(/\s+/g, ' ').trim() : '');
const alnum = v => text(v).toUpperCase().replace(/[^A-Z0-9]/g, '');
const round = (n, dp) => Math.round((n + Number.EPSILON) * 10 ** dp) / 10 ** dp;
const uniq = list => [...new Set(list)];
const within = (a, b, t) => Math.abs(a - b) <= Math.max(t.abs, Math.abs(b) * t.rel) + 1e-9;
const sumOf = (parts, dp) => (parts.length === 0 || parts.some(p => p === null || p === undefined) ? null : round(parts.reduce((a, p) => a + p, 0), dp));
const money = v => Number(v).toLocaleString('en-GB', { minimumFractionDigits: 2, maximumFractionDigits: 2 });

/** A company by its name, whatever its spelling: "Suzhou Sunmed Co.,Ltd." and "SUZHOU SUNMED CO LTD" are one. */
const supplierKey = v => text(v).toLowerCase().replace(/[^a-z0-9]+/g, ' ').replace(/\b(co|ltd|limited|company|inc|corp|corporation)\b/g, ' ').replace(/\s+/g, ' ').trim();
function sameSupplier(a, b) {
    const x = supplierKey(a);
    const y = supplierKey(b);
    return Boolean(x) && Boolean(y) && (x === y || x.includes(y) || y.includes(x));
}

const exactRef = (a, b) => Boolean(alnum(a)) && alnum(a) === alnum(b);
/** One reference inside the other ("PO_00337J 00338J00302J 20260720" as the entry runs it together): only for long ones. */
const looseRef = (a, b) => { const x = alnum(a); const y = alnum(b); return Math.min(x.length, y.length) >= 6 && (x.includes(y) || y.includes(x)); };

/** Whether two copies of one bill of lading print different packages, weight or container. */
function copiesDiffer(a, b) {
    const boxes = x => x.read.containerNumbers.map(alnum).filter(Boolean);
    return a.read.packages !== b.read.packages
        || (a.read.grossKg !== null && b.read.grossKg !== null && !within(a.read.grossKg, b.read.grossKg, KG))
        || (boxes(a).length > 0 && boxes(b).length > 0 && !boxes(a).some(c => boxes(b).includes(c)));
}
/**
 * Each bill of lading once, by its number: the same one is often on file twice,
 * as the supplier's telex release and as the forwarder's copy, and adding both
 * doubles its figures. The copy that counts: one that prints a gross weight,
 * then a telex release, then the newest. One with no number is never taken for
 * a copy of another.
 * → { counted, conflicts }: conflicts are the copies that do not say what the counted one does.
 */
function eachOnce(list) {
    const byNumber = new Map();
    for (const b of list) {
        const number = alnum(b.read.blNumber) || `?${b.id}`;
        if (!byNumber.has(number)) byNumber.set(number, []);
        byNumber.get(number).push(b);
    }
    const standing = b => (b.read.grossKg !== null ? 2 : 0) + (b.source === 'telex' ? 1 : 0);
    const counted = [];
    const conflicts = [];
    for (const copies of byNumber.values()) {
        const kept = copies.reduce((best, b) => (standing(b) >= standing(best) ? b : best));
        counted.push(kept);
        for (const copy of copies) if (copy !== kept && copiesDiffer(kept, copy)) conflicts.push({ kept, copy });
    }
    return { counted, conflicts };
}
const copyText = b => `${b.filename} (${b.source === 'telex' ? 'telex release' : 'forwarder’s copy'}): ${b.read.packages} packages, ${b.read.grossKg ?? '?'} kg${b.read.containerNumbers.length ? `, container ${b.read.containerNumbers.join(', ')}` : ''}`;
const conflictText = ({ kept, copy }) => `Two copies of ${kept.read.blNumber} do not agree. Used here: ${copyText(kept)}. Not used: ${copyText(copy)}.`;

const statusOf = (lines, complete) => (!lines.length ? 'none' : lines.some(l => l.ok === false) ? 'differs' : complete && lines.every(l => l.ok === true) ? 'ok' : 'partial');

/**
 * The entry against the papers.
 *   entry, rows   as normaliseEntry / normaliseOurs give them
 *   groups        the compare file's pairing of items and rows
 *   evidence      { invoices, freight, freightExtras, bols } (see the loader)
 * → { sections: { bol, invoices, freight }, reasons, vouch: { value, quantity }, itemSupplier, chargeFor }
 * A section: { key, title, status: 'ok' | 'differs' | 'partial' | 'none', note, lines }.
 * A line: { label, sub, items, ok, figures: [{ name, entry, theirs, unit, ok, delta }], notes }.
 */
function evidenceChecks({ entry, rows, groups, evidence }) {
    const ev = evidence || {};
    const invoices = ev.invoices || [];
    const freightDocs = ev.freight || [];
    const extras = ev.freightExtras || [];
    const bols = ev.bols || [];
    const reasons = [];

    // Whose goods each entry item is: by the invoice it cites, else by the rows of ours it pairs with.
    const itemSupplier = new Map();
    for (const it of entry.items) {
        const inv = invoices.find(x => it.invoiceNumbers.some(n => exactRef(n, x.invoiceNumber)))
            || invoices.find(x => it.invoiceNumbers.some(n => looseRef(n, x.invoiceNumber))) || null;
        const g = groups.find(x => x.items.includes(it.itemNo));
        const row = g && g.rows.length ? rows[g.rows[0] - 1] : null;
        itemSupplier.set(it.itemNo, { supplier: (row && row.supplier) || (inv && inv.supplier) || null, invoice: inv });
    }
    const itemsOf = supplier => entry.items.filter(i => sameSupplier(itemSupplier.get(i.itemNo).supplier, supplier));

    // ── Commercial invoices: the value of the goods ──
    const invoiceLines = invoices.map((inv) => {
        let its = entry.items.filter(i => itemSupplier.get(i.itemNo).invoice === inv);
        let by = 'number';
        if (!its.length) { its = itemsOf(inv.supplier).filter(i => !itemSupplier.get(i.itemNo).invoice); by = 'supplier'; }
        const declared = its.length && its.every(i => i.currency === inv.currency) ? sumOf(its.map(i => i.price), 2) : null;
        // Factory QC samples are billed on the invoice and are not in the box: not expected on the entry.
        const samples = round(inv.lines.filter(l => /_FQC$/i.test(l.sku || '')).reduce((a, l) => a + (l.amount || 0), 0), 2);
        const expected = inv.total === null ? null : round(inv.total - samples, 2);
        const ok = declared === null || expected === null ? null : within(declared, expected, VALUE);
        const delta = declared === null || expected === null ? null : round(declared - expected, 2);
        const notes = [];
        if (!its.length) notes.push('No item on the entry cites this invoice or is this supplier’s.');
        else if (by === 'supplier') notes.push('The entry does not cite this invoice’s number: compared with this supplier’s items.');
        if (inv.charges.length) notes.push(`The invoice is ${money(inv.goods)} of goods and ${inv.charges.map(c => `${money(c.amount)} ${c.description || c.kind}`).join(', ')}.`);
        if (samples) notes.push(`${money(samples)} of the invoice is factory QC samples, which are not in the container: left out.`);
        if (ok === false) {
            const byCode = new Map();
            for (const l of inv.lines) if (l.jfCode && !/_FQC$/i.test(l.sku || '')) byCode.set(l.jfCode, round((byCode.get(l.jfCode) || 0) + (l.amount || 0), 2));
            const line = [...byCode.entries()].find(([, amount]) => Math.abs(delta + amount) <= CENTS);
            const charge = inv.charges.find(c => Math.abs(delta + c.amount) <= CENTS);
            if (line) notes.push(`The entry is short by exactly the invoice’s ${line[0]} line (${money(line[1])}).`);
            else if (charge) notes.push(`The entry is short by exactly the invoice’s charge “${charge.description || charge.kind}” (${money(charge.amount)}).`);
            else if (inv.goods !== null && within(declared, round(inv.goods - samples, 2), VALUE)) notes.push('The entry declares the goods alone, without the invoice’s other charges.');
            reasons.push(`Invoice ${inv.invoiceNumber || inv.filename} (${inv.supplier}) totals ${money(expected)} ${inv.currency}; the entry declares ${money(declared)} against it.${line ? ` Short by exactly its ${line[0]} line.` : ''}`);
        }
        return {
            key: `invoice:${inv.id}`, label: inv.invoiceNumber || inv.filename, sub: inv.supplier, document: inv.filename, items: its.map(i => i.itemNo), ok,
            figures: [{ name: 'Value', entry: declared, theirs: expected, unit: inv.currency, ok, delta }], notes,
        };
    });
    // Invoices the entry cites that we do not hold (or could not read).
    const unheld = new Map();
    for (const it of entry.items) {
        if (itemSupplier.get(it.itemNo).invoice || !it.invoiceNumbers.length) continue;
        if (invoiceLines.some(l => l.items.includes(it.itemNo))) continue;
        const ref = it.invoiceNumbers.join(' / ');
        if (!unheld.has(ref)) unheld.set(ref, []);
        unheld.get(ref).push(it);
    }
    for (const [ref, its] of unheld) {
        invoiceLines.push({
            key: `cited:${ref}`, label: ref, sub: itemSupplier.get(its[0].itemNo).supplier, document: null, items: its.map(i => i.itemNo), ok: null,
            figures: [{ name: 'Value', entry: sumOf(its.map(i => i.price), 2), theirs: null, unit: its[0].currency, ok: null, delta: null }],
            notes: ['This invoice is not on file (INVOICES tab), or has not been read.'],
        });
    }
    const valueVouched = new Set();
    for (const key of uniq(invoices.map(i => supplierKey(i.supplier)))) {
        const mine = invoiceLines.filter(l => l.key.startsWith('invoice:') && supplierKey(l.sub) === key);
        if (mine.length && mine.every(l => l.ok === true)) valueVouched.add(key);
    }

    // ── The freight invoice: what the entry adds for shipping ──
    const freightLines = [];
    const charged = freightDocs.length
        ? freightDocs.map(d => ({ label: d.invoiceNumber || d.filename, sub: d.supplier, document: d.filename, amount: d.freight ?? d.total, total: d.total, currency: d.currency, others: d.charges.filter(c => c.kind !== 'freight') }))
        : extras.map(x => ({ label: 'Freight on the Payments page', sub: x.supplier, document: null, amount: x.amount, total: x.amount, currency: x.currency, others: [] }));
    for (const f of charged) {
        const candidates = entry.additions.filter(a => a.currency === f.currency);
        // The broker may add the ocean freight alone, or the whole invoice with its origin charges (loading and
        // handling before the ship are part of the customs value too): either is the invoice's figure.
        const whole = f.total !== null && f.total !== undefined && Math.abs(f.total - f.amount) > 1 ? candidates.find(a => Math.abs(a.amount - f.total) <= 1) || null : null;
        const match = candidates.find(a => Math.abs(a.amount - f.amount) <= 1) || whole;
        if (whole && match === whole) f.amount = f.total;
        const nearest = match || [...candidates].sort((a, b) => Math.abs(a.amount - f.amount) - Math.abs(b.amount - f.amount))[0] || null;
        const ok = f.amount === null || !candidates.length ? null : Boolean(match);
        const notes = [];
        if (nearest) notes.push(`On the entry as addition ${nearest.code}.`);
        else notes.push(`The entry adds nothing in ${f.currency || 'that currency'}.`);
        if (f.others.length) notes.push(whole && match === whole
            ? `The entry adds the whole invoice: the ocean freight and ${f.others.map(c => `${money(c.amount)} ${c.description || c.kind}`).join(', ')}.`
            : `The invoice also charges ${f.others.map(c => `${money(c.amount)} ${c.description || c.kind}`).join(', ')}, beside the ocean freight.`);
        if (ok === false) reasons.push(`Freight: the entry adds ${money(nearest.amount)} ${f.currency}; ${f.label} (${f.sub || 'the forwarder'}) charges ${money(f.amount)}.`);
        freightLines.push({
            key: `freight:${f.label}`, label: f.label, sub: f.sub, document: f.document, items: [], ok,
            figures: [{ name: 'Freight', entry: nearest ? nearest.amount : null, theirs: f.amount, unit: f.currency, ok, delta: nearest && f.amount !== null ? round(nearest.amount - f.amount, 2) : null }], notes,
        });
    }

    // ── Bills of lading: cartons and gross weight ──
    const suppliersOnEntry = uniq(entry.items.map(i => itemSupplier.get(i.itemNo).supplier).filter(Boolean).map(supplierKey));
    const nameOf = key => { const it = entry.items.find(i => supplierKey(itemSupplier.get(i.itemNo).supplier) === key); return it ? itemSupplier.get(it.itemNo).supplier : key; };
    const read = bols.filter(b => b.read && b.read.packages !== null);
    const unread = bols.filter(b => !read.includes(b));
    const bySupplier = new Map();
    // A supplier's telex release names its supplier; a forwarder's bill of lading is matched by its shipper.
    const ownKey = b => suppliersOnEntry.find(k => sameSupplier(k, b.supplier)) || suppliersOnEntry.find(k => sameSupplier(k, b.read.shipper)) || null;
    for (const b of read) {
        // One that cannot be matched itself goes with another copy of it that can.
        const key = ownKey(b)
            || read.filter(x => x !== b && exactRef(x.read.blNumber, b.read.blNumber)).map(ownKey).find(Boolean)
            || `?${alnum(b.read.blNumber) || b.id}`;
        if (!bySupplier.has(key)) bySupplier.set(key, []);
        bySupplier.get(key).push(b);
    }
    const ourContainers = entry.containerNumbers.map(alnum).filter(Boolean);
    const bolLines = [];
    const quantityVouched = new Set();
    for (const [key, copies] of bySupplier) {
        const { counted: list, conflicts } = eachOnce(copies);
        const its = key.startsWith('?') ? [] : entry.items.filter(i => supplierKey(itemSupplier.get(i.itemNo).supplier) === key);
        const packages = sumOf(list.map(b => b.read.packages), 0);
        const gross = sumOf(list.map(b => b.read.grossKg), 3);
        const declared = { packages: its.length ? sumOf(its.map(i => i.packages), 0) : null, gross: its.length ? sumOf(its.map(i => i.grossKg), 3) : null };
        const okPackages = declared.packages === null || packages === null ? null : declared.packages === packages;
        const okGross = declared.gross === null || gross === null ? null : within(declared.gross, gross, KG);
        const elsewhere = list.filter(b => ourContainers.length && b.read.containerNumbers.length && !b.read.containerNumbers.map(alnum).some(c => ourContainers.includes(c)));
        const notes = [];
        if (!its.length) notes.push('No item on the entry could be tied to this bill of lading’s shipper.');
        for (const b of elsewhere) notes.push(`${b.read.blNumber || b.filename} is for container ${b.read.containerNumbers.join(', ')}, not the entry’s.`);
        for (const c of conflicts) notes.push(conflictText(c));
        // Copies that disagree settle nothing: not a tick, and not a word for the entry over our records.
        const ok = elsewhere.length ? false : okPackages === false || okGross === false ? false : okPackages === true && okGross === true && !conflicts.length ? true : null;
        const supplier = key.startsWith('?') ? (list[0].read.shipper || list[0].supplier || 'Unknown shipper') : nameOf(key);
        if (ok === true) quantityVouched.add(key);
        if (ok === false) reasons.push(`Bill of lading ${list.map(b => b.read.blNumber || b.filename).join(', ')} (${supplier}): ${packages ?? '?'} packages, ${gross ?? '?'} kg; the entry declares ${declared.packages ?? '?'} packages, ${declared.gross ?? '?'} kg for that supplier.`);
        bolLines.push({
            key: `bol:${key}`, label: list.map(b => b.read.blNumber || b.filename).join(', '), sub: supplier, document: copies.map(b => b.filename).join(', '), items: its.map(i => i.itemNo), ok,
            figures: [
                { name: 'Packages', entry: declared.packages, theirs: packages, unit: null, ok: okPackages, delta: declared.packages !== null && packages !== null ? declared.packages - packages : null },
                { name: 'Gross kg', entry: declared.gross, theirs: gross, unit: 'kg', ok: okGross, delta: declared.gross !== null && gross !== null ? round(declared.gross - gross, 3) : null },
            ],
            notes,
        });
    }
    const without = suppliersOnEntry.filter(k => !bySupplier.has(k));
    const allCovered = read.length > 0 && without.length === 0 && ![...bySupplier.keys()].some(k => k.startsWith('?'));
    if (allCovered && bySupplier.size > 1) {
        const { counted, conflicts } = eachOnce(read);
        const packages = sumOf(counted.map(b => b.read.packages), 0);
        const gross = sumOf(counted.map(b => b.read.grossKg), 3);
        const okPackages = entry.totalPackages === null || packages === null ? null : entry.totalPackages === packages;
        const okGross = entry.totalGrossKg === null || gross === null ? null : within(entry.totalGrossKg, gross, KG);
        bolLines.push({
            key: 'bol:total', label: 'All bills of lading', sub: 'Whole container', document: null, items: [], ok: okPackages === false || okGross === false ? false : okPackages && okGross && !conflicts.length ? true : null,
            figures: [
                { name: 'Packages', entry: entry.totalPackages, theirs: packages, unit: null, ok: okPackages, delta: entry.totalPackages !== null && packages !== null ? entry.totalPackages - packages : null },
                { name: 'Gross kg', entry: entry.totalGrossKg, theirs: gross, unit: 'kg', ok: okGross, delta: entry.totalGrossKg !== null && gross !== null ? round(entry.totalGrossKg - gross, 3) : null },
            ],
            notes: conflicts.map(conflictText),
        });
    }
    const bolNotes = [];
    if (without.length && bols.length) bolNotes.push(`No bill of lading on file for ${without.length} of ${suppliersOnEntry.length} suppliers: ${without.map(nameOf).join(', ')}.`);
    if (unread.length) bolNotes.push(`${unread.length} bill${unread.length === 1 ? '' : 's'} of lading could not be read: ${unread.map(b => b.filename).join(', ')}.`);

    const sections = {
        bol: {
            key: 'bol', title: 'Bills of lading', what: 'cartons and gross weight', status: statusOf(bolLines, allCovered && !unread.length),
            note: !bols.length ? 'No bill of lading on file for this container.' : bolNotes.join(' ') || null, lines: bolLines,
        },
        invoices: {
            key: 'invoices', title: 'Commercial invoices', what: 'value of the goods', status: statusOf(invoiceLines, true),
            note: !invoices.length && !invoiceLines.length ? 'No commercial invoice has been read for this container.' : null, lines: invoiceLines,
        },
        freight: {
            key: 'freight', title: 'Freight invoice', what: 'shipping cost', status: statusOf(freightLines, true),
            note: !freightLines.length ? 'No freight invoice or freight charge is on file for this container.' : null, lines: freightLines,
        },
    };

    /** The charge on a supplier's invoice that a difference in value is: one charge, or all of them together. */
    function chargeFor(suppliers, delta) {
        if (delta === null || delta === undefined) return null;
        for (const inv of invoices.filter(i => suppliers.some(s => sameSupplier(s, i.supplier)))) {
            const one = inv.charges.find(c => Math.abs(c.amount - delta) <= CENTS);
            if (one) return { invoice: inv.invoiceNumber || inv.filename, text: `${one.description || one.kind} (${money(one.amount)})` };
            const all = round(inv.charges.reduce((a, c) => a + c.amount, 0), 2);
            if (inv.charges.length > 1 && Math.abs(all - delta) <= CENTS) return { invoice: inv.invoiceNumber || inv.filename, text: inv.charges.map(c => `${c.description || c.kind} (${money(c.amount)})`).join(' and ') };
        }
        return null;
    }

    return { sections, reasons, vouch: { value: valueVouched, quantity: quantityVouched }, itemSupplier, chargeFor };
}

module.exports = { evidenceChecks, supplierKey, sameSupplier, VALUE, KG };
