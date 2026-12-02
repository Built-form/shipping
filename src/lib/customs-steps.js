'use strict';

// A container's customs entry, in two steps (the user, 2026-12-01;
// docs/forwarder-containers.md "The customs entry, in two steps"). Pure.
//
//   1. DRAFT (optional). Whoever handles the container's customs sends a draft
//      of the entry before it is lodged. We check it against our documents and
//      answer: approved, or declined with a reason. A declined draft is
//      corrected and sent again.
//   2. SUBMITTED ENTRY. The entry as it was lodged: the first thing sent by a
//      forwarder that sends no draft. We check it again and answer: approved,
//      or changes needed with what to change. The forwarder amends the entry
//      and sends the amended one, until one is approved.
//
// ONCE A DRAFT IS APPROVED, THE SUBMITTED ENTRY IS OPTIONAL (the user,
// 2026-12-02): nothing more is owed, so `draft_approved` waits on nobody and
// nothing asks for the entry. One sent all the same is checked and answered as
// before.
//
// THE MRN is typed by nobody with the file: the check reads it off the draft or
// the entry, and whoever approves the file confirms or corrects it
// (forwarder-containers.js approvalReference). A step's `reference` is the MRN
// of the file it stands on; `reference` on the whole is the entry's, else the
// draft's.
//
// A step is read off the forwarder's files of its kind (`customs_draft`,
// `customs_entry`), each of which holds where it stands: waiting for us,
// approved, or sent back with our note (declined / changes needed). A file is
// one the forwarder uploaded on the portal (its row of forwarder_uploads), or
// one they emailed us and our team added by hand (a shipment_forwarder_documents
// row with a review_status, 2026-12-01_31): both go through the same two steps.
// The portal's page reads the same files by the same rule (its
// web/src/lib/customsSteps.ts, the same test vectors).
//
// The two kinds of file have ids of their own, so "newer" is by when a file
// came (`at`, an ISO time), then by id: files with no time (or the same one)
// fall back to their ids, as uploads alone always could.

const DRAFT = 'customs_draft';
const ENTRY = 'customs_entry';
const CUSTOMS_KINDS = Object.freeze([DRAFT, ENTRY]);
const isCustomsKind = kind => CUSTOMS_KINDS.includes(kind);

// Where the whole thing stands, and who it waits on.
const WAITING_ON = Object.freeze({
    none: 'forwarder',
    draft_checking: 'us',
    draft_declined: 'forwarder',
    draft_approved: 'nobody',
    entry_checking: 'us',
    entry_changes: 'forwarder',
    approved: 'nobody',
});

/** Newest first: by when a file came, then by id. */
function byNewest(a, b) {
    const ta = String(a.at || '');
    const tb = String(b.at || '');
    if (ta !== tb) return ta < tb ? 1 : -1;
    return Number(b.id) - Number(a.id);
}
/** Is file `a` newer than file `b`? (false when either is missing) */
const isNewer = (a, b) => Boolean(a) && Boolean(b) && byNewest(a, b) < 0;

/**
 * One step, from its files ([{ id, state: 'waiting' | 'approved' | 'returned', at?, reference? }]):
 * anything of it still waiting for us is `checking`; otherwise it is what we
 * answered its NEWEST file. → { state: 'none' | 'checking' | 'returned' | 'approved', file, rounds }
 */
function stepOf(files) {
    const list = [...(files || [])].sort(byNewest);
    if (!list.length) return { state: 'none', file: null, rounds: 0 };
    const waiting = list.find(f => f.state === 'waiting');
    if (waiting) return { state: 'checking', file: waiting, rounds: list.length };
    return { state: list[0].state === 'approved' ? 'approved' : 'returned', file: list[0], rounds: list.length };
}

/**
 * The two steps of one forwarder on one container.
 *   files  its customs files: what it uploaded and did not take back, and what
 *          our team added for it by hand.
 *          [{ id, kind, state: 'waiting' | 'approved' | 'returned', at?, source?: 'upload' | 'document', reference? }]
 * → {
 *     stage      none | draft_checking | draft_declined | draft_approved |
 *                entry_checking | entry_changes | approved
 *     waitingOn  'us' | 'forwarder' | 'nobody'
 *     reference  the MRN the whole is known by: the entry's, else the draft's; null when none is confirmed
 *     draft      { state: none | skipped | checking | declined | approved, rounds, uploadId, documentId, open, reference }
 *     entry      { state: none | checking | changes | approved, rounds, uploadId, documentId, reference, optional }
 *   }
 * `entry.optional`: the draft is approved, so no entry is owed (`draft_approved`).
 * `rounds`: how many of that step came. `uploadId` / `documentId`: the file the
 * step stands on, by where it is kept (one of the two, or neither).
 * `draft.open`: a draft may still be sent (not while an entry is with us, nor
 * once one is approved). An entry may always be sent: an amended one can
 * follow an approved one.
 */
function customsSteps(files) {
    const mine = (files || []).filter(f => f && isCustomsKind(f.kind));
    const d = stepOf(mine.filter(f => f.kind === DRAFT));
    const e = stepOf(mine.filter(f => f.kind === ENTRY));
    const idsOf = (step) => {
        const id = step.file ? Number(step.file.id) : null;
        const added = Boolean(step.file) && step.file.source === 'document';
        return { uploadId: added ? null : id, documentId: added ? id : null };
    };

    let stage;
    if (e.state === 'approved') stage = 'approved';
    else if (e.state === 'checking') stage = 'entry_checking';
    else if (d.state === 'checking') stage = 'draft_checking';
    // Both answered: the newer answer is where it stands (a draft of the
    // amendment may follow an entry we asked changes to).
    else if (e.state === 'returned' && !isNewer(d.file, e.file)) stage = 'entry_changes';
    else if (d.state === 'approved') stage = 'draft_approved';
    else if (d.state === 'returned') stage = 'draft_declined';
    else stage = 'none';

    const draftState = d.state === 'none'
        ? (e.state === 'none' ? 'none' : 'skipped')
        : d.state === 'returned' ? 'declined' : d.state;
    const entryRef = (e.file && e.file.reference) || null;
    const draftRef = (d.file && d.file.reference) || null;
    return {
        stage,
        waitingOn: WAITING_ON[stage],
        reference: entryRef || draftRef,
        draft: { state: draftState, rounds: d.rounds, ...idsOf(d), open: e.state !== 'checking' && e.state !== 'approved', reference: draftRef },
        entry: {
            state: e.state === 'returned' ? 'changes' : e.state,
            rounds: e.rounds,
            ...idsOf(e),
            reference: entryRef,
            // The draft is approved and stands: the submitted entry may still come, and is not owed.
            optional: stage === 'draft_approved',
        },
    };
}

/**
 * Which one of its step each file is: 1 for the first that came, 2 for the
 * corrected draft or the amended entry, counted per kind over both sources.
 * → Map of `${source}:${id}` → round
 */
function roundsOf(files) {
    const out = new Map();
    for (const kind of CUSTOMS_KINDS) {
        const list = (files || []).filter(f => f && f.kind === kind).sort(byNewest).reverse();
        list.forEach((f, i) => out.set(`${f.source === 'document' ? 'document' : 'upload'}:${Number(f.id)}`, i + 1));
    }
    return out;
}

/**
 * An upload's row (upload_status, review_status, kind, id, note, sent_at_iso, filed_reference?) as a file of
 * customsSteps; null when it is not one. Its MRN: the one confirmed when it was approved (`filed_reference`,
 * where the caller read it), else the one the forwarder typed with an entry when the portal still asked (its
 * note, when that is an MRN: forwarder-containers.js uploadReference).
 */
function fileOfRow(row) {
    if (!row || !isCustomsKind(row.kind) || row.upload_status !== 'sent') return null;
    const state = row.review_status === 'received' ? 'approved' : row.review_status === 'rejected' ? 'returned' : 'waiting';
    const typed = row.kind === ENTRY ? String(row.note ?? '').toUpperCase().replace(/[\s-]+/g, '') : '';
    const reference = row.filed_reference || (/^\d{2}[A-Z]{2}[A-Z0-9]{14}$/.test(typed) ? typed : null);
    return { id: Number(row.id), source: 'upload', kind: row.kind, state, at: row.sent_at_iso || null, reference };
}

// What a paper our team added holds in review_status (2026-12-01_31), as a file's state.
const DOCUMENT_STATE = Object.freeze({ open: 'waiting', approved: 'approved', returned: 'returned' });

/**
 * A paper our team added for a forwarder (a shipment_forwarder_documents row:
 * id, kind, review_status, forwarder_upload_id, deleted_at, reference,
 * created_at_iso) as a file of customsSteps. Null when it is not a step: one
 * accepted from the portal (its upload is the file), a removed one, another
 * kind, and one from before papers were steps (review_status NULL).
 */
function fileOfDocument(row) {
    if (!row || !isCustomsKind(row.kind) || row.deleted_at || row.forwarder_upload_id != null) return null;
    const state = DOCUMENT_STATE[row.review_status];
    if (!state) return null;
    return { id: Number(row.id), source: 'document', kind: row.kind, state, at: row.created_at_iso || null, reference: row.reference || null };
}

/**
 * What the container email asks its customs holder for, by where the entry
 * stands: nothing while something of theirs is with us, nor once the entry or
 * a draft is approved (the entry is then optional); the amended entry after we
 * asked for changes.
 */
function customsAsks(steps) {
    const stage = steps ? steps.stage : 'none';
    if (stage === 'approved' || stage === 'draft_approved' || stage === 'entry_checking' || stage === 'draft_checking') return [];
    if (stage === 'entry_changes') return ['customsEntryAmended'];
    // Nothing yet, or a draft we declined: the draft (again), then the entry.
    return ['customsDraft', 'customsEntry'];
}

/**
 * Our answer to a customs file, as the forwarder is told it.
 *   kind      customs_draft | customs_entry
 *   decision  'accept' | 'reject'
 * → 'draft_approved' | 'draft_declined' | 'entry_approved' | 'entry_changes'; null for any other kind
 */
function answerOf(kind, decision) {
    if (kind === DRAFT) return decision === 'accept' ? 'draft_approved' : 'draft_declined';
    if (kind === ENTRY) return decision === 'accept' ? 'entry_approved' : 'entry_changes';
    return null;
}

module.exports = { CUSTOMS_KINDS, isCustomsKind, WAITING_ON, DOCUMENT_STATE, byNewest, stepOf, customsSteps, roundsOf, fileOfRow, fileOfDocument, customsAsks, answerOf };
