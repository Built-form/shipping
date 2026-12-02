'use strict';

// The customs entry's two steps (src/lib/customs-steps.js). Pure: no database.
//   node --test tools/test-customs-steps-lib.js
// The portal's page holds the same rule (web/src/lib/customsSteps.ts) with the
// same vectors: change one, change the other.

const { test } = require('node:test');
const assert = require('node:assert/strict');
const CS = require('../src/lib/customs-steps');
const FC = require('../src/lib/forwarder-containers');
const F = require('../src/lib/freight-quotes');

const draft = (id, state) => ({ id, kind: 'customs_draft', state });
const entry = (id, state, reference = '26GB1A2B3C4D5E6F7G') => ({ id, kind: 'customs_entry', state, reference });
const short = s => [s.stage, s.waitingOn, s.draft.state, s.entry.state];

// [what was sent, oldest first] → [stage, waiting on, draft, entry]
const VECTORS = [
    ['nothing sent', [], ['none', 'forwarder', 'none', 'none']],
    ['a draft is with us', [draft(1, 'waiting')], ['draft_checking', 'us', 'checking', 'none']],
    ['the draft was declined', [draft(1, 'returned')], ['draft_declined', 'forwarder', 'declined', 'none']],
    ['a corrected draft is with us', [draft(1, 'returned'), draft(2, 'waiting')], ['draft_checking', 'us', 'checking', 'none']],
    // 2026-12-02: with a draft approved the submitted entry is optional, so nobody is waited on.
    ['the draft was approved: the entry is optional', [draft(1, 'returned'), draft(2, 'approved')], ['draft_approved', 'nobody', 'approved', 'none']],
    ['the entry, after an approved draft', [draft(1, 'approved'), entry(2, 'waiting')], ['entry_checking', 'us', 'approved', 'checking']],
    ['no draft: the entry is the first thing sent', [entry(1, 'waiting')], ['entry_checking', 'us', 'skipped', 'checking']],
    ['changes asked to the entry', [entry(1, 'returned')], ['entry_changes', 'forwarder', 'skipped', 'changes']],
    ['the amended entry is with us', [entry(1, 'returned'), entry(2, 'waiting')], ['entry_checking', 'us', 'skipped', 'checking']],
    ['the amended entry was approved', [entry(1, 'returned'), entry(2, 'approved')], ['approved', 'nobody', 'skipped', 'approved']],
    ['an entry sent over a draft still with us', [draft(1, 'waiting'), entry(2, 'waiting')], ['entry_checking', 'us', 'checking', 'checking']],
    ['an entry approved over a declined draft', [draft(1, 'returned'), entry(2, 'approved')], ['approved', 'nobody', 'declined', 'approved']],
    ['a draft of the amendment, after changes were asked', [entry(1, 'returned'), draft(2, 'waiting')], ['draft_checking', 'us', 'checking', 'changes']],
    ['that draft approved: the amended entry is optional too', [entry(1, 'returned'), draft(2, 'approved')], ['draft_approved', 'nobody', 'approved', 'changes']],
    ['changes asked after an approved draft', [draft(1, 'approved'), entry(2, 'returned')], ['entry_changes', 'forwarder', 'approved', 'changes']],
    ['an older file still waiting counts as with us', [entry(1, 'waiting'), entry(2, 'returned')], ['entry_checking', 'us', 'skipped', 'checking']],
];

test('customsSteps: where the entry stands, from what was sent', () => {
    for (const [name, files, want] of VECTORS) assert.deepEqual(short(CS.customsSteps(files)), want, name);
});

test('customsSteps: the order the files are given in does not matter, and other kinds are not read', () => {
    const files = [entry(2, 'approved'), { id: 9, kind: 'invoice', state: 'waiting' }, entry(1, 'returned')];
    assert.deepEqual(short(CS.customsSteps(files)), ['approved', 'nobody', 'skipped', 'approved']);
    assert.deepEqual(short(CS.customsSteps(null)), ['none', 'forwarder', 'none', 'none']);
});

test('customsSteps: rounds, the file each step stands on, and the entry’s MRN', () => {
    const s = CS.customsSteps([draft(1, 'returned'), draft(2, 'approved'), entry(3, 'returned', '26GBAAAAAAAAAAAAAA'), entry(4, 'waiting', '26GBBBBBBBBBBBBBBB')]);
    assert.deepEqual([s.draft.rounds, s.draft.uploadId], [2, 2]);
    assert.deepEqual([s.entry.rounds, s.entry.uploadId, s.entry.reference], [2, 4, '26GBBBBBBBBBBBBBBB']);
});

test('customsSteps: once a draft is approved the submitted entry is optional, until one is sent', () => {
    const optional = files => CS.customsSteps(files).entry.optional;
    assert.equal(optional([draft(1, 'approved')]), true);
    assert.equal(optional([entry(1, 'returned'), draft(2, 'approved')]), true, 'the approved draft is the newer answer');
    assert.equal(optional([]), false);
    assert.equal(optional([draft(1, 'waiting')]), false);
    assert.equal(optional([draft(1, 'returned')]), false);
    assert.equal(optional([entry(1, 'waiting')]), false);
    assert.equal(optional([draft(1, 'approved'), entry(2, 'waiting')]), false, 'one sent all the same is answered');
    assert.equal(optional([draft(1, 'approved'), entry(2, 'returned')]), false, 'changes we asked for are owed');
    assert.equal(optional([draft(1, 'approved'), entry(2, 'approved')]), false);
});

test('customsSteps: the MRN is the one confirmed on the file a step stands on; the whole is known by the entry’s, else the draft’s', () => {
    const withRef = (file, reference) => ({ ...file, reference });
    const drafted = CS.customsSteps([withRef(draft(1, 'approved'), '26GBDDDDDDDDDDDDDD')]);
    assert.deepEqual([drafted.reference, drafted.draft.reference, drafted.entry.reference], ['26GBDDDDDDDDDDDDDD', '26GBDDDDDDDDDDDDDD', null]);
    const both = CS.customsSteps([withRef(draft(1, 'approved'), '26GBDDDDDDDDDDDDDD'), entry(2, 'approved', '26GBEEEEEEEEEEEEEE')]);
    assert.deepEqual([both.reference, both.draft.reference, both.entry.reference], ['26GBEEEEEEEEEEEEEE', '26GBDDDDDDDDDDDDDD', '26GBEEEEEEEEEEEEEE']);
    const none = CS.customsSteps([draft(1, 'approved')]);
    assert.deepEqual([none.reference, none.draft.reference, none.entry.reference], [null, null, null]);
});

test('customsSteps: a draft may be sent until an entry is with us or approved', () => {
    const open = files => CS.customsSteps(files).draft.open;
    assert.equal(open([]), true);
    assert.equal(open([draft(1, 'returned')]), true);
    assert.equal(open([entry(1, 'returned')]), true, 'a draft of the amendment');
    assert.equal(open([entry(1, 'waiting')]), false);
    assert.equal(open([entry(1, 'approved')]), false);
});

test('fileOfRow: an upload’s row as a file; one not sent, taken back or of another kind is none', () => {
    const row = over => ({ id: 7, kind: 'customs_entry', upload_status: 'sent', review_status: 'open', note: '26GB1A2B3C4D5E6F7G', ...over });
    assert.deepEqual(CS.fileOfRow(row()), { id: 7, source: 'upload', kind: 'customs_entry', state: 'waiting', at: null, reference: '26GB1A2B3C4D5E6F7G' });
    assert.equal(CS.fileOfRow(row({ sent_at_iso: '2026-12-01T09:00:00Z' })).at, '2026-12-01T09:00:00Z');
    assert.equal(CS.fileOfRow(row({ review_status: 'received' })).state, 'approved');
    assert.equal(CS.fileOfRow(row({ review_status: 'rejected' })).state, 'returned');
    assert.equal(CS.fileOfRow(row({ kind: 'customs_draft', note: 'a note' })).reference, null);
    // 2026-12-02: nobody types the MRN with the file. An entry's note is one only when it has the shape of one
    // (typed when the portal still asked); the MRN confirmed at approval, where it was read, comes first.
    assert.equal(CS.fileOfRow(row({ note: null })).reference, null);
    assert.equal(CS.fileOfRow(row({ note: 'see the file' })).reference, null);
    assert.equal(CS.fileOfRow(row({ note: ' 26gb 1a2b3c4d5e6f7g ' })).reference, '26GB1A2B3C4D5E6F7G');
    assert.equal(CS.fileOfRow(row({ review_status: 'received', filed_reference: '26GBZZZZZZZZZZZZZZ' })).reference, '26GBZZZZZZZZZZZZZZ');
    assert.equal(CS.fileOfRow(row({ kind: 'customs_draft', note: null, review_status: 'received', filed_reference: '26GBZZZZZZZZZZZZZZ' })).reference, '26GBZZZZZZZZZZZZZZ');
    assert.equal(CS.fileOfRow(row({ upload_status: 'withdrawn' })), null);
    assert.equal(CS.fileOfRow(row({ upload_status: 'draft' })), null);
    assert.equal(CS.fileOfRow(row({ kind: 'invoice' })), null);
});

// ── a paper our team added by hand is a file of the same two steps ───────
// The forwarder emailed it instead of uploading. Its id is of another table,
// so which file is newer is told by when each came. The portal's page has the
// same vectors (its customsSteps.test.ts).

const at = (file, time, source = 'upload') => ({ ...file, at: `2026-12-01T${time}:00Z`, source });
const added = (file, time) => at(file, time, 'document');

// [what came, in any order] → [stage, waiting on, draft, entry]
const MIXED = [
    ['an added draft is with us', [added(draft(1, 'waiting'), '09:00')], ['draft_checking', 'us', 'checking', 'none']],
    ['an added draft was declined', [added(draft(1, 'returned'), '09:00')], ['draft_declined', 'forwarder', 'declined', 'none']],
    ['an added entry is with us, with no draft', [added(entry(1, 'waiting'), '09:00')], ['entry_checking', 'us', 'skipped', 'checking']],
    ['an added entry was approved', [added(entry(1, 'approved'), '09:00')], ['approved', 'nobody', 'skipped', 'approved']],
    // Its id is small and the upload's is large: the time says the added paper is the newer one.
    ['an upload sent back, then the amended entry emailed and added', [at(entry(500, 'returned'), '09:00'), added(entry(3, 'waiting'), '11:00')], ['entry_checking', 'us', 'skipped', 'checking']],
    ['that added entry approved', [at(entry(500, 'returned'), '09:00'), added(entry(3, 'approved'), '11:00')], ['approved', 'nobody', 'skipped', 'approved']],
    ['an added entry sent back, then the amended one uploaded and approved', [added(entry(900, 'returned'), '09:00'), at(entry(4, 'approved'), '11:00')], ['approved', 'nobody', 'skipped', 'approved']],
    ['an uploaded draft approved, then changes asked to an added entry', [at(draft(500, 'approved'), '09:00'), added(entry(3, 'returned'), '11:00')], ['entry_changes', 'forwarder', 'approved', 'changes']],
    ['changes asked to an upload, then an added draft of the amendment approved', [at(entry(500, 'returned'), '09:00'), added(draft(3, 'approved'), '11:00')], ['draft_approved', 'nobody', 'approved', 'changes']],
];

test('customsSteps: a paper our team added counts as one uploaded, and the newer file is told by its time', () => {
    for (const [name, files, want] of MIXED) {
        assert.deepEqual(short(CS.customsSteps(files)), want, name);
        assert.deepEqual(short(CS.customsSteps([...files].reverse())), want, `${name}, given the other way round`);
    }
});

test('customsSteps: the file a step stands on is named by where it is kept', () => {
    const s = CS.customsSteps([at(draft(500, 'approved'), '09:00'), added(entry(3, 'waiting', '26GBAAAAAAAAAAAAAA'), '11:00')]);
    assert.deepEqual([s.draft.uploadId, s.draft.documentId], [500, null]);
    assert.deepEqual([s.entry.uploadId, s.entry.documentId, s.entry.reference], [null, 3, '26GBAAAAAAAAAAAAAA']);
    const none = CS.customsSteps([]);
    assert.deepEqual([none.draft.uploadId, none.draft.documentId, none.entry.uploadId, none.entry.documentId], [null, null, null, null]);
});

test('roundsOf: which one of its step each file is, over both sources', () => {
    const rounds = CS.roundsOf([at(entry(500, 'returned'), '09:00'), added(entry(3, 'returned'), '11:00'), at(entry(501, 'waiting'), '12:00'), added(draft(4, 'approved'), '08:00')]);
    assert.deepEqual([rounds.get('upload:500'), rounds.get('document:3'), rounds.get('upload:501'), rounds.get('document:4')], [1, 2, 3, 1]);
    // Uploads alone, with no times: by id, as before.
    const byId = CS.roundsOf([entry(2, 'waiting'), entry(1, 'returned')]);
    assert.deepEqual([byId.get('upload:1'), byId.get('upload:2')], [1, 2]);
});

test('fileOfDocument: a paper our team added as a file; one that is not a step is none', () => {
    const doc = over => ({ id: 9, kind: 'customs_entry', review_status: 'open', forwarder_upload_id: null, deleted_at: null, reference: '26GB1A2B3C4D5E6F7G', created_at_iso: '2026-12-01T13:00:00Z', ...over });
    assert.deepEqual(CS.fileOfDocument(doc()), { id: 9, source: 'document', kind: 'customs_entry', state: 'waiting', at: '2026-12-01T13:00:00Z', reference: '26GB1A2B3C4D5E6F7G' });
    assert.equal(CS.fileOfDocument(doc({ review_status: 'approved' })).state, 'approved');
    assert.equal(CS.fileOfDocument(doc({ review_status: 'returned' })).state, 'returned');
    assert.equal(CS.fileOfDocument(doc({ kind: 'customs_draft', reference: null })).reference, null);
    assert.equal(CS.fileOfDocument(doc({ kind: 'customs_draft', review_status: 'approved' })).reference, '26GB1A2B3C4D5E6F7G', 'a draft’s MRN, confirmed at its approval');
    // From before papers were steps, accepted from the portal (its upload is the file), removed, or another kind.
    assert.equal(CS.fileOfDocument(doc({ review_status: null })), null);
    assert.equal(CS.fileOfDocument(doc({ forwarder_upload_id: 70 })), null);
    assert.equal(CS.fileOfDocument(doc({ deleted_at: '2026-12-01 14:00:00' })), null);
    assert.equal(CS.fileOfDocument(doc({ kind: 'bill_of_lading' })), null);
    assert.equal(CS.fileOfDocument(null), null);
});

test('customsAsks: the email asks only for what the two steps still wait for', () => {
    const asks = files => CS.customsAsks(CS.customsSteps(files));
    assert.deepEqual(CS.customsAsks(null), ['customsDraft', 'customsEntry'], 'not read: as before');
    assert.deepEqual(asks([]), ['customsDraft', 'customsEntry']);
    assert.deepEqual(asks([draft(1, 'returned')]), ['customsDraft', 'customsEntry']);
    assert.deepEqual(asks([draft(1, 'waiting')]), []);
    assert.deepEqual(asks([draft(1, 'approved')]), [], 'a draft is approved: the entry is optional, and is not asked for');
    assert.deepEqual(asks([entry(1, 'waiting')]), []);
    assert.deepEqual(asks([entry(1, 'returned')]), ['customsEntryAmended']);
    assert.deepEqual(asks([entry(1, 'approved')]), []);
    // Every ask has its words in the email.
    for (const ask of ['customsDraft', 'customsEntry', 'customsEntryAmended']) assert.equal(typeof F.CONTAINER_ASK_LABELS[ask], 'string', ask);
});

test('containerAsks: the customs holder’s asks follow the steps when they were read', () => {
    const none = { ecn: null, loadingDate: null, etd: null, deliveryDate: null };
    assert.deepEqual(FC.containerAsks(none, ['customs']), ['invoice', 'customsDraft', 'customsEntry']);
    assert.deepEqual(FC.containerAsks(none, ['customs'], CS.customsSteps([entry(1, 'returned')])), ['invoice', 'customsEntryAmended']);
    assert.deepEqual(FC.containerAsks(none, ['customs'], CS.customsSteps([entry(1, 'approved')])), ['invoice']);
    assert.deepEqual(FC.containerAsks(none, ['customs'], CS.customsSteps([draft(1, 'approved')])), ['invoice']);
    assert.deepEqual(FC.containerAsks(none, ['freight'], CS.customsSteps([entry(1, 'returned')])), ['ecn', 'loadingDate', 'etd', 'invoice', 'photos', 'billOfLading'], 'never asked of a company that does not handle the customs');
});

test('answerOf: our answer to a customs file, and its words in the email', () => {
    assert.equal(CS.answerOf('customs_draft', 'accept'), 'draft_approved');
    assert.equal(CS.answerOf('customs_draft', 'reject'), 'draft_declined');
    assert.equal(CS.answerOf('customs_entry', 'accept'), 'entry_approved');
    assert.equal(CS.answerOf('customs_entry', 'reject'), 'entry_changes');
    assert.equal(CS.answerOf('invoice', 'accept'), null);
    for (const answer of ['draft_approved', 'draft_declined', 'entry_approved', 'entry_changes']) {
        const html = F.customsAnswerBlockHtml({ answer, containerName: '339', filename: 'entry <1>.pdf', mrn: '26GB1A2B3C4D5E6F7G', note: 'Item 3:\ncode 3926909790', url: 'https://portal.example/freight-containers/68' });
        assert.match(html, /entry &lt;1&gt;\.pdf/, 'the file name is escaped');
        assert.match(html, /Item 3:<br>code 3926909790/, 'the note keeps its lines');
        assert.match(html, /26GB1A2B3C4D5E6F7G/);
        assert.match(html, /freight-containers\/68/);
    }
    assert.equal(F.customsAnswerBlockHtml({ answer: 'other' }), '');
});
