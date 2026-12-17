'use strict';
// The clearance instructions the customs entry check compares an entry with
// (src/services/customs-entry-check.js sentSheet): the newest that went, never
// one withdrawn (2026-12-17_10, docs/clearance-instructions.md).
const { test } = require('node:test');
const assert = require('node:assert/strict');
const K = require('../src/services/customs-entry-check');

const conn = (rows) => {
    const asked = [];
    return { asked, query: async (sql, params) => { asked.push({ sql: String(sql).replace(/\s+/g, ' ').trim(), params }); return [rows]; } };
};

test('sentSheet: reads only sheets that went and were not withdrawn, newest first', async () => {
    const c = conn([{ id: 11, version: 2, status: 'sent' }]);
    assert.deepEqual(await K.sentSheet(c, 1393), { id: 11, version: 2, status: 'sent' });
    assert.match(c.asked[0].sql, /WHERE c\.shipment_id = \? AND n\.status IN \('sent', 'sending'\) AND c\.withdrawn_at IS NULL ORDER BY/);
    assert.deepEqual(c.asked[0].params, [1393]);
});

test('sentSheet: none left once every sheet is withdrawn', async () => {
    assert.equal(await K.sentSheet(conn([]), 1393), null);
});
