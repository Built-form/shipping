'use strict';

// Match the rows of packing lists already read by description
// (src/services/packing-description-match.js). A list read since 2026-12-02 is
// matched when it is read; this does the same for the lists read before, from
// the rows already stored (no PDF is read again). For each live list (read,
// not deleted, not replaced): its own comparison; the rows it leaves unplaced
// with no code of ours, with the lines left with nothing packed, put to the
// model once; the kept answers stored on the list's rows (extract_json
// matchedJfCode / matchedReason) and its comparison stored again.
//
// DRY-RUN BY DEFAULT: asks the model and prints each proposed match, writes nothing.
//
//   node tools/packing-description-backfill.js --stage test              # dry-run report
//   node tools/packing-description-backfill.js --stage test --id 118     # one list
//   node tools/packing-description-backfill.js --stage test --apply      # write
//   node tools/packing-description-backfill.js --stage dev ...           # PRODUCTION (stage "dev")
//
// A list that already carries answers is skipped unless --again (asking again
// replaces them). --stage reads the database as tools/migrate.js does (secret
// shipping/<prod|test>, with a refusal when the host does not look like the
// stage); without --stage it uses .env, and --apply then needs --confirm-host.
// GEMINI_API_KEY comes from .env either way.
//
// What --apply changes for staff: lines that showed "missing" and "not
// expected" become matched lines saying "matched … by description (reason)".
// A sign-off on such a line no longer applies, and a container's packing
// approval can show as changed since it was given.

const fs = require('fs');
const path = require('path');
const { execFileSync } = require('child_process');
const dotenv = require('dotenv');
const ENV_FILE = path.join(__dirname, '..', '.env');

// With --stage only GEMINI_API_KEY is taken from .env: its AWS keys (a local dev user) cannot read
// shipping/prod and would replace the profile the AWS CLI reads the secret with.
if (process.argv.includes('--stage')) {
    const parsed = fs.existsSync(ENV_FILE) ? dotenv.parse(fs.readFileSync(ENV_FILE)) : {};
    if (!process.env.GEMINI_API_KEY && parsed.GEMINI_API_KEY) process.env.GEMINI_API_KEY = parsed.GEMINI_API_KEY;
} else {
    dotenv.config({ path: ENV_FILE, quiet: true });
}

function arg(name) {
    const i = process.argv.indexOf(name);
    return i >= 0 ? process.argv[i + 1] : null;
}
const flag = name => process.argv.includes(name);
const apply = flag('--apply');
const again = flag('--again');
const stage = arg('--stage');
const confirmHost = arg('--confirm-host');
const onlyId = arg('--id') ? Number(arg('--id')) : null;

const ENV_NAMES = { dev: 'prod', test: 'test' };
const refuse = msg => { console.error(msg); process.exit(2); };

if (stage) {
    const secretId = `shipping/${ENV_NAMES[stage] || stage}`;
    let secret;
    try {
        secret = JSON.parse(execFileSync('aws', [
            'secretsmanager', 'get-secret-value', '--region', process.env.AWS_REGION || 'eu-north-1',
            '--secret-id', secretId, '--query', 'SecretString', '--output', 'text',
        ], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] }));
    } catch (e) {
        refuse(`could not read secret ${secretId} with the AWS CLI: ${String(e.stderr || e.message).trim()}`);
    }
    Object.assign(process.env, {
        DB_HOST: secret.DB_HOST, DB_USER: secret.DB_USER, DB_PASSWORD: secret.DB_PASSWORD,
        DB_NAME: secret.DB_NAME, DB_PORT: String(secret.DB_PORT || 3306),
    });
}
const host = process.env.DB_HOST || '(DB_HOST unset)';
const looksTest = /test/i.test(host) || /test/i.test(process.env.DB_NAME || '');
if (stage === 'test' && !looksTest) refuse(`stage test resolved to ${host}, which does not look like the TEST instance`);
if (stage === 'dev' && looksTest) refuse(`stage dev (production) resolved to ${host}, which looks like TEST`);
if (apply && !stage && confirmHost !== process.env.DB_HOST) refuse(`--apply on the .env database needs --confirm-host <DB_HOST> (or use --stage): this run is connected to ${host}.`);
if (!process.env.GEMINI_API_KEY) refuse('GEMINI_API_KEY is not set (.env).');

const { getPool, closePool } = require('../src/db');
const P = require('../src/services/packing-list-check');
const D = require('../src/services/packing-description-match');
const { recordAuditStrict } = require('../src/lib/audit');

const parse = v => (typeof v === 'string' ? (() => { try { return JSON.parse(v); } catch { return null; } })() : v);

(async () => {
    const pool = getPool();
    const conn = await pool.getConnection();
    let lists = 0, asked = 0, matched = 0, written = 0;
    try {
        console.log(`DB_HOST ${host}  ${apply ? 'APPLY' : 'dry-run'}`);
        const [rows] = await conn.query(
            `SELECT * FROM packing_lists
              WHERE deleted_at IS NULL AND status = 'succeeded' AND superseded_by_id IS NULL ${onlyId ? 'AND id = ?' : ''}
              ORDER BY id`, onlyId ? [onlyId] : []);
        for (const row of rows) {
            const extracted = parse(row.extract_json);
            if (!extracted || !Array.isArray(extracted.lines)) continue;
            lists++;
            if (!again && extracted.lines.some(l => l.matchedJfCode)) { console.log(`#${row.id} already matched (use --again to ask again)`); continue; }
            let container;
            try { container = await P.resolveStoredContainer(conn, row); } catch (e) { console.log(`#${row.id} container not found: ${e.message}`); continue; }
            const documents = [{ packingListId: row.id, filename: row.filename, extracted }];
            const before = await P.buildComparison(conn, { container, supplierKey: row.supplier_key, documents });
            const q = D.questionOf(before, row.id);
            if (!q) continue;
            asked++;
            const kept = await D.matchByDescription(before, row.id, extracted);
            const label = `#${row.id} ${row.container_name || row.container_number || ''} · ${row.supplier_name || row.supplier_key}`;
            console.log(`\n${label}: ${q.rows.length} rows unplaced, ${q.lines.length} lines with nothing packed, ${kept.length} matched`);
            for (const k of kept) {
                const r = q.rows.find(x => x.key === k.row);
                const l = q.lines.find(x => x.jfCode === k.jfCode);
                console.log(`   "${(r.description || r.printedCode || '').slice(0, 70)}" ${r.cartons ?? '?'} ctn  =>  ${l.jfCode} "${(l.productName || '').slice(0, 50)}" ${l.cartons ?? '?'} ctn  (${k.reason})`);
            }
            matched += kept.length;
            if (!apply || !kept.length) continue;
            const after = await P.buildComparison(conn, { container, supplierKey: row.supplier_key, documents });
            // Only if nobody read the list again meanwhile.
            const [res] = await conn.query(
                `UPDATE packing_lists SET extract_json = ?, comparison_json = ?, discrepancy_count = ?, verdict = ?
                  WHERE id = ? AND analyzed_at <=> ? AND status = 'succeeded'`,
                [JSON.stringify(extracted), JSON.stringify(after), after.summary.discrepancyCount, after.summary.verdict, row.id, row.analyzed_at]);
            if (res.affectedRows !== 1) { console.log(`   NOT WRITTEN: #${row.id} changed while this ran`); continue; }
            await recordAuditStrict(conn, {
                entityType: 'packing_list', entityId: row.id, action: 'packing_list_matched_by_description', before: null,
                after: { matched: kept.map(k => ({ row: k.row, jfCode: k.jfCode, reason: k.reason })), ...after.summary }, userEmail: null,
            });
            written++;
        }
        console.log(`\nlists ${lists}, asked ${asked}, rows matched ${matched}${apply ? `, lists written ${written}` : ''}`);
        if (!apply) console.log(`Dry run. Re-run with ${stage ? `--stage ${stage} --apply` : '--apply --confirm-host <DB_HOST>'} to write.`);
    } finally {
        conn.release();
        await closePool();
    }
})().catch((e) => { console.error(e); process.exit(1); });
