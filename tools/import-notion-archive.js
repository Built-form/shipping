'use strict';

// The ONE-OFF import of the Notion database "Import (Container)" into the
// Notion archive (docs/notion-archive.md; src/lib/notion-archive.js). It
// copies each numbered container and each file on its page into the two
// notion_archive_* tables and the PO bucket, under notion-archive/. It reads
// Notion and never writes to it. It touches no other table.
//
//   NOTION_TOKEN=… node tools/import-notion-archive.js --stage test                       dry run: what would be copied
//   NOTION_TOKEN=… node tools/import-notion-archive.js --stage test --only 312,304 --apply  copy two containers
//   NOTION_TOKEN=… node tools/import-notion-archive.js --stage dev --apply                copy everything (production)
//
// --stage picks the database and the bucket the way serverless.yml does (dev is
// PRODUCTION: secret shipping/prod, bucket shipping-purchase-orders-dev), with
// the AWS CLI's credentials, as tools/migrate.js does. The token is read from
// NOTION_TOKEN only, and is never printed or stored.
//
// Safe to run again: a container is known by its Notion page and a file by its
// Notion block, each file has one fixed place in the bucket, and a row that
// exists is never changed. A run that stopped half way is finished by running
// it again.
//
// The MRN of a customs report is read off its own text with `pdftotext`
// (Poppler; Git for Windows has it). Without it on the PATH, --apply refuses,
// unless --no-mrn is given.
//
// Exit codes: 0 done, 1 some files failed (run it again), 2 refused.

const fs = require('fs');
const os = require('os');
const path = require('path');
const { execFileSync } = require('child_process');
const mysql = require('mysql2/promise');
const { S3Client, PutObjectCommand, HeadBucketCommand } = require('@aws-sdk/client-s3');
const A = require('../src/lib/notion-archive');

const NOTION_DATABASE = '22a83f0a8b51809eb7a9d52af0491846';
const NOTION_VERSION = '2022-06-28';
// serverless.yml custom.envNames: the production stack is stage "dev".
const ENV_NAMES = { dev: 'prod', test: 'test' };
const REGION = process.env.AWS_REGION || 'eu-north-1';
const MAX_FILE_BYTES = 200 * 1024 * 1024;
const WORKERS = 3; // Notion allows about three requests a second.

class Refusal extends Error {}
const refuse = (msg) => { throw new Refusal(msg); };
const arg = (name) => { const i = process.argv.indexOf(name); return i >= 0 ? process.argv[i + 1] : null; };
const flag = name => process.argv.includes(name);

const opts = {
    stage: arg('--stage'),
    apply: flag('--apply'),
    only: (arg('--only') || '').split(',').map(s => Number(s.trim())).filter(n => Number.isSafeInteger(n) && n > 0),
    noMrn: flag('--no-mrn'),
    databaseId: arg('--database-id') || NOTION_DATABASE,
};

// ── Notion (read only) ──────────────────────────────────────────────────

const sleep = ms => new Promise(r => setTimeout(r, ms));
async function notion(method, url, body) {
    for (let attempt = 0; attempt < 8; attempt++) {
        const r = await fetch(`https://api.notion.com/v1${url}`, {
            method,
            headers: { Authorization: `Bearer ${process.env.NOTION_TOKEN}`, 'Notion-Version': NOTION_VERSION, 'Content-Type': 'application/json' },
            body: body ? JSON.stringify(body) : undefined,
        });
        if (r.status === 429 || r.status >= 500) { await sleep(1200 * (attempt + 1)); continue; }
        const json = await r.json();
        if (!r.ok) throw new Error(`Notion ${r.status} ${json.code || ''}`.trim());
        return json;
    }
    throw new Error('Notion kept refusing (rate limit or outage)');
}
const plain = rich => (rich || []).map(t => t.plain_text).join('').trim();

async function childrenOf(blockId) {
    const out = [];
    let cursor = null;
    do {
        const page = await notion('GET', `/blocks/${blockId}/children?page_size=100${cursor ? `&start_cursor=${cursor}` : ''}`);
        out.push(...page.results);
        cursor = page.has_more ? page.next_cursor : null;
    } while (cursor);
    return out;
}

const FILE_BLOCKS = new Set(['file', 'pdf', 'image', 'video', 'audio']);
const nameFromUrl = (url) => { try { return decodeURIComponent(new URL(url).pathname.split('/').pop()); } catch { return null; } };

/** A page's blocks, flat and in order, as planPage reads them. A sub-page's and
 *  a toggle's blocks stand where it stood. `seen`: what else the page holds. */
async function blocksOf(blockId, seen, depth = 0) {
    const out = [];
    for (const b of await childrenOf(blockId)) {
        if (/^heading_[123]$/.test(b.type)) {
            out.push({ kind: 'heading', text: plain(b[b.type].rich_text) });
        } else if (FILE_BLOCKS.has(b.type)) {
            const f = b[b.type];
            const url = f.type === 'file' ? f.file.url : f.type === 'external' ? f.external.url : null;
            out.push({ kind: 'file', id: b.id, name: f.name || (url ? nameFromUrl(url) : null), created: b.created_time, external: f.type !== 'file' });
        } else if (b.type === 'child_database') {
            seen.databases.push(b.child_database.title || 'untitled');
        } else if (b.type !== 'child_page' && b[b.type] && b[b.type].rich_text) {
            out.push({ kind: 'text', text: plain(b[b.type].rich_text) });
        }
        if (b.has_children && b.type !== 'child_database' && depth < 4) out.push(...await blocksOf(b.id, seen, depth + 1));
    }
    return out;
}

const PEOPLE = p => (p.people || []).map(x => x.name || x.id);
/** The page's other columns, as they were: kept, not shown. */
function propertiesOf(props) {
    const out = {};
    for (const [name, p] of Object.entries(props)) {
        const key = name.trim();
        if (p.type === 'checkbox') out[key] = p.checkbox;
        else if (p.type === 'date') out[key] = p.date ? p.date.start : null;
        else if (p.type === 'people') out[key] = PEOPLE(p);
        else if (p.type === 'select') out[key] = p.select ? p.select.name : null;
        else if (p.type === 'status') out[key] = p.status ? p.status.name : null;
        else if (p.type === 'multi_select') out[key] = p.multi_select.map(o => o.name);
        else if (p.type === 'number') out[key] = p.number;
        else if (p.type === 'title') out[key] = plain(p.title);
        else if (p.type === 'rich_text') out[key] = plain(p.rich_text);
    }
    return out;
}

async function readNotion() {
    const rows = [];
    let cursor = null;
    do {
        const page = await notion('POST', `/databases/${opts.databaseId}/query`, { page_size: 100, ...(cursor ? { start_cursor: cursor } : {}) });
        rows.push(...page.results);
        cursor = page.has_more ? page.next_cursor : null;
    } while (cursor);
    const title = props => Object.values(props).find(p => p.type === 'title');
    const of = (props, name) => Object.entries(props).find(([k]) => k.trim() === name)?.[1];
    return rows.map((r) => {
        const p = r.properties;
        return {
            pageId: r.id,
            created: r.created_time,
            container: plain(title(p)?.title),
            internal: of(p, 'Internal Container Number')?.number ?? null,
            entity: (of(p, 'JFA/HW')?.multi_select || []).map(o => o.name),
            portDate: of(p, 'Import Date to Port')?.date?.start ?? null,
            properties: propertiesOf(p),
        };
    });
}

// ── The target ──────────────────────────────────────────────────────────

function resolveTarget() {
    if (!opts.stage || !ENV_NAMES[opts.stage]) refuse('give --stage test or --stage dev (dev is production)');
    const secretId = `shipping/${ENV_NAMES[opts.stage]}`;
    let secret;
    try {
        secret = JSON.parse(execFileSync('aws', [
            'secretsmanager', 'get-secret-value', '--region', REGION, '--secret-id', secretId, '--query', 'SecretString', '--output', 'text',
        ], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] }));
    } catch (e) {
        refuse(`could not read secret ${secretId} with the AWS CLI: ${String(e.stderr || e.message).trim()}`);
    }
    const t = {
        host: secret.DB_HOST, user: secret.DB_USER, password: secret.DB_PASSWORD, database: secret.DB_NAME, port: Number(secret.DB_PORT || 3306),
        bucket: `shipping-purchase-orders-${opts.stage}`,
    };
    if (!t.host || !t.database) refuse(`no database host or name in ${secretId}`);
    const looksTest = /test/i.test(t.host) || /test/i.test(t.database);
    if (opts.stage === 'test' && !looksTest) refuse(`stage test resolved to ${t.host}/${t.database}, which does not look like the TEST instance`);
    if (opts.stage === 'dev' && looksTest) refuse(`stage dev (production) resolved to ${t.host}/${t.database}, which looks like TEST`);
    return t;
}

function hasPdftotext() {
    try { execFileSync('pdftotext', ['-v'], { stdio: 'ignore' }); return true; } catch (e) { return e.code !== 'ENOENT'; }
}

/** A PDF's text, or '' when it has none or cannot be read. */
function pdfText(bytes, dir, n) {
    const file = path.join(dir, `f${n}.pdf`);
    fs.writeFileSync(file, bytes);
    try {
        return execFileSync('pdftotext', ['-layout', file, '-'], { maxBuffer: 64 * 1024 * 1024, stdio: ['ignore', 'pipe', 'ignore'] }).toString();
    } catch {
        return '';
    } finally {
        fs.rmSync(file, { force: true });
    }
}

// ── The run ─────────────────────────────────────────────────────────────

async function main() {
    if (!process.env.NOTION_TOKEN) refuse('set NOTION_TOKEN (the Notion integration token); it is never printed or stored');
    const target = resolveTarget();
    const canReadMrn = hasPdftotext();
    if (opts.apply && !canReadMrn && !opts.noMrn) refuse('pdftotext is not on the PATH, so no MRN could be read. Install Poppler, or pass --no-mrn to import without MRNs.');

    console.log(`Target: stage ${opts.stage}${opts.stage === 'dev' ? ' (PRODUCTION)' : ''}, database ${target.database} on ${target.host}, bucket ${target.bucket}`);
    console.log(opts.apply ? 'APPLY: files are copied and rows are written.' : 'Dry run: nothing is copied or written. Add --apply to do it.');

    console.log('Reading Notion…');
    const all = await readNotion();
    const numbered = all.map(r => ({ row: r, container: A.containerOf(r) })).filter(x => x.container);
    const unnumbered = all.length - numbered.length;
    const wanted = numbered.filter(x => !opts.only.length || opts.only.includes(x.container.internalNumber))
        .sort((a, b) => b.container.internalNumber - a.container.internalNumber);
    if (opts.only.length) {
        const missing = opts.only.filter(n => !wanted.some(x => x.container.internalNumber === n));
        if (missing.length) refuse(`--only names numbers Notion does not have: ${missing.join(', ')}`);
    }

    // Each page's blocks, a few pages at a time.
    const seen = { databases: [] };
    let next = 0;
    await Promise.all(Array.from({ length: WORKERS }, async () => {
        while (next < wanted.length) {
            const x = wanted[next++];
            x.plan = A.planPage(await blocksOf(x.row.pageId, seen));
        }
    }));

    const conn = await mysql.createConnection({
        host: target.host, user: target.user, password: target.password, database: target.database, port: target.port,
        ssl: { rejectUnauthorized: false }, timezone: 'Z',
    });
    const s3 = new S3Client({ region: REGION });
    const failed = [];
    const count = { containers: 0, containersKept: 0, files: 0, filesKept: 0, bytes: 0, mrn: 0, cds: 0 };
    const byType = {};
    try {
        let tables = true;
        let havePages = new Map();
        let haveBlocks = new Set();
        try {
            havePages = new Map((await conn.query('SELECT id, notion_page_id FROM notion_archive_containers'))[0].map(r => [r.notion_page_id, Number(r.id)]));
            haveBlocks = new Set((await conn.query('SELECT notion_block_id FROM notion_archive_files'))[0].map(r => r.notion_block_id));
        } catch (e) {
            if (e.errno !== 1146) throw e;
            tables = false;
            if (opts.apply) refuse(`the archive tables are not in ${target.database} yet: run  node tools/migrate.js --stage ${opts.stage} --apply  first`);
        }
        if (opts.apply) {
            try { await s3.send(new HeadBucketCommand({ Bucket: target.bucket })); } catch (e) { refuse(`bucket ${target.bucket} cannot be reached with these AWS credentials (${e.name})`); }
        }

        const todo = [];
        for (const x of wanted) {
            const c = x.container;
            if (havePages.has(c.notionPageId)) count.containersKept++; else count.containers++;
            for (const f of x.plan.files) {
                if (haveBlocks.has(f.blockId)) { count.filesKept++; continue; }
                byType[f.type] = (byType[f.type] || 0) + 1;
                todo.push({ x, f });
            }
            for (const s of x.plan.skipped) failed.push(`${c.internalNumber}: ${s.name || s.blockId} is ${s.reason}, so it was not copied`);
        }
        count.files = todo.length;

        console.log(`Notion: ${all.length} rows, ${numbered.length} with a number of ours, ${unnumbered} without (left out).`);
        console.log(`This run: ${wanted.length} containers (${count.containers} new, ${count.containersKept} already here), ${count.files} files to copy, ${count.filesKept} already here.`);
        console.log(`By type: ${Object.entries(byType).sort((a, b) => b[1] - a[1]).map(([t, n]) => `${t} ${n}`).join(', ') || 'none'}`);
        const notes = wanted.reduce((n, x) => n + x.plan.notes.length, 0);
        console.log(`Notes typed in the pages: ${notes}. Databases inside pages (not copied): ${seen.databases.length}.`);
        if (!tables) console.log(`The archive tables are not in ${target.database} yet (the migration has not run), so everything counts as new.`);
        if (!canReadMrn) console.log('pdftotext is not on the PATH: no MRN would be read.');
        if (!opts.apply) return;

        // Containers first: a file needs its container's id.
        for (const x of wanted) {
            const c = x.container;
            if (havePages.has(c.notionPageId)) continue;
            await conn.query(
                `INSERT IGNORE INTO notion_archive_containers
                    (notion_page_id, internal_number, container_number, entity, port_date, notes, properties_json, notion_created_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
                [c.notionPageId, c.internalNumber, c.containerNumber, c.entity, c.portDate, x.plan.notes.join('\n') || null,
                    JSON.stringify(x.row.properties), c.notionCreatedAt],
            );
            const [[row]] = await conn.query('SELECT id FROM notion_archive_containers WHERE notion_page_id = ?', [c.notionPageId]);
            havePages.set(c.notionPageId, Number(row.id));
        }

        const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'notion-archive-'));
        let at = 0;
        let done = 0;
        try {
            await Promise.all(Array.from({ length: WORKERS }, async () => {
                while (at < todo.length) {
                    const n = at++;
                    const { x, f } = todo[n];
                    const c = x.container;
                    try {
                        // A Notion link lasts an hour: asked for just before it is used.
                        const block = await notion('GET', `/blocks/${f.blockId}`);
                        const url = block[block.type]?.file?.url;
                        if (!url) throw new Error('Notion gave no link to the file');
                        const got = await fetch(url);
                        if (!got.ok) throw new Error(`the file store answered ${got.status}`);
                        const bytes = Buffer.from(await got.arrayBuffer());
                        if (!bytes.length) throw new Error('the file is empty');
                        if (bytes.length > MAX_FILE_BYTES) throw new Error(`the file is ${bytes.length} bytes, more than this tool copies`);

                        const contentType = A.contentTypeOf(f.name, bytes);
                        let { type } = f;
                        let mrn = null;
                        if (type === 'customs_file') {
                            count.cds++;
                            if (canReadMrn && !opts.noMrn && contentType === 'application/pdf') {
                                const read = A.customsRead(pdfText(bytes, tmp, n));
                                ({ type, mrn } = read);
                                if (mrn) count.mrn++;
                            }
                        }
                        const key = A.s3Key(c.internalNumber, f.blockId, f.name);
                        await s3.send(new PutObjectCommand({ Bucket: target.bucket, Key: key, Body: bytes, ContentType: contentType }));
                        const created = /^(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2}:\d{2})/.exec(f.created || '');
                        await conn.query(
                            `INSERT IGNORE INTO notion_archive_files
                                (container_id, notion_block_id, type, section_label, filename, s3_key, content_type, file_size, mrn, position, notion_created_at)
                             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
                            [havePages.get(c.notionPageId), f.blockId, type, f.sectionLabel ? f.sectionLabel.slice(0, 255) : null, f.name.slice(0, 255), key,
                                contentType, bytes.length, mrn, f.position, created ? `${created[1]} ${created[2]}` : null],
                        );
                        count.bytes += bytes.length;
                    } catch (e) {
                        failed.push(`${c.internalNumber}: ${f.name} was not copied (${e.message})`);
                    }
                    if (++done % 100 === 0) console.log(`  ${done} of ${todo.length}…`);
                }
            }));
        } finally {
            fs.rmSync(tmp, { recursive: true, force: true });
        }
        const copied = todo.length - failed.filter(line => line.includes('was not copied (')).length;
        console.log(`Copied ${copied} of ${todo.length} files, ${(count.bytes / 1048576).toFixed(1)} MB. Customs papers: ${count.cds}, with an MRN read: ${count.mrn}.`);
    } finally {
        await conn.end();
        if (failed.length) {
            console.log(`\n${failed.length} to look at:`);
            for (const line of failed) console.log(`  ${line}`);
        }
    }
    if (failed.some(line => line.includes('was not copied ('))) process.exitCode = 1;
}

main().catch((e) => {
    if (e instanceof Refusal) { console.error(`Refused: ${e.message}`); process.exit(2); }
    // The message only: a stack can carry a query's values.
    console.error(`Failed: ${e.message}`);
    process.exit(1);
});
