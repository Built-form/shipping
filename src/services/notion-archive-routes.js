'use strict';

// The Notion archive on ShipLine's Files page (docs/notion-archive.md): the
// containers and papers kept in Notion before ShipLine held them, copied in
// once by tools/import-notion-archive.js.
//
//   GET /api/v1/files/archive
//          every archive container and file:
//          { generatedAt, archive, files, unavailable }
//          Each file has the shape of a file of GET /api/v1/files, with one
//          link, to its archive container. Before the migration has run:
//          empty, with unavailable [{ source: 'notion', reason: 'NOT_SET_UP' }].
//   GET /api/v1/files/notion/:id/link[?disposition=inline|attachment][&purpose=bundle]
//          a five-minute link to one file: { url, filename, contentType,
//          expiresAt, changed }. The same address and answer as the Files
//          routes' link, so the page opens an archive file as any other.
//
// Both only read, and only the two notion_archive_* tables. Apart from the
// Files routes on purpose: the live list is built and weighed without the
// archive, so the archive can never push it over Lambda's limit or fail it.
//
// MUST be registered BEFORE registerFileRoutes (orders.js): the Files routes'
// /api/v1/files/:source/:id/link would take `notion` for a source it does not
// know. Authed through the greedy /api/v1/{proxy+} route, as every read of
// these documents is. Every refusal carries `error` and `code`: ShipLine takes
// a 404 without `error` for a route that is not deployed.

const { GetObjectCommand, HeadObjectCommand } = require('@aws-sdk/client-s3');
const { getSignedUrl } = require('@aws-sdk/s3-request-presigner');
const A = require('../lib/notion-archive');
const { MAX_INDEX_BYTES, sourceFailure } = require('../lib/files');
const { INLINE_TYPES, baseType, contentDisposition, viewResponseParams } = require('../lib/qc-file-types');

const LINK_SECONDS = 300;
const isMissing = e => Boolean(e) && (e.name === 'NoSuchKey' || e.name === 'NotFound' || (e.$metadata && e.$metadata.httpStatusCode === 404));

class Refusal extends Error {
    constructor(status, code, error) {
        super(error);
        this.status = status;
        this.body = { error, code };
    }
}

function registerNotionArchiveRoutes(app, deps) {
    const {
        withConnection, s3, poBucket, log,
        ready = async () => {},
        now = () => Date.now(),
        maxBytes = MAX_INDEX_BYTES,
    } = deps;

    const route = (label, fn) => async (req, res) => {
        res.set('Cache-Control', 'no-store');
        try {
            await ready();
            await fn(req, res);
        } catch (e) {
            if (e instanceof Refusal) {
                if (e.status >= 500) log.error(`[${label}]`, e.body.code, e.body.error);
                return res.status(e.status).json(e.body);
            }
            log.error(`[${label}]`, e);
            res.status(500).json({ error: 'An internal error occurred.', code: 'INTERNAL' });
        }
    };

    app.get('/api/v1/files/archive', route('GET /files/archive', async (req, res) => {
        const started = now();
        let rows = { containers: [], files: [] };
        const unavailable = [];
        try {
            rows = await withConnection(async (conn) => {
                const [containers] = await conn.query(A.CONTAINERS_SQL);
                const [files] = await conn.query(A.FILES_SQL);
                return { containers, files };
            });
        } catch (e) {
            const reason = sourceFailure(e);
            if (!reason) throw e;
            // The code only: an error's message can quote what it was reading.
            if (reason !== 'NOT_SET_UP') log.error('[GET /files/archive] the archive could not be read', { reason, errno: e.errno, code: e.code });
            unavailable.push({ source: 'notion', reason });
        }
        const text = JSON.stringify(A.buildArchive({ ...rows, unavailable, now: started }));
        const bytes = Buffer.byteLength(text);
        log.info('[GET /files/archive]', { bytes, ms: now() - started, containers: rows.containers.length, files: rows.files.length, unavailable });
        if (bytes > maxBytes) throw new Refusal(503, 'INDEX_TOO_LARGE', 'The archive list has grown too large to send in one piece.');
        // The type is set by hand, as GET /files does: text is sent as HTML
        // otherwise, and HTML is not base64 on its way out of Lambda.
        res.status(200).type('application/json').send(text);
    }));

    app.get('/api/v1/files/notion/:id/link', route('GET /files/notion/:id/link', async (req, res) => {
        const { part, disposition = 'inline', purpose } = req.query;
        if (purpose !== undefined && purpose !== 'bundle') throw new Refusal(400, 'BAD_PURPOSE', 'purpose can only be bundle.');
        const id = /^[1-9]\d*$/.test(req.params.id) ? Number(req.params.id) : NaN;
        if (!Number.isSafeInteger(id)) throw new Refusal(400, 'BAD_ID', 'That is not a file id.');
        if (part !== undefined) throw new Refusal(400, 'BAD_PART', 'This file has no CSV.');
        if (disposition !== 'inline' && disposition !== 'attachment') throw new Refusal(400, 'BAD_DISPOSITION', 'disposition is inline or attachment.');

        let rows;
        try {
            [rows] = await withConnection(conn => conn.query(A.ONE_SQL, [id]));
        } catch (e) {
            const reason = sourceFailure(e);
            if (reason !== 'NOT_SET_UP' && reason !== 'NO_ACCESS') throw e;
            throw new Refusal(503, 'SOURCE_UNAVAILABLE', 'The archive cannot be read on this server.');
        }
        const target = A.targetOf(rows[0] || null);
        if (!target) throw new Refusal(404, 'NOT_FOUND', 'File not found in the archive.');
        if (!poBucket) throw new Refusal(500, 'NOT_CONFIGURED', 'The bucket this file is in is not configured on this server (PO_DOCS_BUCKET).');

        // No connection is held from here on.
        try {
            await s3.send(new HeadObjectCommand({ Bucket: poBucket, Key: target.key }));
        } catch (e) {
            if (isMissing(e)) throw new Refusal(410, 'GONE', 'This file is no longer stored.');
            log.error('[GET /files/notion/:id/link] storage check failed', { id, error: e.name, status: e.$metadata ? e.$metadata.httpStatusCode : null });
            res.status(502).json({ error: 'The file store could not be reached. Try again.', code: 'STORAGE_ERROR' });
            return;
        }

        // The type is ours to say, never the one stored with the object: a type
        // that is not known to be safe to show is downloaded instead.
        const type = baseType(target.type);
        const view = (purpose === 'bundle' || disposition === 'attachment') && INLINE_TYPES.has(type)
            ? { ResponseContentType: type, ResponseContentDisposition: contentDisposition('attachment', target.name) }
            : viewResponseParams(target.name, target.type);
        const url = await getSignedUrl(s3, new GetObjectCommand({
            Bucket: poBucket, Key: target.key, ...view, ResponseCacheControl: 'private, no-store',
        }), { expiresIn: LINK_SECONDS });
        res.json({
            url,
            filename: target.name,
            contentType: target.type,
            expiresAt: new Date(now() + LINK_SECONDS * 1000).toISOString(),
            // Nobody but the import ever writes these files.
            changed: false,
        });
    }));
}

module.exports = { registerNotionArchiveRoutes };
