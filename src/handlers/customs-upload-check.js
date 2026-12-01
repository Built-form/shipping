'use strict';

// Lambda jportal-customs-check-<env>: makes the AI report on a customs draft or
// entry a forwarder uploaded on the supplier portal, as soon as the portal's
// virus scan clears it (docs/customs-entry-check.md). Triggered by GuardDuty's
// scan result for files/fwd/* (rule in serverless.yml); nothing else invokes
// it. The work is in src/services/customs-entry-upload.js. It never loads
// orders.js. Lambda runs a failed event once more, which only helps a failure
// before the report's row is made: after that, the row is there and the second
// run leaves it alone.

require('dotenv').config();
const { S3Client } = require('@aws-sdk/client-s3');
const log = require('../lib/logger');
const { getPool } = require('../db');
const { createCustomsUploadChecker } = require('../services/customs-entry-upload');

let checker = null;

function build() {
    const pool = getPool();
    return createCustomsUploadChecker({
        pool,
        withConnection: async (fn) => {
            const conn = await pool.getConnection();
            try { return await fn(conn); } finally { conn.release(); }
        },
        s3: new S3Client({ region: process.env.AWS_REGION || 'eu-north-1' }),
        poBucket: process.env.PO_DOCS_BUCKET,
        log,
    });
}

async function handler(event, context) {
    if (!checker) checker = build();
    const remaining = context && typeof context.getRemainingTimeInMillis === 'function'
        ? context.getRemainingTimeInMillis()
        : 840 * 1000;
    const out = await checker.run(event, { deadline: Date.now() + remaining });
    log.info('[customs-upload-check] done', out);
    return out;
}

exports.handler = handler;
