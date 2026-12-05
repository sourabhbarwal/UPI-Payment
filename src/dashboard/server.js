'use strict';

const { randomUUID } = require('node:crypto');
const fs = require('node:fs/promises');
const path = require('node:path');
const { encode } = require('../utils/proto');

const STATIC_FILES = new Map([
  ['/', ['index.html', 'text/html; charset=utf-8']],
  ['/index.html', ['index.html', 'text/html; charset=utf-8']],
  ['/app.css', ['app.css', 'text/css; charset=utf-8']],
  ['/app.js', ['app.js', 'text/javascript; charset=utf-8']],
  ['/favicon.svg', ['favicon.svg', 'image/svg+xml']],
]);
const STATIC_ROOT = path.join(__dirname, '..', '..', 'public', 'dashboard');
const MAX_BODY_BYTES = 4096;
const MAX_AMOUNT_MINOR_UNITS = 100000000n;
const MAX_SIGNED_BIGINT = (1n << 63n) - 1n;
const TRANSACTION_QUERY = `
  SELECT transaction_id, payer_account_id, payee_account_id, amount::text AS amount,
         status, retry_count, failure_reason, debit_bank_ref, credit_bank_ref,
         created_at, updated_at
  FROM transactions
  ORDER BY created_at DESC
  LIMIT $1
`;

class HttpError extends Error {
  constructor(statusCode, message) {
    super(message);
    this.statusCode = statusCode;
  }
}

function parseAmountToMinorUnits(value) {
  if (typeof value !== 'string' || !/^(?:0|[1-9]\d{0,6})(?:\.\d{1,2})?$/.test(value)) {
    throw new HttpError(400, 'Enter an amount from ₹0.01 to ₹10,00,000 with up to two decimals.');
  }

  const [whole, fraction = ''] = value.split('.');
  const amount = BigInt(whole) * 100n + BigInt(fraction.padEnd(2, '0'));
  if (amount <= 0n || amount > MAX_AMOUNT_MINOR_UNITS || amount > MAX_SIGNED_BIGINT) {
    throw new HttpError(400, 'Enter an amount from ₹0.01 to ₹10,00,000.');
  }
  return amount.toString();
}

function setSecurityHeaders(response) {
  response.setHeader('X-Content-Type-Options', 'nosniff');
  response.setHeader('X-Frame-Options', 'DENY');
  response.setHeader('Referrer-Policy', 'no-referrer');
  response.setHeader(
    'Content-Security-Policy',
    "default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; base-uri 'none'; frame-ancestors 'none'; form-action 'self'",
  );
  response.setHeader('Cache-Control', 'no-store');
}

function sendJson(response, statusCode, payload) {
  response.writeHead(statusCode, { 'Content-Type': 'application/json; charset=utf-8' });
  response.end(JSON.stringify(payload));
}

async function readJsonBody(request) {
  const contentType = request.headers['content-type'] || '';
  if (contentType.split(';', 1)[0].trim().toLowerCase() !== 'application/json') {
    throw new HttpError(415, 'Content-Type must be application/json.');
  }

  const contentLength = Number(request.headers['content-length'] || 0);
  if (contentLength > MAX_BODY_BYTES) {
    request.resume();
    throw new HttpError(413, 'Request body is too large.');
  }

  const chunks = [];
  let size = 0;
  for await (const chunk of request) {
    size += chunk.length;
    if (size > MAX_BODY_BYTES) {
      request.resume();
      throw new HttpError(413, 'Request body is too large.');
    }
    chunks.push(chunk);
  }

  let body;
  try {
    body = JSON.parse(Buffer.concat(chunks).toString('utf8'));
  } catch {
    throw new HttpError(400, 'Request body must be valid JSON.');
  }
  if (!body || typeof body !== 'object' || Array.isArray(body)) {
    throw new HttpError(400, 'Request body must be a JSON object.');
  }
  return body;
}

async function serveStaticFile(response, pathname) {
  const file = STATIC_FILES.get(pathname);
  if (!file) {
    sendJson(response, 404, { error: 'Not found.' });
    return;
  }

  const [filename, contentType] = file;
  const contents = await fs.readFile(path.join(STATIC_ROOT, filename));
  response.writeHead(200, { 'Content-Type': contentType });
  response.end(contents);
}

function createDashboardServer({ pool, producer }) {
  if (!pool || typeof pool.query !== 'function') {
    throw new TypeError('A PostgreSQL pool is required.');
  }
  if (!producer || typeof producer.produceEvent !== 'function') {
    throw new TypeError('A Kafka producer is required.');
  }

  return require('node:http').createServer(async (request, response) => {
    setSecurityHeaders(response);

    try {
      const requestUrl = new URL(request.url, 'http://127.0.0.1');
      const { pathname } = requestUrl;

      if (request.method === 'GET' && pathname === '/api/health') {
        await pool.query('SELECT 1');
        sendJson(response, 200, { status: 'ready' });
        return;
      }

      if (request.method === 'GET' && pathname === '/api/transactions') {
        const rawLimit = requestUrl.searchParams.get('limit') || '50';
        if (!/^\d+$/.test(rawLimit)) {
          throw new HttpError(400, 'Transaction limit must be a whole number from 1 to 100.');
        }
        const limit = Number(rawLimit);
        if (!Number.isSafeInteger(limit) || limit < 1 || limit > 100) {
          throw new HttpError(400, 'Transaction limit must be a whole number from 1 to 100.');
        }
        const result = await pool.query(TRANSACTION_QUERY, [limit]);
        sendJson(response, 200, { transactions: result.rows });
        return;
      }

      if (request.method === 'POST' && pathname === '/api/payments') {
        const body = await readJsonBody(request);
        const amount = parseAmountToMinorUnits(body.amount);
        const transactionId = randomUUID();
        const paymentRequest = await encode('PaymentRequest', {
          transactionId,
          payerAccountId: 'demo-payer-account',
          payeeAccountId: 'demo-payee-account',
          amount,
          payerBankCode: 'SIM-PAYER',
          payeeBankCode: 'SIM-PAYEE',
        });

        await producer.produceEvent(
          transactionId,
          paymentRequest,
          'payment.request.v1',
        );
        sendJson(response, 202, { transactionId });
        return;
      }

      if (request.method === 'GET') {
        await serveStaticFile(response, pathname);
        return;
      }

      sendJson(response, 405, { error: 'Method not allowed.' });
    } catch (error) {
      if (response.headersSent) {
        response.destroy(error);
        return;
      }
      const statusCode = error instanceof HttpError ? error.statusCode : 500;
      if (statusCode >= 500) {
        console.error('Dashboard request failed:', error);
      }
      sendJson(response, statusCode, {
        error: statusCode >= 500 ? 'The dashboard could not complete this request.' : error.message,
      });
    }
  });
}

module.exports = { createDashboardServer, parseAmountToMinorUnits };
