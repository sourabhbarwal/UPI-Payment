'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { createDashboardServer, parseAmountToMinorUnits } = require('../src/dashboard/server');
const { decode } = require('../src/utils/proto');

async function withServer(options, callback) {
  const server = createDashboardServer(options);
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  const address = server.address();
  try {
    await callback(`http://127.0.0.1:${address.port}`);
  } finally {
    await new Promise((resolve, reject) => {
      server.close((error) => (error ? reject(error) : resolve()));
    });
  }
}

test('dashboard converts valid INR amounts to exact minor units', () => {
  assert.equal(parseAmountToMinorUnits('1'), '100');
  assert.equal(parseAmountToMinorUnits('0.01'), '1');
  assert.equal(parseAmountToMinorUnits('250.5'), '25050');
  assert.equal(parseAmountToMinorUnits('1000000.00'), '100000000');
});

test('dashboard rejects invalid or out-of-range INR amounts', () => {
  for (const amount of ['', '0', '0.00', '-1', '1.001', '1e2', '1000000.01', '01.00']) {
    assert.throws(() => parseAmountToMinorUnits(amount), /Enter an amount/);
  }
});

test('payment API publishes a protobuf request using only synthetic account details', async () => {
  const published = [];
  const pool = { query: async () => ({ rows: [] }) };
  const producer = {
    produceEvent: async (...args) => published.push(args),
  };

  await withServer({ pool, producer }, async (baseUrl) => {
    const response = await fetch(`${baseUrl}/api/payments`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ amount: '25.50' }),
    });
    const result = await response.json();

    assert.equal(response.status, 202);
    assert.match(result.transactionId, /^[0-9a-f-]{36}$/i);
    assert.equal(published.length, 1);
    assert.equal(published[0][0], result.transactionId);
    assert.equal(published[0][2], 'payment.request.v1');

    const payment = await decode('PaymentRequest', published[0][1]);
    assert.equal(payment.transactionId, result.transactionId);
    assert.equal(payment.amount, '2550');
    assert.equal(payment.payerAccountId, 'demo-payer-account');
    assert.equal(payment.payeeAccountId, 'demo-payee-account');
    assert.equal(payment.payerBankCode, 'SIM-PAYER');
    assert.equal(payment.payeeBankCode, 'SIM-PAYEE');
  });
});

test('payment API rejects invalid requests without publishing to Kafka', async () => {
  let published = false;
  const pool = { query: async () => ({ rows: [] }) };
  const producer = { produceEvent: async () => { published = true; } };

  await withServer({ pool, producer }, async (baseUrl) => {
    const invalidAmount = await fetch(`${baseUrl}/api/payments`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ amount: '0' }),
    });
    assert.equal(invalidAmount.status, 400);

    const wrongContentType = await fetch(`${baseUrl}/api/payments`, {
      method: 'POST',
      body: JSON.stringify({ amount: '25.00' }),
    });
    assert.equal(wrongContentType.status, 415);
    assert.equal(published, false);
  });
});

test('transaction API limits database reads and returns transaction records', async () => {
  let query;
  const transaction = {
    transaction_id: 'transaction-1',
    amount: '2500',
    status: 'CREDIT_SUCCESS',
  };
  const pool = {
    query: async (...args) => {
      query = args;
      return { rows: [transaction] };
    },
  };
  const producer = { produceEvent: async () => {} };

  await withServer({ pool, producer }, async (baseUrl) => {
    const response = await fetch(`${baseUrl}/api/transactions?limit=10`);
    const result = await response.json();

    assert.equal(response.status, 200);
    assert.deepEqual(result.transactions, [transaction]);
    assert.deepEqual(query[1], [10]);
    assert.match(query[0], /ORDER BY created_at DESC/);
    assert.equal(response.headers.get('x-content-type-options'), 'nosniff');
  });
});

test('dashboard serves the page and reports database readiness', async () => {
  const pool = { query: async () => ({ rows: [{ '?column?': 1 }] }) };
  const producer = { produceEvent: async () => {} };

  await withServer({ pool, producer }, async (baseUrl) => {
    const [page, health] = await Promise.all([
      fetch(baseUrl),
      fetch(`${baseUrl}/api/health`),
    ]);

    assert.equal(page.status, 200);
    assert.match(page.headers.get('content-type'), /text\/html/);
    assert.match(await page.text(), /Switchboard/);
    assert.deepEqual(await health.json(), { status: 'ready' });
  });
});
