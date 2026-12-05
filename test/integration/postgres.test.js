'use strict';

require('dotenv').config();

const test = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { getPool, endPool } = require('../../src/repositories/db');
const { newQuerier } = require('../../src/repositories/queries');
const { newOutboxService } = require('../../src/services/outboxService');
const { newTransactionService } = require('../../src/services/transactionService');

const enabled = process.env.RUN_INTEGRATION_TESTS === '1';

test('PostgreSQL claims outbox rows exclusively and recovers expired leases', {
  skip: !enabled,
}, async () => {
  const pool = getPool();
  const repo = newQuerier(pool);
  const suffix = randomUUID();
  const outboxKey = `integration-${suffix}`;
  const firstClaim = `worker-a-${suffix}`;
  const secondClaim = `worker-b-${suffix}`;

  try {
    await pool.query(
      `INSERT INTO outbox (outbox_key, transaction_id, topic, payload, status)
       VALUES ($1, $2, 'integration.test', $3, 'PENDING')`,
      [outboxKey, suffix, Buffer.from('integration')],
    );

    const claimedByFirst = await repo.claimPendingOutboxEntries(firstClaim);
    assert.equal(claimedByFirst.some((row) => row.outbox_key === outboxKey), true);

    const claimedBySecond = await repo.claimPendingOutboxEntries(secondClaim);
    assert.equal(claimedBySecond.some((row) => row.outbox_key === outboxKey), false);

    await pool.query(
      `UPDATE outbox
       SET lease_until = NOW() - INTERVAL '1 second'
       WHERE outbox_key = $1 AND claim_token = $2`,
      [outboxKey, firstClaim],
    );

    const recovered = await repo.claimPendingOutboxEntries(secondClaim);
    assert.equal(recovered.some((row) => row.outbox_key === outboxKey), true);
    assert.equal(
      await repo.updateOutboxStatus({
        outboxKey,
        status: 'SENT',
        claimToken: firstClaim,
      }),
      0,
    );
    assert.equal(
      await repo.updateOutboxStatus({
        outboxKey,
        status: 'SENT',
        claimToken: secondClaim,
      }),
      1,
    );
  } finally {
    await pool.query('DELETE FROM outbox WHERE outbox_key = $1', [outboxKey]);
    await endPool();
  }
});

test('duplicate bank responses do not repeat transaction side effects', {
  skip: !enabled,
}, async () => {
  const pool = getPool();
  const repo = newQuerier(pool);
  const outboxService = newOutboxService(repo);
  const service = newTransactionService(repo, pool, {}, outboxService);
  const transactionId = `integration-${randomUUID()}`;
  const bankReferenceId = `bank-ref-${randomUUID()}`;

  try {
    await pool.query(
      `INSERT INTO transactions (
         transaction_id, payer_account_id, payee_account_id, amount, status,
         payer_bank_code, payee_bank_code
       ) VALUES ($1, 'payer', 'payee', 100, 'DEBIT_PENDING', 'SIM-PAYER', 'SIM-PAYEE')`,
      [transactionId],
    );

    await service.processBankResponse(
      transactionId,
      bankReferenceId,
      true,
      '',
      'DEBIT',
    );
    await service.processBankResponse(
      transactionId,
      bankReferenceId,
      true,
      '',
      'DEBIT',
    );

    const state = await pool.query(
      'SELECT status FROM transactions WHERE transaction_id = $1',
      [transactionId],
    );
    const outbox = await pool.query(
      'SELECT outbox_key FROM outbox WHERE transaction_id = $1',
      [transactionId],
    );
    const inbox = await pool.query(
      'SELECT count(*)::int AS count FROM bank_response_inbox WHERE transaction_id = $1',
      [transactionId],
    );

    assert.equal(state.rows[0].status, 'CREDIT_PENDING');
    assert.equal(outbox.rowCount, 1);
    assert.equal(inbox.rows[0].count, 1);
  } finally {
    await pool.query('DELETE FROM outbox WHERE transaction_id = $1', [transactionId]);
    await pool.query('DELETE FROM bank_response_inbox WHERE transaction_id = $1', [transactionId]);
    await pool.query('DELETE FROM transactions WHERE transaction_id = $1', [transactionId]);
    await endPool();
  }
});
