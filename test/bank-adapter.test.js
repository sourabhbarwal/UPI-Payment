'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { BankAdapter } = require('../src/simulator/bankAdapter');
const { encode, decode } = require('../src/utils/proto');

test('bank adapter returns a protobuf response for simulated debit requests', async () => {
  let produced;
  const adapter = new BankAdapter({
    produceEvent: async (key, value, topic) => { produced = { key, value, topic }; },
  });
  const value = await encode('BankRequest', {
    transactionId: 'sim-txn-1',
    payerAccountId: 'payer',
    payeeAccountId: 'payee',
    amount: 100,
    bankCode: 'SIM-BANK',
    instructionId: 'sim-txn-1_DEBIT',
    debit: {},
  });

  assert.equal(await adapter.handleMessage({ message: { value } }), true);
  assert.equal(produced.key, 'sim-txn-1');
  assert.equal(produced.topic, 'bank.response.v1');
  const response = await decode('BankResponse', produced.value);
  assert.equal(response.type, 'DEBIT');
  assert.equal(response.success, true);
  assert.match(response.bankReferenceId, /^SIM-DEBIT-/);
});

test('bank adapter can simulate a configured credit decline', async () => {
  let produced;
  const adapter = new BankAdapter({
    produceEvent: async (_key, value) => { produced = value; },
  }, { creditFailures: 1 });
  const firstValue = await encode('BankRequest', {
    transactionId: 'sim-txn-1',
    payerAccountId: 'payer',
    payeeAccountId: 'payee',
    amount: 100,
    bankCode: 'SIM-BANK',
    instructionId: 'sim-txn-1_CREDIT',
    credit: {},
  });
  const retryValue = await encode('BankRequest', {
    transactionId: 'sim-txn-1',
    payerAccountId: 'payer',
    payeeAccountId: 'payee',
    amount: 100,
    bankCode: 'SIM-BANK',
    instructionId: 'sim-txn-1_RETRY_1',
    credit: {},
  });

  await adapter.handleMessage({ message: { value: firstValue } });
  assert.equal((await decode('BankResponse', produced)).success, false);

  await adapter.handleMessage({ message: { value: retryValue } });
  assert.equal((await decode('BankResponse', produced)).success, true);
});

test('bank adapter reuses a response for a duplicate instruction id', async () => {
  const produced = [];
  const adapter = new BankAdapter({
    produceEvent: async (_key, value) => { produced.push(value); },
  }, { creditFailures: 1 });
  const value = await encode('BankRequest', {
    transactionId: 'sim-txn-1',
    payerAccountId: 'payer',
    payeeAccountId: 'payee',
    amount: 100,
    bankCode: 'SIM-BANK',
    instructionId: 'sim-txn-1_CREDIT',
    credit: {},
  });

  await adapter.handleMessage({ message: { value } });
  await adapter.handleMessage({ message: { value } });

  assert.equal(produced[0].equals(produced[1]), true);
  assert.equal((await decode('BankResponse', produced[1])).success, false);
});
