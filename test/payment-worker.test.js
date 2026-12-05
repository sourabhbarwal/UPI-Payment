'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { newPaymentWorker } = require('../src/workers/paymentReqWorker');
const { encode } = require('../src/utils/proto');

async function createHarness({ processPayment, publishToDLQ }) {
  let handler;
  const consumer = {
    async run(messageHandler) {
      handler = messageHandler;
    },
  };
  const worker = newPaymentWorker(
    consumer,
    { produceEvent: publishToDLQ },
    { newTransaction: processPayment },
  );
  await worker.startConsumingPaymentRequest(new AbortController().signal);

  return async (value) => handler({
    topic: 'payment.request.v1',
    partition: 0,
    message: { key: Buffer.from('txn-1'), value, offset: '7' },
  });
}

test('payment worker does not acknowledge malformed messages when DLQ publish fails', async () => {
  const handle = await createHarness({
    processPayment: async () => assert.fail('invalid payment must not be processed'),
    publishToDLQ: async () => { throw new Error('Kafka unavailable'); },
  });

  assert.equal(await handle(Buffer.from([0xff])), false);
});

test('payment worker acknowledges malformed messages only after DLQ publish succeeds', async () => {
  let published = false;
  const handle = await createHarness({
    processPayment: async () => assert.fail('invalid payment must not be processed'),
    publishToDLQ: async () => { published = true; },
  });

  assert.equal(await handle(Buffer.from([0xff])), true);
  assert.equal(published, true);
});

test('payment worker leaves transient failures unacknowledged for retry', async () => {
  const value = await encode('PaymentRequest', {
    transactionId: 'txn-1',
    payerAccountId: 'payer',
    payeeAccountId: 'payee',
    amount: 10,
    payerBankCode: 'BANK1',
    payeeBankCode: 'BANK2',
  });
  let transactionArguments;
  const handle = await createHarness({
    processPayment: async (...args) => {
      transactionArguments = args;
      throw new Error('database unavailable');
    },
    publishToDLQ: async () => assert.fail('first transient failure must be retried'),
  });

  assert.equal(await handle(value), false);
  assert.equal(transactionArguments[3], '10');
});
