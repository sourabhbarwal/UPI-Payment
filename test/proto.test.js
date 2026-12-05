'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { encode, decode } = require('../src/utils/proto');

test('protobuf int64 values decode to exact decimal strings', async () => {
  const payment = {
    transactionId: 'large-amount',
    payerAccountId: 'payer',
    payeeAccountId: 'payee',
    amount: '9007199254740993',
    payerBankCode: 'SIM-PAYER',
    payeeBankCode: 'SIM-PAYEE',
  };

  const encoded = await encode('PaymentRequest', payment);
  const decoded = await decode('PaymentRequest', encoded);

  assert.equal(decoded.amount, '9007199254740993');
});
