'use strict';

require('dotenv').config();

const { loadConfig } = require('../src/config');
const { randomUUID } = require('crypto');
const { newProducer } = require('../src/kafka/producer');
const { encode } = require('../src/utils/proto');

async function main() {
  const config = loadConfig();
  const amount = Number(process.argv[2] || 2500);
  if (!Number.isSafeInteger(amount) || amount <= 0) {
    throw new Error('Amount must be a positive whole number of minor currency units');
  }

  const transactionId = randomUUID();
  const payment = await encode('PaymentRequest', {
    transactionId,
    payerAccountId: 'demo-payer-account',
    payeeAccountId: 'demo-payee-account',
    amount,
    payerBankCode: 'SIM-PAYER',
    payeeBankCode: 'SIM-PAYEE',
  });
  const producer = newProducer(config.kafkaBrokers);

  try {
    await producer.produceEvent(transactionId, payment, 'payment.request.v1');
    console.log(`Sent simulated payment request: ${transactionId}`);
    console.log(`Amount: ${amount} minor units.`);
  } finally {
    await producer.disconnect();
  }
}

main().catch((err) => {
  console.error('Could not send demo payment:', err);
  process.exitCode = 1;
});
