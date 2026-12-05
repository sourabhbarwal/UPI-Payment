'use strict';

require('dotenv').config();

const { loadConfig } = require('../src/config');
const { newConsumer } = require('../src/kafka/consumer');
const { newProducer } = require('../src/kafka/producer');
const { BankAdapter } = require('../src/simulator/bankAdapter');

function readNonNegativeInteger(name, defaultValue = 0) {
  const raw = process.env[name];
  if (raw === undefined) return defaultValue;

  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new Error(`${name} must be a non-negative integer`);
  }
  return value;
}

async function main() {
  const config = loadConfig();
  const consumer = newConsumer(
    config.kafkaBrokers,
    'bank.instruction.v1',
    `demo-bank-${process.pid}`,
  );
  const producer = newProducer(config.kafkaBrokers);
  const bank = new BankAdapter(producer, {
    failDebit: process.env.DEMO_BANK_FAIL_DEBIT === 'true',
    creditFailures: readNonNegativeInteger('DEMO_BANK_FAIL_CREDIT_COUNT'),
    failRefund: process.env.DEMO_BANK_FAIL_REFUND === 'true',
  });
  const controller = new AbortController();
  let stopping = false;

  const shutdown = () => {
    if (stopping) return;
    stopping = true;
    controller.abort();
  };

  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
  if (process.send) {
    process.on('message', (message) => {
      if (message === 'shutdown') shutdown();
    });
  }

  try {
    await consumer.run(async (record) => {
      try {
        return await bank.handleMessage(record);
      } catch (err) {
        console.error('Bank simulator failed to handle instruction:', err);
        return false;
      }
    }, controller.signal);

    console.log('Bank simulator is ready.');
    await new Promise((resolve) => {
      if (controller.signal.aborted) {
        resolve();
        return;
      }
      controller.signal.addEventListener('abort', resolve, { once: true });
    });
  } finally {
    await Promise.all([
      consumer.disconnect(),
      producer.disconnect(),
    ]);
    if (process.connected) process.disconnect();
  }
}

main().catch((err) => {
  console.error('Bank simulator failed:', err);
  process.exitCode = 1;
});
