'use strict';

require('dotenv').config();

const { loadConfig } = require('./config');
const { getPool, endPool } = require('./repositories/db');
const { newQuerier } = require('./repositories/queries');
const { newProducer } = require('./kafka/producer');
const { newConsumer } = require('./kafka/consumer');
const { newOutboxService } = require('./services/outboxService');
const { newTransactionService } = require('./services/transactionService');
const { newPaymentWorker } = require('./workers/paymentReqWorker');
const { newBankWorker } = require('./workers/bankResponseWorker');
const { newRelayWorker } = require('./workers/relayWorker');
const { newReconWorker } = require('./workers/reconciliationWorker');
const { newDLQWorker } = require('./workers/dlqWorker');

async function main() {
  const config = loadConfig();

  // ── Graceful shutdown via AbortController ──────────────────────────────────
  const controller = new AbortController();
  const { signal } = controller;
  let stopping = false;

  const shutdown = () => {
    if (stopping) return;
    stopping = true;
    console.log('Shutting down...');
    controller.abort();
  };

  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
  if (process.send) {
    process.on('message', (message) => {
      if (message === 'shutdown') shutdown();
    });
  }

  // ── Database ───────────────────────────────────────────────────────────────
  const pool = getPool(config.databaseUrl);
  // Verify connection
  try {
    const client = await pool.connect();
    client.release();
    console.log('connected to database');
  } catch (err) {
    console.error('Failed to connect to database:', err);
    process.exit(1);
  }

  const repo = newQuerier(pool);

  // ── Kafka producers ────────────────────────────────────────────────────────
  const producer = newProducer(config.kafkaBrokers);
  const bankProducer = newProducer(config.kafkaBrokers);
  const dlqProducer = newProducer(config.kafkaBrokers);
  const reconProducer = newProducer(config.kafkaBrokers);

  // ── Services ───────────────────────────────────────────────────────────────
  const outboxService = newOutboxService(repo);
  const txnService = newTransactionService(repo, pool, bankProducer, outboxService);

  // ── Kafka consumers ────────────────────────────────────────────────────────
  const bankConsumer = newConsumer(config.kafkaBrokers, 'bank.response.v1', 'core-grp-1');
  const paymentConsumer = newConsumer(config.kafkaBrokers, 'payment.request.v1', 'core-grp-2');
  const dlqConsumer = newConsumer(config.kafkaBrokers, 'bank.response.failed', 'failed-grp');

  // ── Workers ────────────────────────────────────────────────────────────────
  const paymentWorker = newPaymentWorker(paymentConsumer, dlqProducer, txnService);
  const bankWorker = newBankWorker(bankConsumer, bankProducer, txnService);
  const relayWorker = newRelayWorker(outboxService, producer);
  const dlqWorker = newDLQWorker(txnService, dlqConsumer);
  const reconWorker = newReconWorker(txnService, reconProducer);

  // ── Start all workers concurrently ─────────────────────────────────────────
  const workerPromises = [
    paymentWorker.startConsumingPaymentRequest(signal),
    bankWorker.startConsumingBankResponse(signal),
    relayWorker.startRelayingOutboxEntries(signal),
    relayWorker.startCleanupOutbox(signal),
    reconWorker.startWorker(signal),
    dlqWorker.startDLQWorker(signal),
  ];

  console.log('Core Service is running...');

  // ── Wait for shutdown signal ───────────────────────────────────────────────
  await Promise.all(workerPromises.map((p) => p.catch((err) => {
    // Ignore abort errors on shutdown
    if (signal.aborted) return;
    console.error('Worker error:', err);
  })));

  // ── Cleanup ────────────────────────────────────────────────────────────────
  const cleanupResults = await Promise.allSettled([
    bankConsumer.disconnect(),
    paymentConsumer.disconnect(),
    dlqConsumer.disconnect(),
    producer.disconnect(),
    bankProducer.disconnect(),
    dlqProducer.disconnect(),
    reconProducer.disconnect(),
  ]);

  for (const result of cleanupResults) {
    if (result.status === 'rejected') {
      console.error('Resource cleanup failed:', result.reason);
    }
  }

  await endPool();
  console.log('Shutdown complete.');
  if (process.connected) process.disconnect();
}

main().catch((err) => {
  console.error('Fatal error:', err);
  process.exit(1);
});
