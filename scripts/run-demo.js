'use strict';

require('dotenv').config();

const { loadConfig } = require('../src/config');
const { spawn } = require('node:child_process');
const { randomUUID } = require('node:crypto');
const { Kafka } = require('kafkajs');
const { Pool } = require('pg');
const { newProducer } = require('../src/kafka/producer');
const { encode, decode } = require('../src/utils/proto');
const { getPool, endPool } = require('../src/repositories/db');
const { runMigrations } = require('../src/repositories/migrate');

const root = require('node:path').resolve(__dirname, '..');

function startProcess(label, args) {
  const child = spawn(process.execPath, args, {
    cwd: root,
    env: process.env,
    stdio: ['ignore', 'pipe', 'pipe', 'ipc'],
  });
  const state = { child, output: '', waiters: [] };

  const receive = (chunk) => {
    const text = chunk.toString();
    state.output += text;
    process.stdout.write(`[${label}] ${text}`);
    for (const waiter of [...state.waiters]) {
      if (waiter.matches(state.output)) {
        clearTimeout(waiter.timer);
        state.waiters.splice(state.waiters.indexOf(waiter), 1);
        waiter.resolve();
      }
    }
  };

  child.stdout.on('data', receive);
  child.stderr.on('data', receive);
  child.on('exit', (code, signal) => {
    for (const waiter of state.waiters.splice(0)) {
      clearTimeout(waiter.timer);
      waiter.reject(new Error(`${label} exited before readiness (code=${code}, signal=${signal})`));
    }
  });

  return state;
}

function waitForOutput(state, matches, timeoutMs = 60000) {
  if (matches(state.output)) return Promise.resolve();

  return new Promise((resolve, reject) => {
    const waiter = {
      matches,
      resolve,
      reject,
      timer: setTimeout(() => {
        state.waiters.splice(state.waiters.indexOf(waiter), 1);
        reject(new Error('Timed out waiting for local service readiness'));
      }, timeoutMs),
    };
    state.waiters.push(waiter);
  });
}

async function stopProcess(state) {
  if (!state || state.child.exitCode !== null || state.child.signalCode !== null) return;

  await new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      state.child.kill('SIGKILL');
      reject(new Error('Local demo process did not stop after shutdown request'));
    }, 10000);
    state.child.once('exit', (code, signal) => {
      clearTimeout(timer);
      if (code === 0) resolve();
      else reject(new Error(`Local demo process exited with code=${code}, signal=${signal}`));
    });
    state.child.send('shutdown', (err) => {
      if (err) {
        clearTimeout(timer);
        reject(err);
      }
    });
  });
}

async function main() {
  const config = loadConfig();
  try {
    await runMigrations(getPool(config.databaseUrl));
  } finally {
    await endPool();
  }

  const kafkaAddress = config.kafkaBrokers;
  const transactionId = randomUUID();
  let bank;
  let core;
  let psp;
  let producer;
  let pool;

  try {
    bank = startProcess('bank', ['scripts/run-bank-simulator.js']);
    core = startProcess('core', ['src/index.js']);
    await waitForOutput(core, (output) => (
      (output.match(/Consumer has joined the group/g) || []).length >= 3
    ));
    await waitForOutput(bank, (output) => output.includes('Bank simulator is ready.'));

    const kafka = new Kafka({ brokers: kafkaAddress });
    psp = kafka.consumer({ groupId: `demo-psp-${transactionId}` });
    await psp.connect();
    await psp.subscribe({ topic: 'payment.response.v1', fromBeginning: false });

    let responseTimer;
    let resolveResponse;
    const responsePromise = new Promise((resolve, reject) => {
      resolveResponse = resolve;
      responseTimer = setTimeout(
        () => reject(new Error('Timed out waiting for the payment response')),
        45000,
      );
    });
    await psp.run({
      eachMessage: async ({ message }) => {
        const response = await decode('PaymentResponse', message.value);
        if (response.transactionId === transactionId) {
          clearTimeout(responseTimer);
          resolveResponse(response);
        }
      },
    });

    producer = newProducer(kafkaAddress);
    const paymentRequest = await encode('PaymentRequest', {
      transactionId,
      payerAccountId: 'demo-payer-account',
      payeeAccountId: 'demo-payee-account',
      amount: 2500,
      payerBankCode: 'SIM-PAYER',
      payeeBankCode: 'SIM-PAYEE',
    });
    await producer.produceEvent(transactionId, paymentRequest, 'payment.request.v1');

    const response = await responsePromise;
    pool = new Pool({ connectionString: config.databaseUrl });
    const result = await pool.query(
      'SELECT status, retry_count FROM transactions WHERE transaction_id = $1',
      [transactionId],
    );
    const expectedTransactionStatus = process.env.DEMO_EXPECT_STATUS || 'CREDIT_SUCCESS';
    const expectedResponseStatus = process.env.DEMO_EXPECT_RESPONSE || 'SUCCESS';
    const expectedRetryCount = process.env.DEMO_EXPECT_RETRY_COUNT;
    if (result.rowCount !== 1 || result.rows[0].status !== expectedTransactionStatus) {
      throw new Error(`Unexpected final transaction state: ${JSON.stringify(result.rows)}`);
    }
    if (expectedRetryCount !== undefined
      && result.rows[0].retry_count !== Number(expectedRetryCount)) {
      throw new Error(`Unexpected retry count: ${result.rows[0].retry_count}`);
    }
    if (response.status !== expectedResponseStatus) {
      throw new Error(`Unexpected PSP response status: ${response.status}`);
    }

    console.log(`Demo succeeded: transaction=${transactionId}, status=${response.status}`);
    console.log(`Database state: ${result.rows[0].status}; credit retries=${result.rows[0].retry_count}`);
  } finally {
    if (producer) await producer.disconnect();
    if (psp) await psp.disconnect();
    if (pool) await pool.end();

    const shutdownResults = await Promise.allSettled([
      stopProcess(bank),
      stopProcess(core),
    ]);
    const failedShutdown = shutdownResults.find((result) => result.status === 'rejected');
    if (failedShutdown) throw failedShutdown.reason;
  }
}

main().catch((err) => {
  console.error('Local payment demo failed:', err);
  process.exitCode = 1;
});
