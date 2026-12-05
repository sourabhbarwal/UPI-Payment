'use strict';

require('dotenv').config();

const { loadConfig } = require('../src/config');
const { getPool, endPool } = require('../src/repositories/db');
const { runMigrations } = require('../src/repositories/migrate');
const { newProducer } = require('../src/kafka/producer');
const { createDashboardServer } = require('../src/dashboard/server');

function getPort(value) {
  const port = Number(value || 3000);
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new Error('DASHBOARD_PORT must be an integer from 1 to 65535');
  }
  return port;
}

async function main() {
  const config = loadConfig();
  const port = getPort(process.env.DASHBOARD_PORT);
  const pool = getPool(config.databaseUrl);
  const producer = newProducer(config.kafkaBrokers);
  let server;
  let stopping = false;

  try {
    await runMigrations(pool);
    await pool.query('SELECT 1');
    await producer.connect();
    server = createDashboardServer({ pool, producer });

    await new Promise((resolve, reject) => {
      server.once('error', reject);
      server.listen(port, '127.0.0.1', resolve);
    });

    console.log(`Dashboard listening on http://127.0.0.1:${port}`);

    await new Promise((resolve) => {
      const shutdown = () => {
        if (stopping) return;
        stopping = true;
        resolve();
      };
      process.once('SIGINT', shutdown);
      process.once('SIGTERM', shutdown);
      if (process.send) {
        process.on('message', (message) => {
          if (message === 'shutdown') shutdown();
        });
      }
    });
  } finally {
    if (server && server.listening) {
      await new Promise((resolve, reject) => {
        server.close((error) => (error ? reject(error) : resolve()));
      });
    }
    await producer.disconnect();
    await endPool();
    console.log('Dashboard stopped.');
    if (process.connected) process.disconnect();
  }
}

main().catch((error) => {
  console.error('Dashboard startup failed:', error);
  process.exitCode = 1;
});
