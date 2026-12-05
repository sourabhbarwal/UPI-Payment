'use strict';

require('dotenv').config();

const { loadConfig } = require('../src/config');
const { getPool, endPool } = require('../src/repositories/db');
const { runMigrations } = require('../src/repositories/migrate');

async function main() {
  const config = loadConfig();
  try {
    await runMigrations(getPool(config.databaseUrl));
  } finally {
    await endPool();
  }

  require('../src/index');
}

main().catch((err) => {
  console.error('Service startup failed:', err);
  process.exitCode = 1;
});
