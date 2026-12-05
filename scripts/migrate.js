'use strict';

require('dotenv').config();

const { loadConfig } = require('../src/config');
const { getPool, endPool } = require('../src/repositories/db');
const { runMigrations } = require('../src/repositories/migrate');

async function main() {
  try {
    const config = loadConfig();
    await runMigrations(getPool(config.databaseUrl));
    console.log('Database migrations are up to date.');
  } finally {
    await endPool();
  }
}

main().catch((err) => {
  console.error('Database migration failed:', err);
  process.exitCode = 1;
});
