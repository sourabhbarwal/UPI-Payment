'use strict';

const { Pool } = require('pg');

let _pool = null;

/**
 * Returns a singleton pg Pool.
 * Equivalent to pgxpool.New() in Go.
 */
function getPool(connectionString = process.env.GOOSE_DBSTRING) {
  if (!_pool) {
    if (!connectionString) {
      throw new Error('A PostgreSQL connection string is required');
    }
    _pool = new Pool({
      connectionString,
      max: 20,
      idleTimeoutMillis: 30000,
      connectionTimeoutMillis: 5000,
    });

    _pool.on('error', (err) => {
      console.error('Unexpected DB pool error:', err);
    });
  }
  return _pool;
}

async function endPool() {
  if (_pool) {
    await _pool.end();
    _pool = null;
  }
}

module.exports = { getPool, endPool };
