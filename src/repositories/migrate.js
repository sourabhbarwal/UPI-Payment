'use strict';

const { readdir, readFile } = require('fs/promises');
const path = require('path');

const MIGRATIONS_DIR = path.resolve(__dirname, '../../migrations');
const LOCK_NAME = 'core-service-schema-migrations';

async function runMigrations(pool) {
  const client = await pool.connect();
  let lockAcquired = false;

  try {
    await client.query('SELECT pg_advisory_lock(hashtext($1))', [LOCK_NAME]);
    lockAcquired = true;
    await client.query(`
      CREATE TABLE IF NOT EXISTS schema_migrations (
        migration_name TEXT PRIMARY KEY,
        applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);

    const appliedResult = await client.query('SELECT migration_name FROM schema_migrations');
    const applied = new Set(appliedResult.rows.map((row) => row.migration_name));
    const migrationFiles = (await readdir(MIGRATIONS_DIR))
      .filter((name) => name.endsWith('.sql'))
      .sort();

    for (const migrationName of migrationFiles) {
      if (applied.has(migrationName)) continue;

      const source = await readFile(path.join(MIGRATIONS_DIR, migrationName), 'utf8');
      const upSection = source.split(/^-- \+goose Down\s*$/m, 1)[0]
        .replace(/^-- \+goose Up\s*/m, '')
        .trim();
      if (!upSection) throw new Error(`Migration ${migrationName} has no Up section`);

      await client.query('BEGIN');
      try {
        await client.query(upSection);
        await client.query(
          'INSERT INTO schema_migrations (migration_name) VALUES ($1)',
          [migrationName],
        );
        await client.query('COMMIT');
        console.log(`Applied migration ${migrationName}`);
      } catch (err) {
        await client.query('ROLLBACK');
        throw new Error(`Migration ${migrationName} failed: ${err.message}`, { cause: err });
      }
    }
  } finally {
    if (lockAcquired) {
      await client.query('SELECT pg_advisory_unlock(hashtext($1))', [LOCK_NAME]);
    }
    client.release();
  }
}

module.exports = { runMigrations };
