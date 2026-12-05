'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { loadConfig } = require('../src/config');

test('configuration accepts a PostgreSQL URL and comma-separated Kafka brokers', () => {
  const config = loadConfig({
    GOOSE_DBSTRING: 'postgres://user:pass@localhost:5432/coredb',
    KAFKA_ADDR: 'localhost:9092, broker.local:9093 ',
  });

  assert.equal(config.databaseUrl, 'postgres://user:pass@localhost:5432/coredb');
  assert.deepEqual(config.kafkaBrokers, ['localhost:9092', 'broker.local:9093']);
});

test('configuration rejects missing or non-PostgreSQL database URLs', () => {
  assert.throws(
    () => loadConfig({ KAFKA_ADDR: 'localhost:9092' }),
    /GOOSE_DBSTRING is required/,
  );
  assert.throws(
    () => loadConfig({
      GOOSE_DBSTRING: 'https://localhost/coredb',
      KAFKA_ADDR: 'localhost:9092',
    }),
    /must use the postgres/,
  );
});
