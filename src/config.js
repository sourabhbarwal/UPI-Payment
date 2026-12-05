'use strict';

function loadConfig(environment = process.env) {
  const databaseUrl = environment.GOOSE_DBSTRING && environment.GOOSE_DBSTRING.trim();
  if (!databaseUrl) {
    throw new Error('GOOSE_DBSTRING is required; copy .env.example to .env and configure it');
  }

  let database;
  try {
    database = new URL(databaseUrl);
  } catch (err) {
    throw new Error('GOOSE_DBSTRING must be a valid PostgreSQL connection URL', { cause: err });
  }
  if (!['postgres:', 'postgresql:'].includes(database.protocol)) {
    throw new Error('GOOSE_DBSTRING must use the postgres:// or postgresql:// scheme');
  }

  const kafkaBrokers = (environment.KAFKA_ADDR || '')
    .split(',')
    .map((broker) => broker.trim())
    .filter(Boolean);
  if (kafkaBrokers.length === 0) {
    throw new Error('KAFKA_ADDR is required; set one or more comma-separated broker addresses');
  }

  return { databaseUrl, kafkaBrokers };
}

module.exports = { loadConfig };
