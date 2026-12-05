'use strict';

require('dotenv').config();

const test = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { Kafka, Partitioners } = require('kafkajs');

const enabled = process.env.RUN_INTEGRATION_TESTS === '1';

test('Kafka broker creates a topic and delivers a message', {
  skip: !enabled,
}, async () => {
  const brokers = (process.env.KAFKA_ADDR || 'localhost:9092')
    .split(',')
    .map((broker) => broker.trim())
    .filter(Boolean);
  const kafka = new Kafka({ brokers });
  const suffix = randomUUID().replace(/-/g, '');
  const topic = `integration-${suffix}`;
  const groupId = `integration-${suffix}`;
  const admin = kafka.admin();
  const producer = kafka.producer({
    createPartitioner: Partitioners.DefaultPartitioner,
  });
  const consumer = kafka.consumer({ groupId });
  let adminConnected = false;
  let producerConnected = false;
  let consumerConnected = false;
  let topicCreated = false;

  try {
    await admin.connect();
    adminConnected = true;
    await admin.createTopics({
      topics: [{ topic, numPartitions: 1, replicationFactor: 1 }],
      waitForLeaders: true,
    });
    topicCreated = true;

    await producer.connect();
    producerConnected = true;
    await producer.send({
      topic,
      messages: [{ key: suffix, value: 'local-kafka-check' }],
    });

    await consumer.connect();
    consumerConnected = true;
    await consumer.subscribe({ topic, fromBeginning: true });

    const received = new Promise((resolve, reject) => {
      const timer = setTimeout(
        () => reject(new Error('Timed out waiting for Kafka test message')),
        15000,
      );
      consumer.run({
        eachMessage: async ({ message }) => {
          clearTimeout(timer);
          resolve(message.value.toString());
        },
      }).catch((err) => {
        clearTimeout(timer);
        reject(err);
      });
    });

    assert.equal(await received, 'local-kafka-check');
  } finally {
    if (consumerConnected) await consumer.disconnect();
    if (producerConnected) await producer.disconnect();
    if (topicCreated) await admin.deleteTopics({ topics: [topic] });
    if (adminConnected) await admin.disconnect();
  }
});
