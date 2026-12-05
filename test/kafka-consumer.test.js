'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { Consumer } = require('../src/kafka/consumer');

class FakeKafkaConsumer {
  async connect() {}

  async subscribe() {}

  async run(options) {
    this.options = options;
  }

  async stop() {
    this.stopped = true;
  }

  async disconnect() {
    this.disconnected = true;
  }
}

class FakeKafka {
  constructor(consumer) {
    this._consumer = consumer;
  }

  consumer() {
    return this._consumer;
  }
}

test('consumer only commits acknowledged messages and stops on a failed message', async () => {
  const kafkaConsumer = new FakeKafkaConsumer();
  const consumer = new Consumer([], 'payments', 'test-group', new FakeKafka(kafkaConsumer));
  const seen = [];
  const commits = [];

  await consumer.run(async ({ message }) => {
    seen.push(message.offset);
    return message.offset === '10';
  });

  await kafkaConsumer.options.eachBatch({
    batch: {
      topic: 'payments',
      partition: 2,
      messages: [{ offset: '10' }, { offset: '11' }, { offset: '12' }],
    },
    resolveOffset: (offset) => seen.push(`resolved:${offset}`),
    commitOffsetsIfNecessary: async (offsets) => commits.push(offsets),
    heartbeat: async () => {},
    isRunning: () => true,
    isStale: () => false,
  });

  assert.deepEqual(seen, ['10', 'resolved:10', '11']);
  assert.deepEqual(commits, [[{ topic: 'payments', partition: 2, offset: '11' }]]);
  await consumer.disconnect();
});

test('consumer abort stops the Kafka consumer and disconnects cleanly', async () => {
  const kafkaConsumer = new FakeKafkaConsumer();
  const consumer = new Consumer([], 'payments', 'test-group', new FakeKafka(kafkaConsumer));
  const controller = new AbortController();

  await consumer.run(async () => true, controller.signal);
  controller.abort();
  await new Promise((resolve) => setImmediate(resolve));
  await consumer.disconnect();

  assert.equal(kafkaConsumer.stopped, true);
  assert.equal(kafkaConsumer.disconnected, true);
});
