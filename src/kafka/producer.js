'use strict';

const { Kafka, CompressionTypes, Partitioners } = require('kafkajs');

class Producer {
  constructor(addresses) {
    const brokers = Array.isArray(addresses)
      ? addresses
      : String(addresses || '').split(',').map((broker) => broker.trim()).filter(Boolean);
    if (brokers.length === 0) {
      throw new Error('At least one Kafka broker address is required');
    }

    const kafka = new Kafka({
      brokers,
      retry: { retries: 5 },
    });

    this._producer = kafka.producer({
      createPartitioner: Partitioners.DefaultPartitioner,
      allowAutoTopicCreation: true,
    });

    this._connected = false;
  }

  async connect() {
    if (!this._connected) {
      await this._producer.connect();
      this._connected = true;
    }
  }

  async disconnect() {
    if (this._connected) {
      await this._producer.disconnect();
      this._connected = false;
    }
  }

  /**
   * Equivalent to Go's ProduceEvent(ctx, key, value, topic)
   * @param {string} key
   * @param {Buffer} value
   * @param {string} topic
   */
  async produceEvent(key, value, topic) {
    await this.connect();
    await this._producer.send({
      topic,
      messages: [
        {
          key: String(key),
          value,
        },
      ],
    });
  }
}

function newProducer(addresses) {
  return new Producer(addresses);
}

module.exports = { Producer, newProducer };
