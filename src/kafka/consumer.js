'use strict';

const { Kafka } = require('kafkajs');

class Consumer {
  /**
   * @param {string[]} brokers
   * @param {string} topic
   * @param {string} groupId
   */
  constructor(brokers, topic, groupId, kafkaClient = new Kafka({ brokers })) {
    const kafka = kafkaClient;
    this._consumer = kafka.consumer({ groupId, allowAutoTopicCreation: true });
    this.topic = topic;
    this.groupId = groupId;
    this._connected = false;
    this._signal = null;
    this._abortHandler = null;
    this._stopPromise = null;
  }

  async connect() {
    if (!this._connected) {
      await this._consumer.connect();
      await this._consumer.subscribe({ topic: this.topic, fromBeginning: false });
      this._connected = true;
    }
  }

  async disconnect() {
    if (this._connected) {
      if (this._signal && this._abortHandler) {
        this._signal.removeEventListener('abort', this._abortHandler);
      }
      this._signal = null;
      this._abortHandler = null;
      await this._stop();
      await this._consumer.disconnect();
      this._connected = false;
    }
  }

  _stop() {
    if (!this._stopPromise) {
      this._stopPromise = this._consumer.stop();
    }
    return this._stopPromise;
  }

  /**
   * Run the consumer with a message handler.
   * The handler returns true only after the message is safely processed.
   *
   * @param {(message: { topic: string, partition: number, message: object, heartbeat: Function }) => Promise<boolean>} handler
   * @param {AbortSignal} signal
   */
  async run(handler, signal) {
    await this.connect();
    this._signal = signal;
    this._abortHandler = () => {
      this._stop().catch((err) => {
        console.error(`Failed to stop Kafka consumer ${this.groupId}:`, err);
      });
    };

    if (signal) {
      signal.addEventListener('abort', this._abortHandler, { once: true });
      if (signal.aborted) this._abortHandler();
    }

    await this._consumer.run({
      autoCommit: false,
      eachBatchAutoResolve: false,
      eachBatch: async ({
        batch,
        resolveOffset,
        commitOffsetsIfNecessary,
        heartbeat,
        isRunning,
        isStale,
      }) => {
        for (const message of batch.messages) {
          if (!isRunning() || (signal && signal.aborted) || isStale()) return;

          const acknowledged = await handler({
            topic: batch.topic,
            partition: batch.partition,
            message,
            heartbeat,
          });

          if (acknowledged !== true) {
            if (!signal || !signal.aborted) {
              await new Promise((resolve) => setTimeout(resolve, 1000));
            }
            return;
          }

          resolveOffset(message.offset);
          await commitOffsetsIfNecessary([{
            topic: batch.topic,
            partition: batch.partition,
            offset: (BigInt(message.offset) + 1n).toString(),
          }]);
        }
      },
    });
  }
}

function newConsumer(brokers, topic, groupId, kafkaClient) {
  return new Consumer(brokers, topic, groupId, kafkaClient);
}

module.exports = { Consumer, newConsumer };
