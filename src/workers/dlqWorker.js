'use strict';

class DLQWorker {
  /**
   * @param {import('../services/transactionService').TransactionService} transactionService
   * @param {import('../kafka/consumer').Consumer} consumer
   */
  constructor(transactionService, consumer) {
    this._transactionService = transactionService;
    this._consumer = consumer;
  }

  /**
   * Equivalent to StartDLQWorker in Go.
   * @param {AbortSignal} signal
   */
  async startDLQWorker(signal) {
    await this._consumer.run(async ({ message }) => {
      if (signal.aborted) return false;

      const transactionId = message.key ? message.key.toString() : '';
      const offset = message.offset;

      try {
        await this._transactionService.markAsFailedWithOutBox(transactionId, 'system_error');
      } catch (err) {
        console.error(`Failed to resolve DLQ message for txn ${transactionId}:`, err);
        return false;
      }

      return true;
    }, signal);
  }
}

function newDLQWorker(transactionService, consumer) {
  return new DLQWorker(transactionService, consumer);
}

module.exports = { DLQWorker, newDLQWorker };
