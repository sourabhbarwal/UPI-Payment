'use strict';

const { decode } = require('../utils/proto');

const MAX_RETRY_COUNT = 5;

// PostgreSQL error codes that are considered permanent (non-retryable)
const PERMANENT_PG_CODES = new Set([
  '23503', // foreign_key_violation
  '22P02', // invalid_text_representation
  '23502', // not_null_violation
]);

function isPermanentError(err) {
  if (!err) return false;
  // pg driver attaches .code for PG errors
  if (err.code && PERMANENT_PG_CODES.has(err.code)) return true;
  return false;
}

class BankWorker {
  /**
   * @param {import('../kafka/consumer').Consumer} bankConsumer
   * @param {import('../kafka/producer').Producer} dlqProducer
   * @param {import('../services/transactionService').TransactionService} transactionService
   */
  constructor(bankConsumer, dlqProducer, transactionService) {
    this._bankConsumer = bankConsumer;
    this._dlqProducer = dlqProducer;
    this._transactionService = transactionService;
    this._failureCounts = new Map();
  }

  _messageId(topic, partition, offset) {
    return `${topic}:${partition}:${offset}`;
  }

  _incrementFailureCount(topic, partition, offset) {
    const id = this._messageId(topic, partition, offset);
    const count = (this._failureCounts.get(id) || 0) + 1;
    this._failureCounts.set(id, count);
    return count;
  }

  _clearFailureCount(topic, partition, offset) {
    this._failureCounts.delete(this._messageId(topic, partition, offset));
  }

  async _moveToDLQ(key, value, topic, partition, offset, reason) {
    console.log(`${key} failed due to Reason: ${reason}`);
    try {
      await this._dlqProducer.produceEvent(key, value, 'bank.response.failed');
      this._clearFailureCount(topic, partition, offset);
      return true;
    } catch (err) {
      console.error(`DLQ write failed for key=${key}:`, err);
      return false;
    }
  }

  /**
   * Equivalent to StartConsumingBankResponse in Go.
   * @param {AbortSignal} signal
   */
  async startConsumingBankResponse(signal) {
    await this._bankConsumer.run(async ({ topic, partition, message }) => {
      if (signal.aborted) return false;

      const key = message.key ? message.key.toString() : '';
      const value = message.value;
      const offset = message.offset;

      let bankResponse;
      let deadLetterKey = key;
      try {
        bankResponse = await decode('BankResponse', value);
        if (bankResponse.transactionId) deadLetterKey = bankResponse.transactionId;
      } catch (err) {
        console.error('unrecoverable error: error unpacking message:', err);
        return this._moveToDLQ(key, value, topic, partition, offset, 'unmarshal error');
      }

      if (!bankResponse.transactionId || !bankResponse.bankReferenceId
        || bankResponse.bankReferenceId.length > 100
        || key !== bankResponse.transactionId
        || !['DEBIT', 'CREDIT', 'REFUND'].includes(bankResponse.type)) {
        const reason = 'bank response is missing a transaction id, bank reference, or supported type';
        console.error(reason);
        return this._moveToDLQ(deadLetterKey, value, topic, partition, offset, reason);
      }

      console.log('processing the bank response started');

      try {
        await this._transactionService.processBankResponse(
          bankResponse.transactionId,
          bankResponse.bankReferenceId,
          bankResponse.success,
          bankResponse.errorMessage,
          bankResponse.type,
        );
      } catch (err) {
        console.error('failed to process bank response:', err.message);

        if (isPermanentError(err)) {
          return this._moveToDLQ(deadLetterKey, value, topic, partition, offset, err.message);
        }

        const attempt = this._incrementFailureCount(topic, partition, offset);
        if (attempt >= MAX_RETRY_COUNT) {
          const reason = `transient retries exceeded (${attempt}): ${err.message}`;
          return this._moveToDLQ(deadLetterKey, value, topic, partition, offset, reason);
        } else {
          console.log(`transient processing error for key=${key} attempt=${attempt}/${MAX_RETRY_COUNT}:`, err.message);
        }
        return false;
      }

      console.log('processed the bank response 18');
      console.log('processed the bank response 26');
      this._clearFailureCount(topic, partition, offset);
      return true;
    }, signal);
  }
}

function newBankWorker(bankConsumer, dlqProducer, transactionService) {
  return new BankWorker(bankConsumer, dlqProducer, transactionService);
}

module.exports = { BankWorker, newBankWorker };
