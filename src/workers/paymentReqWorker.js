'use strict';

const { decode } = require('../utils/proto');

const MAX_RETRY_COUNT = 5;

function validatePaymentRequest(payment, messageKey) {
  for (const [field, value] of Object.entries({
    transactionId: payment.transactionId,
    payerAccountId: payment.payerAccountId,
    payeeAccountId: payment.payeeAccountId,
    payerBankCode: payment.payerBankCode,
    payeeBankCode: payment.payeeBankCode,
  })) {
    if (typeof value !== 'string' || value.trim().length === 0 || value.length > 100) {
      throw new Error(`${field} must be a non-empty string of at most 100 characters`);
    }
  }

  if (messageKey !== payment.transactionId) {
    throw new Error('Kafka message key must match transactionId');
  }

  let amount;
  try {
    amount = BigInt(payment.amount);
  } catch {
    throw new Error('amount must be a positive whole number of minor units');
  }
  if (amount <= 0n || amount > (1n << 63n) - 1n) {
    throw new Error('amount must be a positive signed 64-bit integer');
  }
}

class PaymentWorker {
  /**
   * @param {import('../kafka/consumer').Consumer} paymentConsumer
   * @param {import('../kafka/producer').Producer} dlqProducer
   * @param {import('../services/transactionService').TransactionService} transactionService
   */
  constructor(paymentConsumer, dlqProducer, transactionService) {
    this._paymentConsumer = paymentConsumer;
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
    console.log(`Moving message ${key} to DLQ. Reason: ${reason}`);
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
   * Start consuming payment.request.v1 messages.
   * Equivalent to StartConsumingPaymentRequest in Go.
   * @param {AbortSignal} signal
   */
  async startConsumingPaymentRequest(signal) {
    await this._paymentConsumer.run(async ({ topic, partition, message }) => {
      if (signal.aborted) return false;

      const key = message.key ? message.key.toString() : '';
      const value = message.value;
      const offset = message.offset;

      let payment;
      let deadLetterKey = key;
      try {
        payment = await decode('PaymentRequest', value);
        if (payment.transactionId) deadLetterKey = payment.transactionId;
        validatePaymentRequest(payment, key);
      } catch (err) {
        console.error('invalid payment request:', err);
        return this._moveToDLQ(deadLetterKey, value, topic, partition, offset, err.message);
      }

      console.log('request received by core service 5');

      try {
        await this._transactionService.newTransaction(
          payment.transactionId,
          payment.payerAccountId,
          payment.payeeAccountId,
          payment.amount,
          payment.payerBankCode,
          payment.payeeBankCode,
        );
      } catch (err) {
        console.error('error starting transaction:', err.message);

        if (err.message === 'transaction already exists') {
          return this._moveToDLQ(key, value, topic, partition, offset, 'duplicate transaction');
        }

        const attempt = this._incrementFailureCount(topic, partition, offset);
        if (attempt >= MAX_RETRY_COUNT) {
          const reason = `transient retries exceeded (${attempt}): ${err.message}`;
          return this._moveToDLQ(key, value, topic, partition, offset, reason);
        } else {
          console.log(`transient processing error for key=${key} attempt=${attempt}/${MAX_RETRY_COUNT}:`, err.message);
        }
        return false;
      }

      this._clearFailureCount(topic, partition, offset);
      return true;
    }, signal);
  }
}

function newPaymentWorker(paymentConsumer, dlqProducer, transactionService) {
  return new PaymentWorker(paymentConsumer, dlqProducer, transactionService);
}

module.exports = { PaymentWorker, newPaymentWorker };
