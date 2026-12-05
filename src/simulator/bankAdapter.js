'use strict';

const { randomUUID } = require('crypto');
const { decode, encode } = require('../utils/proto');

class BankAdapter {
  constructor(producer, options = {}) {
    this._producer = producer;
    this._failDebit = options.failDebit === true;
    this._creditFailuresRemaining = options.creditFailures || 0;
    this._failRefund = options.failRefund === true;
    this._responsesByInstruction = new Map();
  }

  async handleMessage({ message }) {
    const request = await decode('BankRequest', message.value);
    if (!request.instructionId) {
      throw new Error(`Bank instruction for transaction ${request.transactionId} has no idempotency key`);
    }

    const existingResponse = this._responsesByInstruction.get(request.instructionId);
    if (existingResponse) {
      await this._producer.produceEvent(
        request.transactionId,
        existingResponse,
        'bank.response.v1',
      );
      return true;
    }

    const type = this._operationType(request);
    const success = this._shouldSucceed(type);
    const response = await encode('BankResponse', {
      transactionId: request.transactionId,
      bankReferenceId: `SIM-${type}-${randomUUID()}`,
      success,
      errorMessage: success ? '' : `simulated ${type.toLowerCase()} failure`,
      type,
    });

    this._responsesByInstruction.set(request.instructionId, response);
    await this._producer.produceEvent(
      request.transactionId,
      response,
      'bank.response.v1',
    );

    return true;
  }

  _operationType(request) {
    if (request.debit) return 'DEBIT';
    if (request.credit) return 'CREDIT';
    if (request.refund) return 'REFUND';
    throw new Error(`Unsupported bank instruction for transaction ${request.transactionId}`);
  }

  _shouldSucceed(type) {
    if (type === 'DEBIT' && this._failDebit) return false;
    if (type === 'CREDIT' && this._creditFailuresRemaining > 0) {
      this._creditFailuresRemaining -= 1;
      return false;
    }
    if (type === 'REFUND' && this._failRefund) return false;
    return true;
  }
}

module.exports = { BankAdapter };
