'use strict';

const { waitForSignal } = require('../utils/wait');

class ReconWorker {
  /**
   * @param {import('../services/transactionService').TransactionService} transactionService
   * @param {import('../kafka/producer').Producer} producer
   */
  constructor(transactionService, producer) {
    this._transactionService = transactionService;
    this._producer = producer;
  }

  /**
   * Runs reconciliation every 5 minutes.
   * Equivalent to StartWorker in Go.
   * @param {AbortSignal} signal
   */
  async startWorker(signal) {
    const INTERVAL_MS = 5 * 60 * 1000; // 5 minutes

    while (!signal.aborted) {
      await waitForSignal(signal, INTERVAL_MS);
      if (signal.aborted) break;

      let transactions;
      try {
        transactions = await this._transactionService.getStuckTransactions();
      } catch (err) {
        console.error('recon:', err);
        continue;
      }

      for (const txn of transactions) {
        let txnType;
        switch (txn.status) {
          case 'DEBIT_PENDING':
            txnType = 'DEBIT';
            break;
          case 'CREDIT_PENDING':
            txnType = 'CREDIT';
            break;
          case 'REFUNDING':
            txnType = 'REFUND';
            break;
          default:
            continue;
        }

        try {
          await this._producer.produceEvent(
            txn.transaction_id,
            Buffer.from(txnType),
            'bank.enquiry.v1',
          );
        } catch (err) {
          console.error('recon:', err);
        }
      }
    }
  }
}

function newReconWorker(transactionService, producer) {
  return new ReconWorker(transactionService, producer);
}

module.exports = { ReconWorker, newReconWorker };
