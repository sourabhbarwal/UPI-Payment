'use strict';

const { newQuerier } = require('../repositories/queries');
const { encode } = require('../utils/proto');

class TransactionService {
  /**
   * @param {import('../repositories/queries').Querier} repo
   * @param {import('pg').Pool} pool
   * @param {import('../kafka/producer').Producer} bankProducer
   * @param {import('./outboxService').OutboxService} outboxService
   */
  constructor(repo, pool, bankProducer, outboxService) {
    this._repo = repo;
    this._pool = pool;
    this._bankProducer = bankProducer;
    this._outboxService = outboxService;
  }

  /**
   * Equivalent to NewTransaction in Go.
   */
  async newTransaction(transactionId, payerAccountId, payeeAccountId, amount, payerBankCode, payeeBankCode) {
    const client = await this._pool.connect();
    try {
      await client.query('BEGIN');
      const qtx = newQuerier(client);

      const rowCount = await qtx.createTransaction({
        transactionId,
        payerAccountId,
        payeeAccountId,
        amount,
        status: 'DEBIT_PENDING',
        payerBankCode,
        payeeBankCode,
      });

      if (rowCount === 0) {
        throw new Error('transaction already exists');
      }

      const payload = await encode('BankRequest', {
        transactionId,
        payerAccountId,
        payeeAccountId,
        amount,
        bankCode: payerBankCode,
        instructionId: transactionId,
        debit: {},
      });

      await this._outboxService.pushToOutbox(qtx, transactionId, transactionId, 'bank.instruction.v1', payload);
      console.log('pushed bank request to outbox 6');

      await client.query('COMMIT');
    } catch (err) {
      await client.query('ROLLBACK');
      throw err;
    } finally {
      client.release();
    }
  }

  /**
   * Equivalent to ProcessBankResponse in Go.
   */
  async processBankResponse(transactionId, bankReferenceId, success, errorMessage, txnType) {
    const client = await this._pool.connect();
    try {
      await client.query('BEGIN');
      const qtx = newQuerier(client);

      const transaction = await qtx.getTransaction(transactionId);
      const inboxRows = await qtx.recordBankResponse({
        transactionId,
        bankReferenceId,
        responseType: txnType,
      });

      if (inboxRows === 0) {
        await client.query('COMMIT');
        return;
      }

      switch (txnType) {
        case 'DEBIT':
          console.log('debit done 15');
          if (success) {
            await this._handleDebitSuccess(client, qtx, transaction, bankReferenceId);
          } else {
            await this._handleDebitFailure(client, qtx, transaction, bankReferenceId);
          }
          break;

        case 'CREDIT':
          console.log('credit done 24');
          if (success) {
            await this._handleCreditSuccess(client, qtx, transaction, bankReferenceId);
          } else {
            await this._handleCreditFailure(client, qtx, transaction);
          }
          break;

        case 'REFUND':
          if (success) {
            await this._handleRefundSuccess(client, qtx, transaction);
          } else {
            await this._handleRefundFailure(client, qtx, transaction);
          }
          break;

        default:
          throw new Error(`unknown txn type: ${txnType}`);
      }

      await client.query('COMMIT');
      console.log('handled the bank response 17');
    } catch (err) {
      await client.query('ROLLBACK');
      throw err;
    } finally {
      client.release();
    }
  }

  async _handleDebitSuccess(client, qtx, transaction, bankReferenceId) {
    await qtx.updateDebitLeg({
      transactionId: transaction.transaction_id,
      debitBankRef: bankReferenceId,
      status: 'CREDIT_PENDING',
    });

    const outboxKey = `${transaction.transaction_id}_CREDIT`;
    const payload = await encode('BankRequest', {
      transactionId: transaction.transaction_id,
      payerAccountId: transaction.payer_account_id,
      payeeAccountId: transaction.payee_account_id,
      amount: transaction.amount,
      bankCode: transaction.payee_bank_code,
      instructionId: outboxKey,
      credit: {},
    });

    console.log('16');
    await this._outboxService.pushToOutbox(
      qtx,
      outboxKey,
      transaction.transaction_id,
      'bank.instruction.v1',
      payload,
    );
  }

  async _handleDebitFailure(client, qtx, transaction, bankReferenceId) {
    await qtx.updateDebitLeg({
      transactionId: transaction.transaction_id,
      debitBankRef: bankReferenceId,
      status: 'DEBIT_FAILED',
    });

    const payload = await encode('PaymentResponse', {
      transactionId: transaction.transaction_id,
      status: 'FAILED',
      failureReason: 'debit_failed',
    });

    await this._outboxService.pushToOutbox(
      qtx,
      `${transaction.transaction_id}_FINAL`,
      transaction.transaction_id,
      'payment.response.v1',
      payload,
    );
  }

  async _handleCreditSuccess(client, qtx, transaction, bankReferenceId) {
    await qtx.updateCreditLeg({
      transactionId: transaction.transaction_id,
      creditBankRef: bankReferenceId,
      status: 'CREDIT_SUCCESS',
    });

    const payload = await encode('PaymentResponse', {
      transactionId: transaction.transaction_id,
      status: 'SUCCESS',
    });

    console.log('credit success 25');
    await this._outboxService.pushToOutbox(
      qtx,
      `${transaction.transaction_id}_FINAL`,
      transaction.transaction_id,
      'payment.response.v1',
      payload,
    );
  }

  async _handleCreditFailure(client, qtx, transaction) {
    const retryCount = transaction.retry_count || 0;

    if (retryCount < 3) {
      await qtx.updateCreditLeg({
        transactionId: transaction.transaction_id,
        status: 'CREDIT_PENDING',
      });
      await qtx.incrementRetryCount(transaction.transaction_id);

      const retryKey = `${transaction.transaction_id}_RETRY_${retryCount + 1}`;
      const retryReq = await encode('BankRequest', {
        transactionId: transaction.transaction_id,
        payerAccountId: transaction.payer_account_id,
        payeeAccountId: transaction.payee_account_id,
        amount: transaction.amount,
        bankCode: transaction.payee_bank_code,
        instructionId: retryKey,
        credit: {},
      });

      await this._outboxService.pushToOutbox(
        qtx,
        retryKey,
        transaction.transaction_id,
        'bank.instruction.v1',
        retryReq,
      );
      return;
    }

    await qtx.updateCreditLeg({
      transactionId: transaction.transaction_id,
      status: 'REFUNDING',
    });

    const refundKey = `${transaction.transaction_id}_REFUND`;
    const refundReq = await encode('BankRequest', {
      transactionId: transaction.transaction_id,
      payerAccountId: transaction.payee_account_id,
      payeeAccountId: transaction.payer_account_id,
      amount: transaction.amount,
      bankCode: transaction.payer_bank_code,
      instructionId: refundKey,
      refund: {},
    });

    await this._outboxService.pushToOutbox(
      qtx,
      refundKey,
      transaction.transaction_id,
      'bank.instruction.v1',
      refundReq,
    );
  }

  async _handleRefundSuccess(client, qtx, transaction) {
    await qtx.updateDebitLeg({
      transactionId: transaction.transaction_id,
      status: 'REFUNDED',
    });

    const payload = await encode('PaymentResponse', {
      transactionId: transaction.transaction_id,
      status: 'FAILED',
    });

    await this._outboxService.pushToOutbox(
      qtx,
      `${transaction.transaction_id}_REFUNDED`,
      transaction.transaction_id,
      'payment.response.v1',
      payload,
    );
  }

  async _handleRefundFailure(client, qtx, transaction) {
    const failureReason = 'Credit failed after retries and the refund failed; manual intervention is required';
    await qtx.updateDebitLeg({
      transactionId: transaction.transaction_id,
      status: 'MANUAL_INTERVENTION_REQUIRED',
      failureReason,
    });

    const payload = await encode('PaymentResponse', {
      transactionId: transaction.transaction_id,
      status: 'MANUAL_INTERVENTION_REQUIRED',
      failureReason,
    });

    await this._outboxService.pushToOutbox(
      qtx,
      `${transaction.transaction_id}_MANUAL_INTERVENTION`,
      transaction.transaction_id,
      'payment.response.v1',
      payload,
    );
  }

  async getStuckTransactions() {
    return this._repo.getStuckTransactions();
  }

  async markAsFailedWithOutBox(transactionId, errorMsg) {
    const client = await this._pool.connect();
    try {
      await client.query('BEGIN');
      const qtx = newQuerier(client);

      try {
        await qtx.getTransaction(transactionId);
        await qtx.updateTransactionStatus({ transactionId, status: 'FAILED' });
      } catch (err) {
        if (!err.message.startsWith('transaction not found:')) throw err;
        console.log(`Transaction ${transactionId} not found. Creating placeholder outbox entry.`);
      }

      const payload = await encode('PaymentResponse', {
        transactionId,
        status: 'FAILED',
        failureReason: errorMsg,
      });

      await this._outboxService.pushToOutbox(
        qtx,
        `${transactionId}_FAILED`,
        transactionId,
        'payment.response.v1',
        payload,
      );

      await client.query('COMMIT');
    } catch (err) {
      await client.query('ROLLBACK');
      throw err;
    } finally {
      client.release();
    }
  }
}

function newTransactionService(repo, pool, bankProducer, outboxService) {
  return new TransactionService(repo, pool, bankProducer, outboxService);
}

module.exports = { TransactionService, newTransactionService };
