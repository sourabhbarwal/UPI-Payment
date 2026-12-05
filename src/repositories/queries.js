'use strict';

// ---------------------------------------------------------------------------
// Outbox SQL (equivalent of outbox_queries.sql.go)
// ---------------------------------------------------------------------------

const CLEANUP_OUTBOX = `
  DELETE FROM outbox
  WHERE status = 'SENT'
    AND created_at < NOW() - INTERVAL '24 hours'
`;

const CREATE_OUTBOX_ENTRY = `
  INSERT INTO outbox (outbox_key, transaction_id, topic, payload, status)
  VALUES ($1, $2, $3, $4, 'PENDING')
  ON CONFLICT (outbox_key) DO NOTHING
`;

const GET_PENDING_OUTBOX_ENTRIES = `
  WITH candidates AS (
    SELECT outbox_key
    FROM outbox
    WHERE status = 'PENDING'
       OR (status = 'PROCESSING' AND lease_until < NOW())
    ORDER BY created_at ASC
    LIMIT 100
    FOR UPDATE SKIP LOCKED
  )
  UPDATE outbox AS entry
  SET status = 'PROCESSING',
      claim_token = $1,
      lease_until = NOW() + INTERVAL '1 minute'
  FROM candidates
  WHERE entry.outbox_key = candidates.outbox_key
  RETURNING entry.outbox_key, entry.transaction_id, entry.topic, entry.payload,
            entry.status, entry.created_at, entry.claim_token
`;

const UPDATE_OUTBOX_STATUS = `
  UPDATE outbox
  SET status = $2,
      claim_token = NULL,
      lease_until = NULL
  WHERE outbox_key = $1
    AND status = 'PROCESSING'
    AND claim_token = $3
`;

const RELEASE_OUTBOX_CLAIM = `
  UPDATE outbox
  SET status = 'PENDING',
      claim_token = NULL,
      lease_until = NULL
  WHERE outbox_key = $1
    AND status = 'PROCESSING'
    AND claim_token = $2
`;

// ---------------------------------------------------------------------------
// Transaction SQL (equivalent of txn_queries.sql.go)
// ---------------------------------------------------------------------------

const CREATE_TRANSACTION = `
  INSERT INTO transactions (
    transaction_id, payer_account_id, payee_account_id,
    amount, status, payer_bank_code, payee_bank_code
  ) VALUES ($1, $2, $3, $4, $5, $6, $7)
  ON CONFLICT (transaction_id) DO NOTHING
`;

const GET_STUCK_TRANSACTIONS = `
  SELECT transaction_id, payer_account_id, payee_account_id, amount, status,
         retry_count, debit_bank_ref, failure_reason, created_at, updated_at,
         credit_bank_ref, payer_bank_code, payee_bank_code
  FROM transactions
  WHERE (status LIKE '%PENDING' OR status = 'REFUNDING')
    AND updated_at < NOW() - INTERVAL '5 minutes'
  LIMIT 200
`;

const GET_TRANSACTION = `
  SELECT transaction_id, payer_account_id, payee_account_id, amount, status,
         retry_count, debit_bank_ref, failure_reason, created_at, updated_at,
         credit_bank_ref, payer_bank_code, payee_bank_code
  FROM transactions
  WHERE transaction_id = $1
  FOR UPDATE
`;

const INCREMENT_RETRY_COUNT = `
  UPDATE transactions
  SET retry_count = retry_count + 1,
      updated_at  = NOW()
  WHERE transaction_id = $1
`;

const UPDATE_CREDIT_LEG = `
  UPDATE transactions
  SET status          = $2,
      credit_bank_ref = COALESCE($3, credit_bank_ref),
      failure_reason  = COALESCE($4, failure_reason),
      updated_at      = NOW()
  WHERE transaction_id = $1
`;

const UPDATE_DEBIT_LEG = `
  UPDATE transactions
  SET status        = $2,
      debit_bank_ref = COALESCE($3, debit_bank_ref),
      failure_reason = COALESCE($4, failure_reason),
      updated_at    = NOW()
  WHERE transaction_id = $1
`;

const UPDATE_TRANSACTION_STATUS = `
  UPDATE transactions
  SET status = $2
  WHERE transaction_id = $1
`;

const RECORD_BANK_RESPONSE = `
  INSERT INTO bank_response_inbox (transaction_id, response_type, bank_reference_id)
  VALUES ($1, $2, $3)
  ON CONFLICT (transaction_id, response_type, bank_reference_id) DO NOTHING
`;

// ---------------------------------------------------------------------------
// Querier class — wraps a pg client/pool (equivalent of Queries struct in Go)
// ---------------------------------------------------------------------------

class Querier {
  /** @param {import('pg').PoolClient | import('pg').Pool} db */
  constructor(db) {
    this._db = db;
  }

  // ---- Outbox ----

  async cleanupOutbox() {
    await this._db.query(CLEANUP_OUTBOX);
  }

  /**
   * @param {{ outboxKey: string, transactionId: string, topic: string, payload: Buffer }} params
   * @returns {Promise<number>} rowCount
   */
  async createOutboxEntry({ outboxKey, transactionId, topic, payload }) {
    const res = await this._db.query(CREATE_OUTBOX_ENTRY, [
      outboxKey, transactionId, topic, payload,
    ]);
    return res.rowCount;
  }

  /** @returns {Promise<object[]>} */
  async claimPendingOutboxEntries(claimToken) {
    const res = await this._db.query(GET_PENDING_OUTBOX_ENTRIES, [claimToken]);
    return res.rows;
  }

  /** @param {{ outboxKey: string, status: string, claimToken: string }} params */
  async updateOutboxStatus({ outboxKey, status, claimToken }) {
    const res = await this._db.query(UPDATE_OUTBOX_STATUS, [outboxKey, status, claimToken]);
    return res.rowCount;
  }

  /** @param {{ outboxKey: string, claimToken: string }} params */
  async releaseOutboxClaim({ outboxKey, claimToken }) {
    const res = await this._db.query(RELEASE_OUTBOX_CLAIM, [outboxKey, claimToken]);
    return res.rowCount;
  }

  // ---- Transactions ----

  /**
   * @param {{ transactionId, payerAccountId, payeeAccountId, amount, status, payerBankCode, payeeBankCode }} p
   * @returns {Promise<number>} rowCount
   */
  async createTransaction(p) {
    const res = await this._db.query(CREATE_TRANSACTION, [
      p.transactionId, p.payerAccountId, p.payeeAccountId,
      p.amount, p.status, p.payerBankCode, p.payeeBankCode,
    ]);
    return res.rowCount;
  }

  /** @returns {Promise<object[]>} */
  async getStuckTransactions() {
    const res = await this._db.query(GET_STUCK_TRANSACTIONS);
    return res.rows;
  }

  /**
   * @param {string} transactionId
   * @returns {Promise<object>}
   */
  async getTransaction(transactionId) {
    const res = await this._db.query(GET_TRANSACTION, [transactionId]);
    if (res.rowCount === 0) throw new Error(`transaction not found: ${transactionId}`);
    return res.rows[0];
  }

  async incrementRetryCount(transactionId) {
    await this._db.query(INCREMENT_RETRY_COUNT, [transactionId]);
  }

  /**
   * @param {{ transactionId, status, creditBankRef?, failureReason? }} p
   * @returns {Promise<number>} rowCount
   */
  async updateCreditLeg(p) {
    const res = await this._db.query(UPDATE_CREDIT_LEG, [
      p.transactionId, p.status,
      p.creditBankRef || null,
      p.failureReason || null,
    ]);
    return res.rowCount;
  }

  /**
   * @param {{ transactionId, status, debitBankRef?, failureReason? }} p
   * @returns {Promise<number>} rowCount
   */
  async updateDebitLeg(p) {
    const res = await this._db.query(UPDATE_DEBIT_LEG, [
      p.transactionId, p.status,
      p.debitBankRef || null,
      p.failureReason || null,
    ]);
    return res.rowCount;
  }

  /** @param {{ transactionId, status }} p */
  async updateTransactionStatus(p) {
    await this._db.query(UPDATE_TRANSACTION_STATUS, [p.transactionId, p.status]);
  }

  async recordBankResponse({ transactionId, bankReferenceId, responseType }) {
    const res = await this._db.query(RECORD_BANK_RESPONSE, [
      transactionId,
      responseType,
      bankReferenceId,
    ]);
    return res.rowCount;
  }
}

/**
 * Creates a Querier from a pool or a transaction client.
 * Equivalent to repo.New(db) in Go.
 * @param {import('pg').Pool | import('pg').PoolClient} db
 */
function newQuerier(db) {
  return new Querier(db);
}

module.exports = { Querier, newQuerier };
