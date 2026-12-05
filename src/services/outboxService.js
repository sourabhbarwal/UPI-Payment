'use strict';

const { newQuerier } = require('../repositories/queries');

class OutboxService {
  /** @param {import('../repositories/queries').Querier} repo */
  constructor(repo) {
    this._repo = repo;
  }

  /**
   * Equivalent to PushToOutbox in Go.
   * @param {import('../repositories/queries').Querier} qtx  — querier wrapping the active transaction
   * @param {string} outboxKey
   * @param {string} transactionId
   * @param {string} topic
   * @param {Buffer} payload
   */
  async pushToOutbox(qtx, outboxKey, transactionId, topic, payload) {
    await qtx.createOutboxEntry({ outboxKey, transactionId, topic, payload });
  }

  async claimPendingOutboxEntries(claimToken) {
    return this._repo.claimPendingOutboxEntries(claimToken);
  }

  async updateOutboxStatus(outboxKey, status, claimToken) {
    const rowCount = await this._repo.updateOutboxStatus({ outboxKey, status, claimToken });
    if (rowCount !== 1) {
      throw new Error(`Outbox claim lost for key ${outboxKey}`);
    }
  }

  async releaseOutboxClaim(outboxKey, claimToken) {
    const rowCount = await this._repo.releaseOutboxClaim({ outboxKey, claimToken });
    if (rowCount !== 1) {
      throw new Error(`Outbox claim lost while releasing key ${outboxKey}`);
    }
  }

  async cleanupOutbox() {
    return this._repo.cleanupOutbox();
  }
}

function newOutboxService(repo) {
  return new OutboxService(repo);
}

module.exports = { OutboxService, newOutboxService };
