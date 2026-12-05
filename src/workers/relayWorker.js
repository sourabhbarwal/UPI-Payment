'use strict';

const { randomUUID } = require('crypto');
const { waitForSignal } = require('../utils/wait');

class RelayWorker {
  /**
   * @param {import('../services/outboxService').OutboxService} outboxService
   * @param {import('../kafka/producer').Producer} producer
   */
  constructor(outboxService, producer) {
    this._outboxService = outboxService;
    this._producer = producer;
  }

  async _processOutbox() {
    let entries;
    const claimToken = randomUUID();
    try {
      entries = await this._outboxService.claimPendingOutboxEntries(claimToken);
    } catch (err) {
      console.error('Relay: failed to fetch outbox:', err);
      return;
    }

    for (const entry of entries) {
      console.log('processing outbox entries');
      try {
        await this._producer.produceEvent(entry.transaction_id, entry.payload, entry.topic);
        console.log('bank request produced from core service');
      } catch (err) {
        console.error(`Relay: failed to publish txn ${entry.transaction_id}:`, err);
        try {
          await this._outboxService.releaseOutboxClaim(entry.outbox_key, claimToken);
        } catch (releaseErr) {
          console.error(`Relay: failed to release claim for ${entry.transaction_id}:`, releaseErr);
        }
        continue;
      }

      try {
        await this._outboxService.updateOutboxStatus(entry.outbox_key, 'SENT', claimToken);
      } catch (err) {
        console.error(`Relay: failed to update status for ${entry.transaction_id}:`, err);
      }
    }
  }

  /**
   * Polls the outbox every 200 ms.
   * Equivalent to StartRelayingOutboxEntries in Go.
   * @param {AbortSignal} signal
   */
  async startRelayingOutboxEntries(signal) {
    console.log('Relay worker started');
    const INTERVAL_MS = 200;

    while (!signal.aborted) {
      await this._processOutbox();
      await waitForSignal(signal, INTERVAL_MS);
    }
  }

  /**
   * Cleans up old SENT outbox entries every 10 hours.
   * Equivalent to StartCleanupOutbox in Go.
   * @param {AbortSignal} signal
   */
  async startCleanupOutbox(signal) {
    const INTERVAL_MS = 10 * 60 * 60 * 1000; // 10 hours

    while (!signal.aborted) {
      await waitForSignal(signal, INTERVAL_MS);
      if (signal.aborted) break;
      try {
        await this._outboxService.cleanupOutbox();
        console.log('Cleanup: successfully pruned old SENT entries');
      } catch (err) {
        console.error('Cleanup: failed to prune outbox:', err);
      }
    }
  }
}

function newRelayWorker(outboxService, producer) {
  return new RelayWorker(outboxService, producer);
}

module.exports = { RelayWorker, newRelayWorker };
