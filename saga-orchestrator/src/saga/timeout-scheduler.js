class TimeoutScheduler {
  constructor(store, executor) {
    this.store = store;
    this.executor = executor;
    this.interval = null;
    this.running = false;
    this.processingSet = new Set();
    this.scanIntervalMs = parseInt(process.env.TIMEOUT_SCAN_INTERVAL_MS || '10000', 10);
    this.batchSize = parseInt(process.env.TIMEOUT_BATCH_SIZE || '100', 10);
  }

  start() {
    if (this.running) return;
    this.running = true;

    this._tick().catch(err => {
      console.error('[TimeoutScheduler] Initial tick error:', err);
    });

    this.interval = setInterval(() => {
      this._tick().catch(err => {
        console.error('[TimeoutScheduler] Tick error:', err);
      });
    }, this.scanIntervalMs);

    console.log(`[TimeoutScheduler] Started, scan interval=${this.scanIntervalMs}ms batch=${this.batchSize}`);
  }

  stop() {
    this.running = false;
    if (this.interval) {
      clearInterval(this.interval);
      this.interval = null;
    }
    console.log('[TimeoutScheduler] Stopped');
  }

  async _tick() {
    if (!this.running) return;

    const tasks = await this.store.pullDueTimeouts(Date.now(), this.batchSize);
    if (tasks.length === 0) return;

    console.log(`[TimeoutScheduler] Found ${tasks.length} due timeout tasks`);

    for (const task of tasks) {
      if (this.processingSet.has(task.sagaId)) continue;

      this.processingSet.add(task.sagaId);

      this._processTask(task)
        .finally(() => {
          this.processingSet.delete(task.sagaId);
        });
    }
  }

  async _processTask(task) {
    const { sagaId } = task;

    try {
      const claimed = await this.store.markTimeoutInFlight(sagaId);
      if (!claimed) {
        return;
      }

      console.log(`[TimeoutScheduler] Processing timeout: saga=${sagaId}`);

      const result = await this.executor.timeoutSaga(sagaId);
      
      if (result && result.status === 'COMPENSATED') {
        console.log(`[TimeoutScheduler] Saga ${sagaId} timed out and fully compensated`);
      } else if (result && result.status === 'COMPENSATION_FAILED') {
        console.warn(`[TimeoutScheduler] Saga ${sagaId} timed out but compensation failed`);
      }
    } catch (err) {
      console.error(`[TimeoutScheduler] Error processing saga=${sagaId}:`, err.message);
      
      try {
        const saga = await this.store.getSaga(sagaId);
        if (saga && saga.timeoutAt) {
          const timeoutAt = new Date(saga.timeoutAt).getTime();
          await this.store.scheduleTimeout(sagaId, timeoutAt);
        }
      } catch (retryErr) {
        console.error(`[TimeoutScheduler] Failed to reschedule timeout saga=${sagaId}:`, retryErr.message);
      }
    }
  }
}

module.exports = TimeoutScheduler;
