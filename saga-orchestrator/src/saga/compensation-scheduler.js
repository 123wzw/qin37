class CompensationScheduler {
  constructor(store, executor) {
    this.store = store;
    this.executor = executor;
    this.interval = null;
    this.running = false;
    this.processingSet = new Set();
    this.scanIntervalMs = parseInt(process.env.COMPENSATION_SCAN_INTERVAL_MS || '5000', 10);
    this.batchSize = parseInt(process.env.COMPENSATION_BATCH_SIZE || '50', 10);
  }

  start() {
    if (this.running) return;
    this.running = true;

    this._tick().catch(err => {
      console.error('[CompensationScheduler] Initial tick error:', err);
    });

    this.interval = setInterval(() => {
      this._tick().catch(err => {
        console.error('[CompensationScheduler] Tick error:', err);
      });
    }, this.scanIntervalMs);

    console.log(`[CompensationScheduler] Started, scan interval=${this.scanIntervalMs}ms batch=${this.batchSize}`);
  }

  stop() {
    this.running = false;
    if (this.interval) {
      clearInterval(this.interval);
      this.interval = null;
    }
    console.log('[CompensationScheduler] Stopped');
  }

  async _tick() {
    if (!this.running) return;

    const tasks = await this.store.pullDueCompensations(Date.now(), this.batchSize);
    if (tasks.length === 0) return;

    console.log(`[CompensationScheduler] Found ${tasks.length} due compensation tasks`);

    for (const task of tasks) {
      const taskKey = `${task.sagaId}:${task.stepIndex}`;
      if (this.processingSet.has(taskKey)) continue;

      this.processingSet.add(taskKey);

      this._processTask(task)
        .finally(() => {
          this.processingSet.delete(taskKey);
        });
    }
  }

  async _processTask(task) {
    const { sagaId, stepIndex, member } = task;

    try {
      const claimed = await this.store.markCompensationInFlight(member, sagaId, stepIndex);
      if (!claimed) {
        return;
      }

      console.log(`[CompensationScheduler] Processing compensation: saga=${sagaId} step=${stepIndex}`);

      const result = await this.executor.processCompensationTask(sagaId, stepIndex);
      
      if (result && result.status === 'COMPENSATED') {
        console.log(`[CompensationScheduler] Saga ${sagaId} fully compensated`);
      } else if (result && result.status === 'COMPENSATION_FAILED') {
        console.warn(`[CompensationScheduler] Saga ${sagaId} compensation failed, moved to DLQ`);
      }
    } catch (err) {
      console.error(`[CompensationScheduler] Error processing saga=${sagaId} step=${stepIndex}:`, err.message);
      
      try {
        const saga = await this.store.getSaga(sagaId);
        if (saga && saga.steps[stepIndex]) {
          const stepState = saga.steps[stepIndex];
          if (stepState.nextCompensationAt) {
            const nextRunAt = new Date(stepState.nextCompensationAt).getTime();
            await this.store.scheduleCompensation(sagaId, stepIndex, nextRunAt);
          }
        }
      } catch (retryErr) {
        console.error(`[CompensationScheduler] Failed to reschedule saga=${sagaId} step=${stepIndex}:`, retryErr.message);
      }
    }
  }
}

module.exports = CompensationScheduler;
