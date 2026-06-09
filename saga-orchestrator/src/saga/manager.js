const { createSagaInstance, SAGA_STATUS, STEP_STATUS, isFinalStatus } = require('./definition');
const SagaExecutor = require('./executor');
const CompensationScheduler = require('./compensation-scheduler');
const TimeoutScheduler = require('./timeout-scheduler');
const SagaStore = require('../store/saga-store');

class SagaManager {
  constructor() {
    this.store = new SagaStore();
    this.executor = new SagaExecutor(this.store);
    this.compensationScheduler = new CompensationScheduler(this.store, this.executor);
    this.timeoutScheduler = new TimeoutScheduler(this.store, this.executor);
    this.recoveryInterval = null;
    this.runningSagas = new Set();
  }

  async start() {
    console.log('[SagaManager] Starting...');

    this.compensationScheduler.start();
    this.timeoutScheduler.start();

    await this._recoverAllSagas();

    await this._startRecoveryProcess();

    console.log('[SagaManager] Started successfully');
  }

  async stop() {
    console.log('[SagaManager] Stopping...');

    this.compensationScheduler.stop();
    this.timeoutScheduler.stop();

    if (this.recoveryInterval) {
      clearInterval(this.recoveryInterval);
      this.recoveryInterval = null;
    }

    this.store.disconnect();
    console.log('[SagaManager] Stopped');
  }

  async createSaga(sagaType, payload, options = {}) {
    const saga = createSagaInstance(sagaType, payload, options);
    await this.store.saveSaga(saga);

    const timeoutAt = new Date(saga.timeoutAt).getTime();
    await this.store.scheduleTimeout(saga.id, timeoutAt);

    setImmediate(() => {
      if (this.runningSagas.has(saga.id)) return;
      this.runningSagas.add(saga.id);
      
      this.executor.executeSaga(saga)
        .catch(err => {
          console.error('[SagaManager] Saga execution error:', err);
        })
        .finally(() => {
          this.runningSagas.delete(saga.id);
        });
    });

    return saga;
  }

  async getSaga(sagaId) {
    return this.store.getSaga(sagaId);
  }

  async listSagas(limit = 100, offset = 0, statusFilter = null) {
    return this.store.listSagas(limit, offset, statusFilter);
  }

  async getStatusCounts() {
    return this.store.getStatusCounts();
  }

  async listDeadLetters(limit = 100) {
    return this.store.listDeadLetters(limit);
  }

  async triggerRecovery(sagaId) {
    if (this.runningSagas.has(sagaId)) {
      const saga = await this.store.getSaga(sagaId);
      return saga;
    }

    this.runningSagas.add(sagaId);
    try {
      return await this.executor.recoverSaga(sagaId);
    } finally {
      this.runningSagas.delete(sagaId);
    }
  }

  async _recoverAllSagas() {
    console.log('[SagaManager] Recovering all non-final sagas...');

    const pendingSagas = await this.store.getPendingRecoverySagas();
    console.log(`[SagaManager] Found ${pendingSagas.length} sagas to recover`);

    let recoveredCount = 0;

    for (const saga of pendingSagas) {
      if (this.runningSagas.has(saga.id)) continue;

      try {
        if (saga.status === SAGA_STATUS.IN_PROGRESS || saga.status === SAGA_STATUS.PENDING) {
          this.runningSagas.add(saga.id);
          this.executor.executeSaga(saga)
            .finally(() => {
              this.runningSagas.delete(saga.id);
            });
          recoveredCount++;
        } else if (saga.status === SAGA_STATUS.COMPENSATING || 
                   saga.status === SAGA_STATUS.FAILED ||
                   saga.status === SAGA_STATUS.COMPENSATION_FAILED) {
          const hasScheduled = saga.steps.some(
            s => s.status === STEP_STATUS.COMPENSATION_SCHEDULED || s.status === STEP_STATUS.COMPENSATION_FAILED
          );
          
          if (!hasScheduled) {
            this.runningSagas.add(saga.id);
            this.executor.recoverSaga(saga.id)
              .finally(() => {
                this.runningSagas.delete(saga.id);
              });
          }
          recoveredCount++;
        }
      } catch (err) {
        console.error(`[SagaManager] Failed to recover saga ${saga.id}:`, err.message);
      }
    }

    console.log(`[SagaManager] Recovery complete, triggered ${recoveredCount} sagas`);
  }

  async _startRecoveryProcess() {
    const recoveryIntervalMs = parseInt(process.env.RECOVERY_INTERVAL_MS || '30000', 10);
    
    const runRecovery = async () => {
      try {
        const pendingSagas = await this.store.getPendingRecoverySagas();
        
        for (const saga of pendingSagas) {
          if (this.runningSagas.has(saga.id)) continue;
          
          if (isFinalStatus(saga.status)) continue;

          if (saga.status === SAGA_STATUS.COMPENSATION_FAILED) continue;

          if (saga.status === SAGA_STATUS.COMPENSATING) {
            const hasScheduled = saga.steps.some(
              s => s.status === STEP_STATUS.COMPENSATION_SCHEDULED
            );
            if (hasScheduled) continue;
          }

          this.runningSagas.add(saga.id);
          this.executor.recoverSaga(saga.id)
            .catch(err => {
              console.error(`[RecoveryProcess] Error recovering saga ${saga.id}:`, err.message);
            })
            .finally(() => {
              this.runningSagas.delete(saga.id);
            });
        }
      } catch (err) {
        console.error('[RecoveryProcess] Error:', err);
      }
    };

    this.recoveryInterval = setInterval(runRecovery, recoveryIntervalMs);
    console.log(`[SagaManager] Recovery process started, interval=${recoveryIntervalMs}ms`);
  }

  async getSagaStateGraph(sagaId) {
    const saga = await this.store.getSaga(sagaId);
    if (!saga) return null;

    const steps = saga.steps.map((step, index) => ({
      index,
      id: step.id,
      name: step.name,
      status: step.status,
      retries: step.retries,
      compensationRetries: step.compensationRetries,
      nextCompensationAt: step.nextCompensationAt,
      startedAt: step.startedAt,
      completedAt: step.completedAt,
      error: step.error,
      compensationError: step.compensationError,
      compensationStartedAt: step.compensationStartedAt,
      compensationCompletedAt: step.compensationCompletedAt,
    }));

    return {
      sagaId: saga.id,
      type: saga.type,
      status: saga.status,
      currentStep: saga.currentStep,
      compensatingStep: saga.compensatingStep,
      createdAt: saga.createdAt,
      updatedAt: saga.updatedAt,
      error: saga.error,
      timeoutSeconds: saga.timeoutSeconds,
      timeoutAt: saga.timeoutAt,
      timedOut: saga.timedOut,
      timedOutAt: saga.timedOutAt,
      steps,
      summary: {
        totalSteps: steps.length,
        succeededSteps: steps.filter(s => s.status === 'SUCCEEDED').length,
        failedSteps: steps.filter(s => s.status === 'FAILED').length,
        compensatedSteps: steps.filter(s => s.status === 'COMPENSATED').length,
        pendingSteps: steps.filter(s => s.status === 'PENDING').length,
        totalRetries: steps.reduce((sum, s) => sum + s.retries, 0),
        totalCompensationRetries: steps.reduce((sum, s) => sum + s.compensationRetries, 0),
        isFinal: isFinalStatus(saga.status),
        timedOut: saga.timedOut,
      },
    };
  }
}

module.exports = SagaManager;
