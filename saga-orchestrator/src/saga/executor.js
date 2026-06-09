const { SAGA_STEPS, SAGA_STATUS, STEP_STATUS, isFinalStatus } = require('./definition');
const {
  OrderClient,
  InventoryClient,
  PaymentClient,
} = require('../grpc/clients');

class SagaExecutor {
  constructor(store) {
    this.store = store;
    this.orderClient = new OrderClient(
      process.env.ORDER_SERVICE_HOST || 'localhost',
      process.env.ORDER_SERVICE_GRPC_PORT || 50051
    );
    this.inventoryClient = new InventoryClient(
      process.env.INVENTORY_SERVICE_HOST || 'localhost',
      process.env.INVENTORY_SERVICE_GRPC_PORT || 50052
    );
    this.paymentClient = new PaymentClient(
      process.env.PAYMENT_SERVICE_HOST || 'localhost',
      process.env.PAYMENT_SERVICE_GRPC_PORT || 50053
    );
  }

  async executeStep(saga, stepIndex) {
    const step = SAGA_STEPS[stepIndex];
    const stepState = saga.steps[stepIndex];
    const payload = saga.payload;

    stepState.status = STEP_STATUS.RUNNING;
    stepState.startedAt = new Date().toISOString();
    saga.updatedAt = new Date().toISOString();
    await this.store.saveSaga(saga);

    try {
      let result;
      switch (step.action) {
        case 'createOrder':
          result = await this.orderClient.createOrder(
            saga.id,
            payload.userId,
            payload.productId,
            payload.quantity,
            payload.amount
          );
          if (!result.success) throw new Error(result.message);
          break;

        case 'deductStock':
          result = await this.inventoryClient.deductStock(
            `${saga.id}:deduct`,
            payload.productId,
            payload.quantity
          );
          if (!result.success) throw new Error(result.message);
          break;

        case 'processPayment':
          result = await this.paymentClient.processPayment(
            `${saga.id}:pay`,
            saga.id,
            payload.userId,
            payload.amount,
            payload.paymentMethod || 'alipay'
          );
          if (!result.success) throw new Error(result.message);
          break;

        default:
          throw new Error(`Unknown action: ${step.action}`);
      }

      stepState.status = STEP_STATUS.SUCCEEDED;
      stepState.completedAt = new Date().toISOString();
      stepState.result = result;
      saga.updatedAt = new Date().toISOString();
      await this.store.saveSaga(saga);

      return true;
    } catch (error) {
      stepState.status = STEP_STATUS.FAILED;
      stepState.error = error.message;
      stepState.completedAt = new Date().toISOString();
      stepState.retries += 1;
      saga.updatedAt = new Date().toISOString();
      await this.store.saveSaga(saga);
      return false;
    }
  }

  async compensateStep(saga, stepIndex) {
    const step = SAGA_STEPS[stepIndex];
    const stepState = saga.steps[stepIndex];
    const payload = saga.payload;

    if (stepState.status === STEP_STATUS.PENDING || stepState.status === STEP_STATUS.COMPENSATED) {
      return true;
    }

    stepState.status = STEP_STATUS.COMPENSATING;
    stepState.compensationStartedAt = new Date().toISOString();
    stepState.compensationRetries += 1;
    saga.updatedAt = new Date().toISOString();
    await this.store.saveSaga(saga);

    try {
      switch (step.compensation) {
        case 'cancelOrder':
          const orderResult = await this.orderClient.cancelOrder(saga.id, 'Saga compensation');
          if (!orderResult.success) throw new Error(orderResult.message);
          break;

        case 'rollbackStock':
          const invResult = await this.inventoryClient.rollbackStock(
            `${saga.id}:deduct`,
            payload.productId,
            payload.quantity
          );
          if (!invResult.success) throw new Error(invResult.message);
          break;

        case 'refundPayment':
          const payResult = await this.paymentClient.refundPayment(
            `${saga.id}:pay`,
            'Saga compensation'
          );
          if (!payResult.success) throw new Error(payResult.message);
          break;

        default:
          throw new Error(`Unknown compensation: ${step.compensation}`);
      }

      stepState.status = STEP_STATUS.COMPENSATED;
      stepState.compensationCompletedAt = new Date().toISOString();
      stepState.nextCompensationAt = null;
      saga.updatedAt = new Date().toISOString();
      await this.store.saveSaga(saga);

      await this.store.completeCompensation(saga.id, stepIndex);

      return true;
    } catch (error) {
      stepState.status = STEP_STATUS.COMPENSATION_FAILED;
      stepState.compensationError = error.message;
      saga.updatedAt = new Date().toISOString();
      await this.store.saveSaga(saga);

      const maxRetries = step.maxCompensationRetries;
      if (stepState.compensationRetries >= maxRetries) {
        await this.store.moveToDeadLetter(saga.id, stepIndex, error.message);
        saga.status = SAGA_STATUS.COMPENSATION_FAILED;
        saga.updatedAt = new Date().toISOString();
        await this.store.saveSaga(saga);
        console.error(`[Compensation] Max retries exceeded for saga=${saga.id} step=${stepIndex}, moved to DLQ`);
        return false;
      }

      const delayMs = step.compensationBaseDelay * Math.pow(2, stepState.compensationRetries - 1);
      const nextRunAt = Date.now() + delayMs;
      stepState.nextCompensationAt = new Date(nextRunAt).toISOString();
      stepState.status = STEP_STATUS.COMPENSATION_SCHEDULED;
      saga.updatedAt = new Date().toISOString();
      await this.store.saveSaga(saga);

      await this.store.scheduleCompensation(saga.id, stepIndex, nextRunAt);
      console.log(`[Compensation] Scheduled retry #${stepState.compensationRetries} for saga=${saga.id} step=${stepIndex} in ${delayMs}ms`);

      return false;
    }
  }

  async executeSaga(saga) {
    const lockAcquired = await this.store.acquireLock(saga.id, 60000);
    if (!lockAcquired) {
      console.log(`[ExecuteSaga] Could not acquire lock for saga=${saga.id}, skipping`);
      return saga;
    }

    try {
      saga.status = SAGA_STATUS.IN_PROGRESS;
      saga.updatedAt = new Date().toISOString();
      await this.store.saveSaga(saga);

      for (let i = saga.currentStep; i < SAGA_STEPS.length; i++) {
        const stepDef = SAGA_STEPS[i];
        const stepState = saga.steps[i];

        if (stepState.status === STEP_STATUS.SUCCEEDED) {
          continue;
        }

        let success = await this.executeStep(saga, i);

        if (!success) {
          if (stepState.retries < stepDef.maxRetries) {
            await this._delay(stepDef.retryDelay * stepState.retries);
            i -= 1;
            continue;
          }

          saga.status = SAGA_STATUS.COMPENSATING;
          saga.error = stepState.error;
          saga.compensatingStep = i;
          saga.updatedAt = new Date().toISOString();
          await this.store.saveSaga(saga);

          await this._startCompensation(saga, i);
          return saga;
        }

        saga.currentStep = i + 1;
        saga.updatedAt = new Date().toISOString();
        await this.store.saveSaga(saga);

        await this.store.extendLock(saga.id, 60000);
      }

      saga.status = SAGA_STATUS.SUCCEEDED;
      saga.updatedAt = new Date().toISOString();
      await this.store.saveSaga(saga);

      return saga;
    } finally {
      await this.store.releaseLock(saga.id);
    }
  }

  async _startCompensation(saga, failedStepIndex) {
    for (let i = failedStepIndex; i >= 0; i--) {
      const stepState = saga.steps[i];

      if (stepState.status === STEP_STATUS.SUCCEEDED ||
          stepState.status === STEP_STATUS.FAILED ||
          stepState.status === STEP_STATUS.COMPENSATION_FAILED ||
          stepState.status === STEP_STATUS.COMPENSATION_SCHEDULED) {

        const compensated = await this.compensateStep(saga, i);

        if (!compensated) {
          saga.compensatingStep = i;
          saga.updatedAt = new Date().toISOString();
          await this.store.saveSaga(saga);
          return;
        }
      }
    }

    saga.status = SAGA_STATUS.COMPENSATED;
    saga.compensatingStep = null;
    saga.updatedAt = new Date().toISOString();
    await this.store.saveSaga(saga);
  }

  async processCompensationTask(sagaId, stepIndex) {
    const saga = await this.store.getSaga(sagaId);
    if (!saga) {
      await this.store.completeCompensation(sagaId, stepIndex);
      return null;
    }

    if (isFinalStatus(saga.status) && saga.steps[stepIndex].status === STEP_STATUS.COMPENSATED) {
      await this.store.completeCompensation(sagaId, stepIndex);
      return saga;
    }

    const lockAcquired = await this.store.acquireLock(sagaId, 30000);
    if (!lockAcquired) {
      return saga;
    }

    try {
      saga.status = SAGA_STATUS.COMPENSATING;
      saga.compensatingStep = stepIndex;
      saga.updatedAt = new Date().toISOString();
      await this.store.saveSaga(saga);

      const stepState = saga.steps[stepIndex];
      if (stepState.status === STEP_STATUS.COMPENSATED) {
        await this.store.completeCompensation(sagaId, stepIndex);
        return this._advanceCompensation(saga, stepIndex);
      }

      const success = await this.compensateStep(saga, stepIndex);
      if (!success) {
        return saga;
      }

      return this._advanceCompensation(saga, stepIndex);
    } finally {
      await this.store.releaseLock(sagaId);
    }
  }

  async _advanceCompensation(saga, currentStepIndex) {
    for (let i = currentStepIndex - 1; i >= 0; i--) {
      const stepState = saga.steps[i];

      if (stepState.status === STEP_STATUS.COMPENSATED) {
        continue;
      }

      if (stepState.status === STEP_STATUS.SUCCEEDED ||
          stepState.status === STEP_STATUS.FAILED ||
          stepState.status === STEP_STATUS.COMPENSATION_FAILED ||
          stepState.status === STEP_STATUS.COMPENSATION_SCHEDULED) {

        const success = await this.compensateStep(saga, i);
        if (!success) {
          saga.compensatingStep = i;
          saga.updatedAt = new Date().toISOString();
          await this.store.saveSaga(saga);
          return saga;
        }
      }
    }

    saga.status = SAGA_STATUS.COMPENSATED;
    saga.compensatingStep = null;
    saga.updatedAt = new Date().toISOString();
    await this.store.saveSaga(saga);

    console.log(`[Compensation] Saga ${saga.id} fully compensated`);
    return saga;
  }

  async timeoutSaga(sagaId) {
    const saga = await this.store.getSaga(sagaId);
    if (!saga) return null;

    if (isFinalStatus(saga.status)) {
      await this.store.completeTimeout(sagaId);
      return saga;
    }

    const lockAcquired = await this.store.acquireLock(sagaId, 30000);
    if (!lockAcquired) {
      return saga;
    }

    try {
      if (isFinalStatus(saga.status)) {
        await this.store.completeTimeout(sagaId);
        return saga;
      }

      saga.timedOut = true;
      saga.timedOutAt = new Date().toISOString();
      saga.error = 'Saga timed out';
      saga.status = SAGA_STATUS.COMPENSATING;
      saga.compensatingStep = SAGA_STEPS.length - 1;
      saga.updatedAt = new Date().toISOString();
      await this.store.saveSaga(saga);

      console.log(`[Timeout] Saga ${sagaId} timed out, starting compensation`);

      await this._startCompensation(saga, SAGA_STEPS.length - 1);

      return saga;
    } finally {
      await this.store.completeTimeout(sagaId);
      await this.store.releaseLock(sagaId);
    }
  }

  async recoverSaga(sagaId) {
    const saga = await this.store.getSaga(sagaId);
    if (!saga) return null;

    if (isFinalStatus(saga.status)) {
      return saga;
    }

    if (saga.status === SAGA_STATUS.IN_PROGRESS || saga.status === SAGA_STATUS.PENDING) {
      return this.executeSaga(saga);
    }

    if (saga.status === SAGA_STATUS.COMPENSATING || 
        saga.status === SAGA_STATUS.FAILED ||
        saga.status === SAGA_STATUS.COMPENSATION_FAILED) {
      
      const lockAcquired = await this.store.acquireLock(sagaId, 30000);
      if (!lockAcquired) return saga;

      try {
        const startStep = saga.compensatingStep !== null && saga.compensatingStep !== undefined
          ? saga.compensatingStep
          : SAGA_STEPS.length - 1;

        return await this._advanceCompensation(saga, startStep);
      } finally {
        await this.store.releaseLock(sagaId);
      }
    }

    return saga;
  }

  _delay(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
  }
}

module.exports = SagaExecutor;
