const { v4: uuidv4 } = require('uuid');

const SAGA_STEPS = [
  {
    id: 'create_order',
    name: '创建订单',
    action: 'createOrder',
    compensation: 'cancelOrder',
    maxRetries: 3,
    retryDelay: 1000,
    maxCompensationRetries: 10,
    compensationBaseDelay: 2000,
  },
  {
    id: 'deduct_stock',
    name: '扣减库存',
    action: 'deductStock',
    compensation: 'rollbackStock',
    maxRetries: 3,
    retryDelay: 1000,
    maxCompensationRetries: 10,
    compensationBaseDelay: 2000,
  },
  {
    id: 'process_payment',
    name: '发起支付',
    action: 'processPayment',
    compensation: 'refundPayment',
    maxRetries: 3,
    retryDelay: 2000,
    maxCompensationRetries: 10,
    compensationBaseDelay: 3000,
  },
];

const SAGA_STATUS = {
  PENDING: 'PENDING',
  IN_PROGRESS: 'IN_PROGRESS',
  SUCCEEDED: 'SUCCEEDED',
  FAILED: 'FAILED',
  COMPENSATING: 'COMPENSATING',
  COMPENSATED: 'COMPENSATED',
  COMPENSATION_FAILED: 'COMPENSATION_FAILED',
  TIMED_OUT: 'TIMED_OUT',
};

const STEP_STATUS = {
  PENDING: 'PENDING',
  RUNNING: 'RUNNING',
  SUCCEEDED: 'SUCCEEDED',
  FAILED: 'FAILED',
  COMPENSATING: 'COMPENSATING',
  COMPENSATED: 'COMPENSATED',
  COMPENSATION_FAILED: 'COMPENSATION_FAILED',
  COMPENSATION_SCHEDULED: 'COMPENSATION_SCHEDULED',
};

function createSagaInstance(sagaType, payload, options = {}) {
  const sagaId = uuidv4();
  const now = new Date().toISOString();
  const timeoutSeconds = options.timeoutSeconds || DEFAULT_TIMEOUT_SECONDS;
  const timeoutAt = new Date(Date.now() + timeoutSeconds * 1000).toISOString();

  const steps = SAGA_STEPS.map(step => ({
    id: step.id,
    name: step.name,
    status: STEP_STATUS.PENDING,
    retries: 0,
    compensationRetries: 0,
    nextCompensationAt: null,
    startedAt: null,
    completedAt: null,
    error: null,
    compensationStartedAt: null,
    compensationCompletedAt: null,
    compensationError: null,
  }));

  return {
    id: sagaId,
    type: sagaType,
    status: SAGA_STATUS.PENDING,
    currentStep: 0,
    compensatingStep: null,
    payload,
    steps,
    createdAt: now,
    updatedAt: now,
    error: null,
    timeoutSeconds,
    timeoutAt,
    timedOut: false,
    timedOutAt: null,
  };
}

function isFinalStatus(status) {
  return status === SAGA_STATUS.SUCCEEDED || 
         status === SAGA_STATUS.COMPENSATED ||
         status === SAGA_STATUS.COMPENSATION_FAILED;
}

const DEFAULT_TIMEOUT_SECONDS = 30 * 60;

module.exports = {
  SAGA_STEPS,
  SAGA_STATUS,
  STEP_STATUS,
  createSagaInstance,
  isFinalStatus,
  DEFAULT_TIMEOUT_SECONDS,
};
