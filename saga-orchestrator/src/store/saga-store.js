const Redis = require('ioredis');
const { SAGA_STATUS, isFinalStatus } = require('../saga/definition');

const DEFAULT_FINAL_TTL_SECONDS = 24 * 60 * 60;

class SagaStore {
  constructor(redisOptions = {}) {
    this.redis = new Redis({
      host: process.env.REDIS_HOST || 'localhost',
      port: process.env.REDIS_PORT || 6379,
      password: process.env.REDIS_PASSWORD || null,
      ...redisOptions,
    });
    this.keyPrefix = 'saga:';
    this.indexKey = 'saga:instances';
    this.statusIndexPrefix = 'saga:idx:status:';
    this.compensationQueueKey = 'saga:compensation:queue';
    this.deadLetterKey = 'saga:compensation:dlq';
    this.timeoutQueueKey = 'saga:timeout:queue';
    this.finalTtlSeconds = parseInt(
      process.env.SAGA_FINAL_TTL_SECONDS || String(DEFAULT_FINAL_TTL_SECONDS),
      10
    );
  }

  _key(sagaId) {
    return `${this.keyPrefix}${sagaId}`;
  }

  _statusIndexKey(status) {
    return `${this.statusIndexPrefix}${status}`;
  }

  async saveSaga(saga) {
    const key = this._key(saga.id);
    const data = JSON.stringify(saga);
    const now = Date.now();

    const oldSaga = await this.getSaga(saga.id);
    const oldStatus = oldSaga ? oldSaga.status : null;

    if (isFinalStatus(saga.status) && this.finalTtlSeconds > 0) {
      await this.redis.set(key, data, 'EX', this.finalTtlSeconds);
    } else {
      await this.redis.set(key, data);
    }

    await this.redis.zadd(this.indexKey, now, saga.id);

    if (oldStatus && oldStatus !== saga.status) {
      await this.redis.zrem(this._statusIndexKey(oldStatus), saga.id);
    }

    if (!oldStatus || oldStatus !== saga.status) {
      const score = new Date(saga.updatedAt || saga.createdAt).getTime() || now;
      await this.redis.zadd(this._statusIndexKey(saga.status), score, saga.id);
    }

    if (isFinalStatus(saga.status)) {
      await this.redis.zrem(this.timeoutQueueKey, saga.id);
    }

    return saga;
  }

  async getSaga(sagaId) {
    const key = this._key(sagaId);
    const data = await this.redis.get(key);
    if (!data) return null;
    return JSON.parse(data);
  }

  async updateSaga(sagaId, updates) {
    const saga = await this.getSaga(sagaId);
    if (!saga) return null;
    const updated = { ...saga, ...updates, updatedAt: new Date().toISOString() };
    await this.saveSaga(updated);
    return updated;
  }

  async listSagas(limit = 100, offset = 0, statusFilter = null) {
    let ids;
    if (statusFilter) {
      ids = await this.redis.zrevrange(
        this._statusIndexKey(statusFilter),
        offset,
        offset + limit - 1
      );
    } else {
      ids = await this.redis.zrevrange(this.indexKey, offset, offset + limit - 1);
    }

    const sagas = [];
    for (const id of ids) {
      const saga = await this.getSaga(id);
      if (saga) sagas.push(saga);
    }
    return sagas;
  }

  async countByStatus(status) {
    const count = await this.redis.zcard(this._statusIndexKey(status));
    return count;
  }

  async getStatusCounts() {
    const statuses = Object.values(SAGA_STATUS);
    const counts = {};
    for (const status of statuses) {
      counts[status] = await this.countByStatus(status);
    }
    return counts;
  }

  async getPendingRecoverySagas() {
    const nonFinalStatuses = [
      SAGA_STATUS.PENDING,
      SAGA_STATUS.IN_PROGRESS,
      SAGA_STATUS.COMPENSATING,
      SAGA_STATUS.FAILED,
      SAGA_STATUS.COMPENSATION_FAILED,
    ];

    const allIds = new Set();
    for (const status of nonFinalStatuses) {
      const ids = await this.redis.zrange(this._statusIndexKey(status), 0, -1);
      for (const id of ids) {
        allIds.add(id);
      }
    }

    const sagas = [];
    for (const id of allIds) {
      const saga = await this.getSaga(id);
      if (saga) sagas.push(saga);
    }
    return sagas;
  }

  async scheduleCompensation(sagaId, stepIndex, runAtTimestamp) {
    const member = `${sagaId}:${stepIndex}`;
    await this.redis.zadd(this.compensationQueueKey, runAtTimestamp, member);
    console.log(`[CompensationScheduler] Scheduled compensation for saga=${sagaId} step=${stepIndex} at ${new Date(runAtTimestamp).toISOString()}`);
  }

  async cancelCompensation(sagaId, stepIndex) {
    const member = `${sagaId}:${stepIndex}`;
    await this.redis.zrem(this.compensationQueueKey, member);
  }

  async pullDueCompensations(now = Date.now(), limit = 100) {
    const members = await this.redis.zrangebyscore(
      this.compensationQueueKey,
      '-inf',
      now,
      'LIMIT',
      0,
      limit
    );
    
    const tasks = [];
    for (const member of members) {
      const [sagaId, stepIndexStr] = member.split(':');
      const stepIndex = parseInt(stepIndexStr, 10);
      tasks.push({ sagaId, stepIndex, member });
    }
    return tasks;
  }

  async markCompensationInFlight(member, sagaId, stepIndex) {
    const removed = await this.redis.zrem(this.compensationQueueKey, member);
    if (removed === 0) return false;

    const inflightKey = `saga:compensation:inflight:${sagaId}:${stepIndex}`;
    await this.redis.setex(inflightKey, 300, String(Date.now()));
    return true;
  }

  async completeCompensation(sagaId, stepIndex) {
    const member = `${sagaId}:${stepIndex}`;
    await this.redis.zrem(this.compensationQueueKey, member);
    const inflightKey = `saga:compensation:inflight:${sagaId}:${stepIndex}`;
    await this.redis.del(inflightKey);
  }

  async moveToDeadLetter(sagaId, stepIndex, error) {
    const member = `${sagaId}:${stepIndex}`;
    await this.redis.zrem(this.compensationQueueKey, member);
    
    const dlqEntry = {
      sagaId,
      stepIndex,
      error,
      failedAt: new Date().toISOString(),
    };
    await this.redis.zadd(this.deadLetterKey, Date.now(), JSON.stringify(dlqEntry));
    
    const inflightKey = `saga:compensation:inflight:${sagaId}:${stepIndex}`;
    await this.redis.del(inflightKey);
    
    console.error(`[CompensationScheduler] Moved to DLQ: saga=${sagaId} step=${stepIndex} error=${error}`);
  }

  async listDeadLetters(limit = 100) {
    const members = await this.redis.zrevrange(this.deadLetterKey, 0, limit - 1);
    return members.map(m => {
      try { return JSON.parse(m); } catch { return m; }
    });
  }

  async scheduleTimeout(sagaId, timeoutAtTimestamp) {
    await this.redis.zadd(this.timeoutQueueKey, timeoutAtTimestamp, sagaId);
    console.log(`[TimeoutScheduler] Scheduled timeout for saga=${sagaId} at ${new Date(timeoutAtTimestamp).toISOString()}`);
  }

  async cancelTimeout(sagaId) {
    await this.redis.zrem(this.timeoutQueueKey, sagaId);
  }

  async pullDueTimeouts(now = Date.now(), limit = 100) {
    const sagaIds = await this.redis.zrangebyscore(
      this.timeoutQueueKey,
      '-inf',
      now,
      'LIMIT',
      0,
      limit
    );
    return sagaIds.map(sagaId => ({ sagaId }));
  }

  async markTimeoutInFlight(sagaId) {
    const removed = await this.redis.zrem(this.timeoutQueueKey, sagaId);
    if (removed === 0) return false;

    const inflightKey = `saga:timeout:inflight:${sagaId}`;
    await this.redis.setex(inflightKey, 300, String(Date.now()));
    return true;
  }

  async completeTimeout(sagaId) {
    const inflightKey = `saga:timeout:inflight:${sagaId}`;
    await this.redis.del(inflightKey);
  }

  async deleteSaga(sagaId) {
    const key = this._key(sagaId);
    const saga = await this.getSaga(sagaId);

    await this.redis.del(key);
    await this.redis.zrem(this.indexKey, sagaId);

    if (saga && saga.status) {
      await this.redis.zrem(this._statusIndexKey(saga.status), sagaId);
    }

    for (let i = 0; i < 10; i++) {
      await this.redis.zrem(this.compensationQueueKey, `${sagaId}:${i}`);
    }

    await this.redis.zrem(this.timeoutQueueKey, sagaId);
    return true;
  }

  async acquireLock(sagaId, ttl = 30000) {
    const lockKey = `lock:${this._key(sagaId)}`;
    const result = await this.redis.set(lockKey, '1', 'PX', ttl, 'NX');
    return result === 'OK';
  }

  async releaseLock(sagaId) {
    const lockKey = `lock:${this._key(sagaId)}`;
    await this.redis.del(lockKey);
  }

  async extendLock(sagaId, ttl = 30000) {
    const lockKey = `lock:${this._key(sagaId)}`;
    const exists = await this.redis.exists(lockKey);
    if (exists) {
      await this.redis.pexpire(lockKey, ttl);
      return true;
    }
    return false;
  }

  disconnect() {
    this.redis.disconnect();
  }
}

module.exports = SagaStore;
module.exports.DEFAULT_FINAL_TTL_SECONDS = DEFAULT_FINAL_TTL_SECONDS;
