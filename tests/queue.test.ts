import { describe, expect, it } from 'vitest';
import {
  MemoryOutboxStorage,
  MemoryTabLock,
  calculateBackoffDelay,
  createOfflineSyncQueue,
  fieldLevelMerge,
  type DeadLetterMutation,
  type OutboxMutation,
  type OutboxStorage,
  type QueueEvent,
} from '../src/index.js';

interface TodoPayload extends Record<string, unknown> {
  title?: string;
  completed?: boolean;
  priority?: number;
}

describe('OfflineSyncQueue', () => {
  it('enqueues mutations, flushes successfully, and emits state transitions', async () => {
    const sent: OutboxMutation<TodoPayload>[] = [];
    const queue = createOfflineSyncQueue<TodoPayload, TodoPayload>({
      storage: new MemoryOutboxStorage(),
      tabLock: new MemoryTabLock(),
      now: () => 1000,
      generateId: () => 'mut-1',
      transport: async (mutation) => {
        sent.push(mutation);
        return { status: 'ok', data: mutation.payload };
      },
    });

    const statuses: string[] = [];
    queue.subscribe((snapshot) => {
      statuses.push(`${snapshot.status}:${snapshot.pendingCount}`);
    });

    await queue.enqueue({
      entity: 'todos',
      entityId: 't1',
      operation: 'create',
      payload: { title: 'Ship v0.1.0', completed: false },
    });

    expect(queue.getSnapshot().pendingCount).toBe(1);

    const flushResult = await queue.flush();
    expect(flushResult.skipped).toBe(false);
    expect(flushResult.succeeded).toBe(1);
    expect(flushResult.remaining).toBe(0);
    expect(sent).toHaveLength(1);
    expect(statuses).toEqual(['idle:1', 'syncing:1', 'syncing:0', 'idle:0']);
  });

  it('coalesces consecutive mutations targeting the same entity and entityId', async () => {
    let tick = 100;
    let seq = 0;
    const queue = createOfflineSyncQueue<TodoPayload, TodoPayload>({
      now: () => (tick += 10),
      generateId: () => `mut-${(seq += 1)}`,
      transport: async () => ({ status: 'ok' }),
    });

    // 1. create + update -> create with merged payload
    await queue.enqueue({
      entity: 'todos',
      entityId: 'todo-1',
      operation: 'create',
      payload: { title: 'Draft', completed: false },
    });
    const mergedCreate = await queue.enqueue({
      entity: 'todos',
      entityId: 'todo-1',
      operation: 'update',
      payload: { completed: true },
    });
    expect(mergedCreate.operation).toBe('create');
    expect(mergedCreate.payload).toEqual({ title: 'Draft', completed: true });
    expect(queue.getSnapshot().pendingCount).toBe(1);

    // 2. create + delete -> cancels out to 0 pending
    await queue.enqueue({
      entity: 'todos',
      entityId: 'todo-1',
      operation: 'delete',
      payload: {},
    });
    expect(queue.getSnapshot().pendingCount).toBe(0);

    // 3. update + update -> update, update + delete -> delete, delete + create -> update
    await queue.enqueue({
      entity: 'todos',
      entityId: 'todo-2',
      operation: 'update',
      payload: { title: 'v1' },
    });
    const mergedUpdate = await queue.enqueue({
      entity: 'todos',
      entityId: 'todo-2',
      operation: 'update',
      payload: { priority: 2 },
    });
    expect(mergedUpdate.operation).toBe('update');
    expect(mergedUpdate.payload).toEqual({ title: 'v1', priority: 2 });

    const coalescedDelete = await queue.enqueue({
      entity: 'todos',
      entityId: 'todo-2',
      operation: 'delete',
      payload: {},
    });
    expect(coalescedDelete.operation).toBe('delete');

    const recreated = await queue.enqueue({
      entity: 'todos',
      entityId: 'todo-2',
      operation: 'create',
      payload: { title: 'Recreated', completed: false },
    });
    expect(recreated.operation).toBe('update');
    expect(recreated.payload).toEqual({
      title: 'Recreated',
      completed: false,
    });
  });

  it('applies deterministic exponential backoff with full jitter and fails after maxAttempts', async () => {
    expect(
      calculateBackoffDelay(1, {
        baseDelayMs: 100,
        maxDelayMs: 1000,
        jitter: 'none',
      }),
    ).toBe(100);
    expect(
      calculateBackoffDelay(3, {
        baseDelayMs: 100,
        maxDelayMs: 1000,
        jitter: 'full',
        random: () => 0.5,
      }),
    ).toBe(200);

    const delays: number[] = [];
    const events: QueueEvent<TodoPayload, TodoPayload>[] = [];
    let attemptCalls = 0;

    const queue = createOfflineSyncQueue<TodoPayload, TodoPayload>({
      backoff: {
        baseDelayMs: 100,
        maxDelayMs: 1000,
        maxAttempts: 3,
        jitter: 'full',
      },
      random: () => 0.5,
      sleep: async (ms) => {
        delays.push(ms);
      },
      transport: async () => {
        attemptCalls += 1;
        return { status: 'retry', error: `transient-${attemptCalls}` };
      },
    });

    queue.onEvent((ev) => events.push(ev));

    await queue.enqueue({
      entity: 'todos',
      entityId: 'retry-1',
      operation: 'update',
      payload: { title: 'Flaky' },
    });

    const result = await queue.flush();
    expect(attemptCalls).toBe(3);
    // attempt 1: floor(0.5 * 100) = 50; attempt 2: floor(0.5 * 200) = 100; attempt 3 hits maxAttempts -> fails
    expect(delays).toEqual([50, 100]);
    expect(result.failed).toBe(1);
    expect(result.remaining).toBe(0);
    expect(
      events.some(
        (ev) => ev.type === 'mutation-failed' && ev.error === 'transient-3',
      ),
    ).toBe(true);
  });

  it('pauses/resumes and defers sync while offline', async () => {
    const syncedIds: string[] = [];
    const queueRef = createOfflineSyncQueue<TodoPayload, TodoPayload>({
      initialOnline: false,
      autoFlushOnReconnect: false,
      coalesce: false,
      transport: async (mutation) => {
        syncedIds.push(mutation.entityId);
        if (mutation.entityId === 'first') {
          queueRef.pause();
        }
        return { status: 'ok' };
      },
    });

    await queueRef.enqueue({
      entity: 'todos',
      entityId: 'first',
      operation: 'create',
      payload: { title: 'One' },
    });
    await queueRef.enqueue({
      entity: 'todos',
      entityId: 'second',
      operation: 'create',
      payload: { title: 'Two' },
    });

    const offlineFlush = await queueRef.flush();
    expect(offlineFlush.skipped).toBe(true);
    expect(offlineFlush.reason).toBe('offline');
    expect(offlineFlush.remaining).toBe(2);

    queueRef.setOnline(true);
    const partialFlush = await queueRef.flush();
    expect(partialFlush.succeeded).toBe(1);
    expect(partialFlush.remaining).toBe(1);
    expect(queueRef.getSnapshot().status).toBe('paused');

    const resumed = await queueRef.resume();
    expect(resumed?.succeeded).toBe(1);
    expect(resumed?.remaining).toBe(0);
    expect(syncedIds).toEqual(['first', 'second']);
  });

  it('resolves conflicts with fieldLevelMerge and replays when replayOnConflict is true', async () => {
    const calls: OutboxMutation<TodoPayload>[] = [];
    let callCount = 0;

    const queue = createOfflineSyncQueue<TodoPayload, TodoPayload>({
      conflictResolver: fieldLevelMerge,
      replayOnConflict: true,
      now: () => 2000,
      transport: async (mutation) => {
        calls.push(mutation);
        callCount += 1;
        if (callCount === 1) {
          return {
            status: 'conflict',
            baseValue: { title: 'Base', completed: false, priority: 1 },
            serverValue: { title: 'Base', completed: true, priority: 1 },
            serverTimestamp: 1500,
          };
        }
        return { status: 'ok', data: mutation.payload };
      },
    });

    await queue.enqueue({
      entity: 'todos',
      entityId: 'c1',
      operation: 'update',
      payload: { title: 'Client Edit', completed: false, priority: 1 },
    });

    const result = await queue.flush();
    expect(result.succeeded).toBe(1);
    expect(result.resolutions).toHaveLength(1);
    expect(result.resolutions[0]?.resolution.metadata.winner).toBe('merged');
    expect(calls).toHaveLength(2);
    expect(calls[1]?.payload).toEqual({
      title: 'Client Edit',
      completed: true,
      priority: 1,
    });
  });

  it('prevents concurrent flush overlap via shared TabLockCoordinator', async () => {
    const sharedLock = new MemoryTabLock();
    let releaseFirstTransport!: () => void;
    const firstStarted = new Promise<void>((resolve) => {
      const storageA = new MemoryOutboxStorage<TodoPayload>();
      const queueA = createOfflineSyncQueue<TodoPayload, TodoPayload>({
        storage: storageA,
        tabLock: sharedLock,
        lockName: 'shared-sync',
        transport: async () => {
          resolve();
          await new Promise<void>((done) => {
            releaseFirstTransport = done;
          });
          return { status: 'ok' };
        },
      });

      const queueB = createOfflineSyncQueue<TodoPayload, TodoPayload>({
        storage: new MemoryOutboxStorage<TodoPayload>(),
        tabLock: sharedLock,
        lockName: 'shared-sync',
        lockIfAvailable: true,
        transport: async () => ({ status: 'ok' }),
      });

      void queueA
        .enqueue({
          entity: 'todos',
          entityId: 'a1',
          operation: 'create',
          payload: { title: 'Tab A' },
        })
        .then(() => {
          const flushAPromise = queueA.flush();
          void firstStarted.then(async () => {
            await queueB.enqueue({
              entity: 'todos',
              entityId: 'b1',
              operation: 'create',
              payload: { title: 'Tab B' },
            });
            const skippedB = await queueB.flush();
            expect(skippedB.skipped).toBe(true);
            expect(skippedB.reason).toBe('lock-unavailable');
            releaseFirstTransport();
          });
          return flushAPromise;
        });
    });

    await firstStarted;
    // Allow microtasks from queueA/queueB assertions to complete
    await new Promise((r) => setTimeout(r, 20));
  });

  it('moves max-attempt-exhausted mutations to DLQ and emits dead-letter events', async () => {
    let tick = 1000;
    const events: QueueEvent<TodoPayload, TodoPayload>[] = [];
    const queue = createOfflineSyncQueue<TodoPayload, TodoPayload>({
      now: () => (tick += 10),
      backoff: {
        baseDelayMs: 10,
        maxDelayMs: 50,
        maxAttempts: 2,
        jitter: 'none',
      },
      sleep: async () => {},
      transport: async () => ({ status: 'retry', error: 'HTTP 503' }),
    });

    queue.onEvent((ev) => events.push(ev));

    const mut = await queue.enqueue({
      id: 'exhaust-1',
      entity: 'todos',
      entityId: 'todo-exhaust',
      operation: 'update',
      payload: { title: 'Fails twice' },
    });

    const result = await queue.flush();
    expect(result.failed).toBe(1);
    expect(result.deadLettered).toBe(1);
    expect(result.remaining).toBe(0);
    expect(result.summary.flushed).toBe(0);
    expect(result.summary.failed).toBe(1);
    expect(result.summary.deadLettered).toBe(1);
    expect(result.summary.conflictsResolved).toBe(0);
    expect(result.summary.durationMs).toBeGreaterThan(0);

    expect(queue.getSnapshot().deadLetterCount).toBe(1);
    expect(queue.getSnapshot().pendingCount).toBe(0);

    const dlq = await queue.getDeadLetters();
    expect(dlq).toHaveLength(1);
    expect(dlq[0]).toMatchObject({
      id: mut.id,
      attempts: 2,
      lastError: 'HTTP 503',
      reason: 'max-attempts',
    });
    expect(dlq[0]?.mutation.id).toBe(mut.id);

    const deadLetterEvents = events.filter(
      (
        ev,
      ): ev is Extract<
        QueueEvent<TodoPayload, TodoPayload>,
        { type: 'dead-letter' }
      > => ev.type === 'dead-letter',
    );
    expect(deadLetterEvents).toHaveLength(1);
    expect(deadLetterEvents[0]?.deadLetter.reason).toBe('max-attempts');
    expect(deadLetterEvents[0]?.deadLetter.attempts).toBe(2);
  });

  it('moves fatal transport errors and fatal conflict replays immediately to DLQ', async () => {
    const deadLettersEmitted: DeadLetterMutation<TodoPayload>[] = [];
    let mode: 'fatal' | 'conflict-then-fatal' = 'fatal';

    const queue = createOfflineSyncQueue<TodoPayload, TodoPayload>({
      conflictResolver: fieldLevelMerge,
      replayOnConflict: true,
      coalesce: false,
      now: () => 5000,
      transport: async (mutation) => {
        if (mutation.entityId === 'fatal-direct') {
          return { status: 'fatal', error: 'HTTP 400 Bad Request' };
        }
        if (mode === 'conflict-then-fatal') {
          mode = 'fatal';
          return {
            status: 'conflict',
            baseValue: { title: 'Base', completed: false },
            serverValue: { title: 'Base', completed: true },
            serverTimestamp: 4000,
          };
        }
        return { status: 'fatal', error: 'HTTP 422 Replay Rejected' };
      },
    });

    queue.onEvent((ev) => {
      if (ev.type === 'dead-letter') {
        deadLettersEmitted.push(ev.deadLetter);
      }
    });

    await queue.enqueue({
      id: 'f1',
      entity: 'todos',
      entityId: 'fatal-direct',
      operation: 'create',
      payload: { title: 'Bad payload' },
    });
    mode = 'conflict-then-fatal';
    await queue.enqueue({
      id: 'f2',
      entity: 'todos',
      entityId: 'fatal-replay',
      operation: 'update',
      payload: { title: 'Conflict then fatal', completed: false },
    });

    const res = await queue.flush();
    expect(res.summary.deadLettered).toBe(2);
    expect(res.summary.failed).toBe(2);
    expect(res.summary.conflictsResolved).toBe(1);
    expect(deadLettersEmitted.map((d) => [d.id, d.reason, d.attempts])).toEqual([
      ['f1', 'fatal', 1],
      ['f2', 'fatal', 1],
    ]);
  });

  it('supports retryDeadLetter(id) to re-queue and succeed on next flush', async () => {
    let shouldFail = true;
    let tick = 100;

    const queue = createOfflineSyncQueue<TodoPayload, TodoPayload>({
      now: () => (tick += 50),
      backoff: { maxAttempts: 1, baseDelayMs: 1, maxDelayMs: 1, jitter: 'none' },
      transport: async () =>
        shouldFail
          ? { status: 'retry', error: 'Downstream timeout' }
          : { status: 'ok' },
    });

    await queue.enqueue({
      id: 'retry-dlq-1',
      entity: 'todos',
      entityId: 't-retry',
      operation: 'update',
      payload: { title: 'Recoverable' },
    });

    const firstFlush = await queue.flush();
    expect(firstFlush.summary.deadLettered).toBe(1);
    expect(queue.getSnapshot().deadLetterCount).toBe(1);
    expect(queue.getSnapshot().pendingCount).toBe(0);

    expect(await queue.retryDeadLetter('non-existent')).toBeUndefined();

    const restored = await queue.retryDeadLetter('retry-dlq-1');
    expect(restored).toBeDefined();
    expect(restored?.attempts).toBe(0);
    expect(restored?.lastError).toBeUndefined();
    expect(queue.getSnapshot().deadLetterCount).toBe(0);
    expect(queue.getSnapshot().pendingCount).toBe(1);
    expect(await queue.getDeadLetters()).toEqual([]);

    shouldFail = false;
    const secondFlush = await queue.flush();
    expect(secondFlush.summary.flushed).toBe(1);
    expect(secondFlush.summary.deadLettered).toBe(0);
    expect(queue.getSnapshot().pendingCount).toBe(0);
    expect(queue.getSnapshot().deadLetterCount).toBe(0);
  });

  it('supports discardDeadLetter(id) and clearDeadLetters() without clearing pending mutations', async () => {
    const queue = createOfflineSyncQueue<TodoPayload, TodoPayload>({
      coalesce: false,
      transport: async (mutation) => {
        if (mutation.entityId.startsWith('bad')) {
          return { status: 'fatal', error: 'Permanent error' };
        }
        return { status: 'ok' };
      },
    });

    await queue.enqueue({
      id: 'd1',
      entity: 'todos',
      entityId: 'bad-1',
      operation: 'create',
      payload: { title: 'Bad 1' },
    });
    await queue.enqueue({
      id: 'd2',
      entity: 'todos',
      entityId: 'bad-2',
      operation: 'create',
      payload: { title: 'Bad 2' },
    });
    await queue.enqueue({
      id: 'd3',
      entity: 'todos',
      entityId: 'bad-3',
      operation: 'create',
      payload: { title: 'Bad 3' },
    });

    await queue.flush();
    expect(queue.getSnapshot().deadLetterCount).toBe(3);

    expect(await queue.discardDeadLetter('d2')).toBe(true);
    expect(await queue.discardDeadLetter('d2')).toBe(false);
    expect(queue.getSnapshot().deadLetterCount).toBe(2);
    expect((await queue.getDeadLetters()).map((d) => d.id)).toEqual(['d1', 'd3']);

    // Enqueue a pending mutation before clearing DLQ; pending item must remain intact
    await queue.enqueue({
      id: 'pending-keep',
      entity: 'todos',
      entityId: 'good-1',
      operation: 'create',
      payload: { title: 'Keep me' },
    });
    await queue.clearDeadLetters();

    expect(queue.getSnapshot().deadLetterCount).toBe(0);
    expect(queue.getSnapshot().pendingCount).toBe(1);
    expect(await queue.getDeadLetters()).toEqual([]);
    expect((await queue.getState()).deadLetterCount).toBe(0);
  });

  it('reports accurate FlushSummary for mixed batches and zeroed summary when skipped', async () => {
    let clock = 1000;
    let conflictCalls = 0;

    const queue = createOfflineSyncQueue<TodoPayload, TodoPayload>({
      coalesce: false,
      conflictResolver: fieldLevelMerge,
      replayOnConflict: false,
      now: () => (clock += 25),
      transport: async (mutation) => {
        if (mutation.entityId === 'ok-item') {
          return { status: 'ok' };
        }
        if (mutation.entityId === 'conflict-item') {
          conflictCalls += 1;
          return {
            status: 'conflict',
            baseValue: { title: 'A', completed: false },
            serverValue: { title: 'A', completed: true },
            serverTimestamp: 900,
          };
        }
        return { status: 'fatal', error: 'Unprocessable' };
      },
    });

    queue.setOnline(false);
    await queue.enqueue({
      id: 'm-ok',
      entity: 'todos',
      entityId: 'ok-item',
      operation: 'create',
      payload: { title: 'OK' },
    });
    const skipped = await queue.flush();
    expect(skipped.skipped).toBe(true);
    expect(skipped.summary).toEqual({
      flushed: 0,
      failed: 0,
      deadLettered: 0,
      conflictsResolved: 0,
      durationMs: 0,
    });

    await queue.enqueue({
      id: 'm-conflict',
      entity: 'todos',
      entityId: 'conflict-item',
      operation: 'update',
      payload: { title: 'Client', completed: false },
    });
    await queue.enqueue({
      id: 'm-fatal',
      entity: 'todos',
      entityId: 'fatal-item',
      operation: 'create',
      payload: { title: 'Fatal' },
    });

    let completedSummary: unknown;
    queue.onEvent((ev) => {
      if (ev.type === 'sync-completed') {
        completedSummary = ev.summary;
      }
    });

    queue.setOnline(true);
    const result = await queue.flush();
    expect(conflictCalls).toBe(1);
    expect(result.summary.flushed).toBe(2);
    expect(result.summary.failed).toBe(1);
    expect(result.summary.deadLettered).toBe(1);
    expect(result.summary.conflictsResolved).toBe(1);
    expect(result.summary.durationMs).toBeGreaterThan(0);
    expect(completedSummary).toEqual(result.summary);
  });

  it('supports DLQ operations via internal fallback when custom OutboxStorage omits DLQ methods', async () => {
    const records = new Map<string, OutboxMutation<TodoPayload>>();
    const minimalStorage: OutboxStorage<TodoPayload> = {
      list: async () => Array.from(records.values()),
      get: async (id) => records.get(id),
      put: async (mutation) => {
        records.set(mutation.id, mutation);
      },
      delete: async (id) => {
        records.delete(id);
      },
      clear: async () => {
        records.clear();
      },
      count: async () => records.size,
    };

    let fail = true;
    const queue = createOfflineSyncQueue<TodoPayload, TodoPayload>({
      storage: minimalStorage,
      transport: async () =>
        fail ? { status: 'fatal', error: 'Boom' } : { status: 'ok' },
    });

    await queue.enqueue({
      id: 'minimal-1',
      entity: 'todos',
      entityId: 'min-1',
      operation: 'create',
      payload: { title: 'Minimal' },
    });

    await queue.flush();
    expect((await queue.getDeadLetters()).map((d) => d.id)).toEqual(['minimal-1']);

    fail = false;
    await queue.retryDeadLetter('minimal-1');
    expect(await queue.getDeadLetters()).toEqual([]);
    const res = await queue.flush();
    expect(res.summary.flushed).toBe(1);
  });
});
