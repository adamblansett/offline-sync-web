import { describe, expect, it } from 'vitest';
import {
  MemoryOutboxStorage,
  MemoryTabLock,
  calculateBackoffDelay,
  createOfflineSyncQueue,
  fieldLevelMerge,
  type OutboxMutation,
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
});
