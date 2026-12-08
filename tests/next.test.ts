import { describe, expect, it } from 'vitest';
import { createOfflineSyncQueue } from '../src/index.js';
import { createClientSyncBoundary } from '../src/next/index.js';

describe('Next.js SSR boundary adapter', () => {
  it('returns safe empty/offline state on the server without initializing the client queue', async () => {
    let factoryCalls = 0;
    const boundary = createClientSyncBoundary({
      isBrowser: () => false,
      createQueue: () => {
        factoryCalls += 1;
        return createOfflineSyncQueue({
          transport: async () => ({ status: 'ok' }),
        });
      },
    });

    expect(boundary.isClient).toBe(false);
    expect(boundary.mount()).toBeNull();
    expect(boundary.getQueue()).toBeNull();
    expect(factoryCalls).toBe(0);

    const snapshot = boundary.getSnapshot();
    expect(snapshot).toEqual({
      status: 'offline',
      online: false,
      paused: false,
      syncing: false,
      pendingCount: 0,
      deadLetterCount: 0,
      mutations: [],
      lastSyncAt: null,
      lastError: null,
    });
    expect(boundary.getServerSnapshot()).toEqual(snapshot);

    const unsubscribe = boundary.subscribe(() => {});
    unsubscribe();

    const flushResult = await boundary.flush();
    expect(flushResult.skipped).toBe(true);
    expect(flushResult.reason).toBe('offline');

    await expect(
      boundary.enqueue({
        entity: 'todos',
        entityId: '1',
        operation: 'create',
        payload: { title: 'SSR' },
      }),
    ).rejects.toThrow('cannot enqueue mutations on the server');
  });

  it('initializes queue in browser, tracks mutations, and flushes cleanly', async () => {
    let factoryCalls = 0;
    const boundary = createClientSyncBoundary<{ title: string }>({
      isBrowser: () => true,
      createQueue: () => {
        factoryCalls += 1;
        return createOfflineSyncQueue({
          initialOnline: true,
          transport: async () => ({ status: 'ok' }),
        });
      },
    });

    expect(boundary.isClient).toBe(true);
    const queue = boundary.mount();
    expect(queue).not.toBeNull();
    expect(factoryCalls).toBe(1);

    const observedCounts: number[] = [];
    const unsubscribe = boundary.subscribe((state) => {
      observedCounts.push(state.pendingCount);
    });

    await boundary.enqueue({
      entity: 'todos',
      entityId: 'n1',
      operation: 'create',
      payload: { title: 'Hydrated mutation' },
    });
    expect(boundary.getSnapshot().pendingCount).toBe(1);

    const result = await boundary.flush();
    expect(result.succeeded).toBe(1);
    expect(boundary.getSnapshot().pendingCount).toBe(0);
    expect(observedCounts).toContain(1);
    expect(observedCounts).toContain(0);

    unsubscribe();
    boundary.destroy();
  });
});
