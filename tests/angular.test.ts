import {
  createEnvironmentInjector,
  runInInjectionContext,
  type EnvironmentInjector,
} from '@angular/core';
import { describe, expect, it } from 'vitest';
import { createOfflineSyncQueue } from '../src/index.js';
import {
  createSyncQueueSignals,
  injectSyncQueue,
  provideOfflineSync,
} from '../src/angular/index.js';

interface ItemPayload {
  name: string;
}

describe('Angular adapter', () => {
  it('provides and injects queue via EnvironmentInjector and updates signals cleanly', async () => {
    const queue = createOfflineSyncQueue<ItemPayload, ItemPayload>({
      transport: async (mutation) => ({ status: 'ok', data: mutation.payload }),
    });

    const envInjector = createEnvironmentInjector(
      [provideOfflineSync(queue)],
      null as unknown as EnvironmentInjector,
    );

    const signals = runInInjectionContext(envInjector, () => {
      const injected = injectSyncQueue<ItemPayload, ItemPayload>();
      expect(injected).toBe(queue);
      return createSyncQueueSignals<ItemPayload, ItemPayload>();
    });

    expect(signals.status()).toBe('idle');
    expect(signals.pendingCount()).toBe(0);

    await signals.enqueue({
      entity: 'items',
      entityId: 'item-1',
      operation: 'create',
      payload: { name: 'Offline item' },
    });
    expect(signals.pendingCount()).toBe(1);

    const flushResult = await signals.flush();
    expect(flushResult.succeeded).toBe(1);
    expect(signals.pendingCount()).toBe(0);

    envInjector.destroy();

    // Verify subscription was torn down when EnvironmentInjector was destroyed
    await queue.enqueue({
      entity: 'items',
      entityId: 'item-2',
      operation: 'create',
      payload: { name: 'Post-destroy' },
    });
    expect(signals.pendingCount()).toBe(0);
  });
});
