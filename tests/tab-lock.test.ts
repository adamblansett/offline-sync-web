import { describe, expect, it } from 'vitest';
import {
  MemoryTabLock,
  WebLocksTabLock,
  type BroadcastChannelConstructorLike,
  type BroadcastChannelLike,
} from '../src/index.js';

function createMockBroadcastChannelFactory(): BroadcastChannelConstructorLike {
  const channels = new Map<string, Set<MockChannel>>();

  class MockChannel implements BroadcastChannelLike {
    onmessage: ((event: { data: unknown }) => void) | null = null;
    private closed = false;

    constructor(private readonly name: string) {
      let group = channels.get(name);
      if (!group) {
        group = new Set<MockChannel>();
        channels.set(name, group);
      }
      group.add(this);
    }

    postMessage(message: unknown): void {
      if (this.closed) {
        return;
      }
      const peers = channels.get(this.name);
      if (!peers) {
        return;
      }
      for (const peer of peers) {
        if (peer !== this && !peer.closed && peer.onmessage) {
          queueMicrotask(() => {
            peer.onmessage?.({ data: message });
          });
        }
      }
    }

    close(): void {
      this.closed = true;
      channels.get(this.name)?.delete(this);
    }
  }

  return MockChannel;
}

describe('TabLockCoordinator implementations', () => {
  it('enforces mutual exclusion and ifAvailable semantics in MemoryTabLock', async () => {
    const lock = new MemoryTabLock();
    expect(lock.mode).toBe('memory');

    const first = await lock.acquire('sync-queue');
    expect(first).not.toBeNull();
    expect(first?.released).toBe(false);

    const immediateFail = await lock.acquire('sync-queue', {
      ifAvailable: true,
    });
    expect(immediateFail).toBeNull();

    let queuedAcquired = false;
    const queuedPromise = lock.acquire('sync-queue').then((handle) => {
      queuedAcquired = true;
      return handle;
    });

    await Promise.resolve();
    expect(queuedAcquired).toBe(false);

    await first!.release();
    expect(first!.released).toBe(true);

    const second = await queuedPromise;
    expect(queuedAcquired).toBe(true);
    expect(second).not.toBeNull();
    await second!.release();
  });

  it('coordinates via navigator.locks when LockManager is present', async () => {
    const held = new Set<string>();
    const mockLocks = {
      async request<T>(
        name: string,
        optionsOrCallback: LockOptions | LockGrantedCallback<T>,
        maybeCallback?: LockGrantedCallback<T>,
      ): Promise<T> {
        const options =
          typeof optionsOrCallback === 'function' ? {} : optionsOrCallback;
        const callback =
          typeof optionsOrCallback === 'function'
            ? optionsOrCallback
            : maybeCallback!;

        if (held.has(name)) {
          if (options.ifAvailable) {
            return callback(null);
          }
          if (options.signal?.aborted) {
            throw new DOMException('Aborted', 'AbortError');
          }
          return new Promise<T>((_resolve, reject) => {
            options.signal?.addEventListener('abort', () => {
              reject(new DOMException('Aborted', 'AbortError'));
            });
          });
        }

        held.add(name);
        try {
          return await callback({ name, mode: 'exclusive' });
        } finally {
          held.delete(name);
        }
      },
    } as unknown as LockManager;

    const coordinator = new WebLocksTabLock({ locks: mockLocks });
    expect(coordinator.mode).toBe('web-locks');

    const handle = await coordinator.acquire('outbox');
    expect(handle).not.toBeNull();

    const contended = await coordinator.acquire('outbox', { ifAvailable: true });
    expect(contended).toBeNull();

    const timedOut = await coordinator.acquire('outbox', { timeoutMs: 10 });
    expect(timedOut).toBeNull();

    await handle!.release();
    const reacquired = await coordinator.acquire('outbox', {
      ifAvailable: true,
    });
    expect(reacquired).not.toBeNull();
    await reacquired!.release();
  });

  it('falls back to BroadcastChannel coordination when navigator.locks is absent', async () => {
    const MockBroadcastChannel = createMockBroadcastChannelFactory();
    const tabA = new WebLocksTabLock({
      locks: undefined,
      BroadcastChannel: MockBroadcastChannel,
      probeTimeoutMs: 10,
      tabId: 'tab-a',
    });
    const tabB = new WebLocksTabLock({
      locks: undefined,
      BroadcastChannel: MockBroadcastChannel,
      probeTimeoutMs: 10,
      tabId: 'tab-b',
    });

    expect(tabA.mode).toBe('broadcast-channel');
    expect(tabB.mode).toBe('broadcast-channel');

    const handleA = await tabA.acquire('shared-outbox');
    expect(handleA).not.toBeNull();

    const handleBImmediate = await tabB.acquire('shared-outbox', {
      ifAvailable: true,
    });
    expect(handleBImmediate).toBeNull();

    const waitForB = tabB.acquire('shared-outbox', { timeoutMs: 250 });
    await handleA!.release();

    const handleB = await waitForB;
    expect(handleB).not.toBeNull();
    await handleB!.release();

    tabA.destroy();
    tabB.destroy();
  });

  it('falls back to memory mode in SSR environments without Web Locks or BroadcastChannel', async () => {
    const ssrLock = new WebLocksTabLock({
      locks: undefined,
      BroadcastChannel: undefined,
    });
    expect(ssrLock.mode).toBe('memory');

    const result = await ssrLock.withLock('ssr-job', async () => 42);
    expect(result).toEqual({ acquired: true, value: 42 });
  });
});
