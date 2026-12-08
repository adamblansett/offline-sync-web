export interface TabLockAcquireOptions {
  ifAvailable?: boolean;
  timeoutMs?: number;
}

export interface TabLockHandle {
  readonly lockName: string;
  readonly released: boolean;
  release(): Promise<void>;
}

export type TabLockExecutionResult<T> =
  | { acquired: true; value: T }
  | { acquired: false };

export interface TabLockCoordinator {
  readonly mode: 'web-locks' | 'broadcast-channel' | 'memory';
  acquire(
    lockName: string,
    options?: TabLockAcquireOptions,
  ): Promise<TabLockHandle | null>;
  withLock<T>(
    lockName: string,
    fn: () => Promise<T>,
    options?: TabLockAcquireOptions,
  ): Promise<TabLockExecutionResult<T>>;
  destroy?(): void;
}

interface Waiter {
  resolve: (handle: TabLockHandle | null) => void;
  timer: ReturnType<typeof setTimeout> | null;
  settled: boolean;
}

/**
 * Deterministic in-process lock coordinator with FIFO queueing.
 */
export class MemoryTabLock implements TabLockCoordinator {
  readonly mode = 'memory' as const;
  private readonly heldLocks = new Set<string>();
  private readonly waiters = new Map<string, Waiter[]>();

  async acquire(
    lockName: string,
    options: TabLockAcquireOptions = {},
  ): Promise<TabLockHandle | null> {
    if (!this.heldLocks.has(lockName)) {
      this.heldLocks.add(lockName);
      return this.createHandle(lockName);
    }

    if (options.ifAvailable) {
      return null;
    }

    return new Promise<TabLockHandle | null>((resolve) => {
      const queue = this.waiters.get(lockName) ?? [];
      const waiter: Waiter = {
        resolve,
        timer: null,
        settled: false,
      };

      if (options.timeoutMs !== undefined && options.timeoutMs >= 0) {
        waiter.timer = setTimeout(() => {
          if (waiter.settled) {
            return;
          }
          waiter.settled = true;
          const current = this.waiters.get(lockName);
          if (current) {
            const idx = current.indexOf(waiter);
            if (idx >= 0) {
              current.splice(idx, 1);
            }
            if (current.length === 0) {
              this.waiters.delete(lockName);
            }
          }
          resolve(null);
        }, options.timeoutMs);
      }

      queue.push(waiter);
      this.waiters.set(lockName, queue);
    });
  }

  async withLock<T>(
    lockName: string,
    fn: () => Promise<T>,
    options?: TabLockAcquireOptions,
  ): Promise<TabLockExecutionResult<T>> {
    const handle = await this.acquire(lockName, options);
    if (!handle) {
      return { acquired: false };
    }
    try {
      const value = await fn();
      return { acquired: true, value };
    } finally {
      await handle.release();
    }
  }

  private createHandle(lockName: string): TabLockHandle {
    let released = false;
    return {
      lockName,
      get released() {
        return released;
      },
      release: async () => {
        if (released) {
          return;
        }
        released = true;
        this.releaseLock(lockName);
      },
    };
  }

  private releaseLock(lockName: string): void {
    const queue = this.waiters.get(lockName);
    while (queue && queue.length > 0) {
      const next = queue.shift();
      if (!next || next.settled) {
        continue;
      }
      next.settled = true;
      if (next.timer !== null) {
        clearTimeout(next.timer);
      }
      if (queue.length === 0) {
        this.waiters.delete(lockName);
      }
      next.resolve(this.createHandle(lockName));
      return;
    }
    this.waiters.delete(lockName);
    this.heldLocks.delete(lockName);
  }
}

export interface BroadcastChannelLike {
  postMessage(message: unknown): void;
  close(): void;
  onmessage: ((event: { data: unknown }) => void) | null;
}

export type BroadcastChannelConstructorLike = new (
  name: string,
) => BroadcastChannelLike;

export interface WebLocksTabLockOptions {
  locks?: LockManager;
  BroadcastChannel?: BroadcastChannelConstructorLike;
  channelPrefix?: string;
  probeTimeoutMs?: number;
  tabId?: string;
}

type BroadcastMessage =
  | { type: 'probe'; lockName: string; senderId: string }
  | { type: 'held'; lockName: string; senderId: string }
  | { type: 'release'; lockName: string; senderId: string };

function isBroadcastMessage(value: unknown): value is BroadcastMessage {
  if (typeof value !== 'object' || value === null) {
    return false;
  }
  const candidate = value as Record<string, unknown>;
  return (
    (candidate['type'] === 'probe' ||
      candidate['type'] === 'held' ||
      candidate['type'] === 'release') &&
    typeof candidate['lockName'] === 'string' &&
    typeof candidate['senderId'] === 'string'
  );
}

function createDefaultTabId(): string {
  if (
    typeof globalThis.crypto !== 'undefined' &&
    typeof globalThis.crypto.randomUUID === 'function'
  ) {
    return globalThis.crypto.randomUUID();
  }
  return `tab-${Math.random().toString(36).slice(2)}-${Date.now()}`;
}

/**
 * Cross-tab lock coordinator using Web Locks API (`navigator.locks`) with
 * `BroadcastChannel` coordination fallback and SSR-safe in-memory fallback.
 */
export class WebLocksTabLock implements TabLockCoordinator {
  readonly mode: 'web-locks' | 'broadcast-channel' | 'memory';
  private readonly lockManager: LockManager | undefined;
  private readonly BroadcastChannelCtor:
    | BroadcastChannelConstructorLike
    | undefined;
  private readonly channelPrefix: string;
  private readonly probeTimeoutMs: number;
  private readonly tabId: string;
  private readonly localLock = new MemoryTabLock();
  private readonly channels = new Map<string, BroadcastChannelLike>();
  private readonly heldBroadcastLocks = new Set<string>();
  private readonly releaseWaiters = new Map<string, Array<() => void>>();

  constructor(options: WebLocksTabLockOptions = {}) {
    this.lockManager =
      'locks' in options
        ? options.locks
        : typeof globalThis.navigator !== 'undefined'
          ? globalThis.navigator.locks
          : undefined;

    this.BroadcastChannelCtor =
      'BroadcastChannel' in options
        ? options.BroadcastChannel
        : typeof globalThis.BroadcastChannel === 'function'
          ? (globalThis.BroadcastChannel as unknown as BroadcastChannelConstructorLike)
          : undefined;

    this.channelPrefix = options.channelPrefix ?? 'offline-sync-web:lock:';
    this.probeTimeoutMs = options.probeTimeoutMs ?? 25;
    this.tabId = options.tabId ?? createDefaultTabId();

    if (this.lockManager) {
      this.mode = 'web-locks';
    } else if (this.BroadcastChannelCtor) {
      this.mode = 'broadcast-channel';
    } else {
      this.mode = 'memory';
    }
  }

  async acquire(
    lockName: string,
    options: TabLockAcquireOptions = {},
  ): Promise<TabLockHandle | null> {
    if (this.mode === 'web-locks' && this.lockManager) {
      return this.acquireWithWebLocks(this.lockManager, lockName, options);
    }
    if (this.mode === 'broadcast-channel' && this.BroadcastChannelCtor) {
      return this.acquireWithBroadcastChannel(lockName, options);
    }
    return this.localLock.acquire(lockName, options);
  }

  async withLock<T>(
    lockName: string,
    fn: () => Promise<T>,
    options?: TabLockAcquireOptions,
  ): Promise<TabLockExecutionResult<T>> {
    const handle = await this.acquire(lockName, options);
    if (!handle) {
      return { acquired: false };
    }
    try {
      const value = await fn();
      return { acquired: true, value };
    } finally {
      await handle.release();
    }
  }

  destroy(): void {
    for (const channel of this.channels.values()) {
      channel.onmessage = null;
      channel.close();
    }
    this.channels.clear();
    this.heldBroadcastLocks.clear();
    this.releaseWaiters.clear();
  }

  private acquireWithWebLocks(
    lockManager: LockManager,
    lockName: string,
    options: TabLockAcquireOptions,
  ): Promise<TabLockHandle | null> {
    return new Promise<TabLockHandle | null>((resolveOuter, rejectOuter) => {
      const controller =
        !options.ifAvailable &&
        options.timeoutMs !== undefined &&
        typeof AbortController !== 'undefined'
          ? new AbortController()
          : null;

      let timeoutId: ReturnType<typeof setTimeout> | null = null;
      if (controller && options.timeoutMs !== undefined) {
        timeoutId = setTimeout(() => {
          controller.abort();
        }, options.timeoutMs);
      }

      const lockOptions: LockOptions = {
        mode: 'exclusive',
        ifAvailable: options.ifAvailable ?? false,
        ...(controller ? { signal: controller.signal } : {}),
      };

      let settled = false;

      lockManager
        .request(lockName, lockOptions, (lock) => {
          if (timeoutId !== null) {
            clearTimeout(timeoutId);
            timeoutId = null;
          }

          if (!lock) {
            if (!settled) {
              settled = true;
              resolveOuter(null);
            }
            return Promise.resolve();
          }

          return new Promise<void>((releaseLock) => {
            let released = false;
            const handle: TabLockHandle = {
              lockName,
              get released() {
                return released;
              },
              release: async () => {
                if (released) {
                  return;
                }
                released = true;
                releaseLock();
              },
            };
            if (!settled) {
              settled = true;
              resolveOuter(handle);
            }
          });
        })
        .catch((error: unknown) => {
          if (timeoutId !== null) {
            clearTimeout(timeoutId);
          }
          if (settled) {
            return;
          }
          settled = true;
          if (
            controller?.signal.aborted ||
            (error instanceof Error && error.name === 'AbortError')
          ) {
            resolveOuter(null);
            return;
          }
          rejectOuter(error);
        });
    });
  }

  private getOrCreateChannel(lockName: string): BroadcastChannelLike {
    const existing = this.channels.get(lockName);
    if (existing) {
      return existing;
    }
    const Ctor = this.BroadcastChannelCtor!;
    const channel = new Ctor(`${this.channelPrefix}${lockName}`);
    channel.onmessage = (event) => {
      if (!isBroadcastMessage(event.data)) {
        return;
      }
      const msg = event.data;
      if (msg.lockName !== lockName || msg.senderId === this.tabId) {
        return;
      }
      if (msg.type === 'probe' && this.heldBroadcastLocks.has(lockName)) {
        channel.postMessage({
          type: 'held',
          lockName,
          senderId: this.tabId,
        } satisfies BroadcastMessage);
      } else if (msg.type === 'release') {
        const waiters = this.releaseWaiters.get(lockName);
        if (waiters && waiters.length > 0) {
          const copy = waiters.splice(0, waiters.length);
          for (const wake of copy) {
            wake();
          }
        }
      }
    };
    this.channels.set(lockName, channel);
    return channel;
  }

  private async acquireWithBroadcastChannel(
    lockName: string,
    options: TabLockAcquireOptions,
  ): Promise<TabLockHandle | null> {
    const deadline =
      options.timeoutMs !== undefined ? Date.now() + options.timeoutMs : null;

    while (true) {
      const remaining =
        deadline !== null ? Math.max(0, deadline - Date.now()) : undefined;
      if (deadline !== null && remaining === 0 && !options.ifAvailable) {
        return null;
      }

      const localHandle = await this.localLock.acquire(lockName, {
        ifAvailable: options.ifAvailable,
        timeoutMs: remaining,
      });
      if (!localHandle) {
        return null;
      }

      const channel = this.getOrCreateChannel(lockName);
      const heldRemotely = await this.probeRemoteHolder(channel, lockName);

      if (!heldRemotely) {
        this.heldBroadcastLocks.add(lockName);
        let released = false;
        return {
          lockName,
          get released() {
            return released;
          },
          release: async () => {
            if (released) {
              return;
            }
            released = true;
            this.heldBroadcastLocks.delete(lockName);
            channel.postMessage({
              type: 'release',
              lockName,
              senderId: this.tabId,
            } satisfies BroadcastMessage);
            await localHandle.release();
          },
        };
      }

      await localHandle.release();
      if (options.ifAvailable) {
        return null;
      }

      const waitMs =
        deadline !== null ? Math.max(0, deadline - Date.now()) : undefined;
      if (deadline !== null && waitMs === 0) {
        return null;
      }

      const woke = await this.waitForRemoteRelease(lockName, waitMs);
      if (!woke) {
        return null;
      }
    }
  }

  private probeRemoteHolder(
    channel: BroadcastChannelLike,
    lockName: string,
  ): Promise<boolean> {
    return new Promise<boolean>((resolve) => {
      const prevHandler = channel.onmessage;
      let settled = false;

      const finish = (held: boolean) => {
        if (settled) {
          return;
        }
        settled = true;
        clearTimeout(timer);
        channel.onmessage = prevHandler;
        resolve(held);
      };

      channel.onmessage = (event) => {
        prevHandler?.(event);
        if (!isBroadcastMessage(event.data)) {
          return;
        }
        if (
          event.data.type === 'held' &&
          event.data.lockName === lockName &&
          event.data.senderId !== this.tabId
        ) {
          finish(true);
        }
      };

      const timer = setTimeout(() => finish(false), this.probeTimeoutMs);
      channel.postMessage({
        type: 'probe',
        lockName,
        senderId: this.tabId,
      } satisfies BroadcastMessage);
    });
  }

  private waitForRemoteRelease(
    lockName: string,
    timeoutMs?: number,
  ): Promise<boolean> {
    return new Promise<boolean>((resolve) => {
      const waiters = this.releaseWaiters.get(lockName) ?? [];
      let settled = false;
      let timer: ReturnType<typeof setTimeout> | null = null;

      const onRelease = () => {
        if (settled) {
          return;
        }
        settled = true;
        if (timer !== null) {
          clearTimeout(timer);
        }
        resolve(true);
      };

      waiters.push(onRelease);
      this.releaseWaiters.set(lockName, waiters);

      if (timeoutMs !== undefined) {
        timer = setTimeout(() => {
          if (settled) {
            return;
          }
          settled = true;
          const list = this.releaseWaiters.get(lockName);
          if (list) {
            const idx = list.indexOf(onRelease);
            if (idx >= 0) {
              list.splice(idx, 1);
            }
          }
          resolve(false);
        }, timeoutMs);
      }
    });
  }
}
