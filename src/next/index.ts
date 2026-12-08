import {
  createOfflineSyncQueue,
  type EnqueueInput,
  type FlushResult,
  type OfflineSyncQueue,
  type OfflineSyncQueueOptions,
  type QueueStateSnapshot,
} from '../core/queue.js';
import type { DeadLetterMutation, OutboxMutation } from '../core/storage.js';

export interface ClientSyncBoundaryOptions<
  TPayload = unknown,
  TData = unknown,
> {
  createQueue?: () => OfflineSyncQueue<TPayload, TData>;
  queueOptions?: OfflineSyncQueueOptions<TPayload, TData>;
  isBrowser?: () => boolean;
}

export interface ClientSyncBoundary<TPayload = unknown, TData = unknown> {
  readonly isClient: boolean;
  mount(): OfflineSyncQueue<TPayload, TData> | null;
  getQueue(): OfflineSyncQueue<TPayload, TData> | null;
  getServerSnapshot(): QueueStateSnapshot<TPayload>;
  getSnapshot(): QueueStateSnapshot<TPayload>;
  subscribe(listener: (state: QueueStateSnapshot<TPayload>) => void): () => void;
  enqueue(input: EnqueueInput<TPayload>): Promise<OutboxMutation<TPayload>>;
  flush(): Promise<FlushResult<TPayload, TData>>;
  pause(): void;
  resume(options?: {
    flush?: boolean;
  }): Promise<FlushResult<TPayload, TData> | null>;
  setOnline(online: boolean): void;
  getDeadLetters(): Promise<DeadLetterMutation<TPayload>[]>;
  retryDeadLetter(id: string): Promise<OutboxMutation<TPayload> | undefined>;
  discardDeadLetter(id: string): Promise<boolean>;
  clearDeadLetters(): Promise<void>;
  clear(): Promise<void>;
  destroy(): void;
}

function createServerOfflineSnapshot<TPayload>(): QueueStateSnapshot<TPayload> {
  return {
    status: 'offline',
    online: false,
    paused: false,
    syncing: false,
    pendingCount: 0,
    deadLetterCount: 0,
    mutations: [],
    lastSyncAt: null,
    lastError: null,
  };
}

/**
 * SSR-safe boundary for Next.js App Router / Pages Router.
 * Returns a deterministic empty/offline snapshot on the server and lazily
 * initializes the browser sync queue only on the client.
 */
export function createClientSyncBoundary<
  TPayload = unknown,
  TData = unknown,
>(
  options: ClientSyncBoundaryOptions<TPayload, TData>,
): ClientSyncBoundary<TPayload, TData> {
  if (!options.createQueue && !options.queueOptions) {
    throw new Error(
      'createClientSyncBoundary requires either `createQueue` or `queueOptions`.',
    );
  }

  const checkBrowser =
    options.isBrowser ?? (() => typeof window !== 'undefined');
  const serverSnapshot = createServerOfflineSnapshot<TPayload>();

  let queueInstance: OfflineSyncQueue<TPayload, TData> | null = null;
  let mounted = false;

  function ensureClientQueue(): OfflineSyncQueue<TPayload, TData> | null {
    if (!checkBrowser()) {
      return null;
    }
    if (!queueInstance) {
      queueInstance = options.createQueue
        ? options.createQueue()
        : createOfflineSyncQueue(options.queueOptions!);
    }
    return queueInstance;
  }

  function mount(): OfflineSyncQueue<TPayload, TData> | null {
    const queue = ensureClientQueue();
    if (!queue) {
      return null;
    }
    if (!mounted) {
      mounted = true;
      queue.start();
    }
    return queue;
  }

  function getQueue(): OfflineSyncQueue<TPayload, TData> | null {
    return ensureClientQueue();
  }

  function getServerSnapshot(): QueueStateSnapshot<TPayload> {
    return serverSnapshot;
  }

  function getSnapshot(): QueueStateSnapshot<TPayload> {
    const queue = ensureClientQueue();
    if (!queue) {
      return serverSnapshot;
    }
    return queue.getSnapshot();
  }

  function subscribe(
    listener: (state: QueueStateSnapshot<TPayload>) => void,
  ): () => void {
    const queue = ensureClientQueue();
    if (!queue) {
      return () => {};
    }
    return queue.subscribe(listener);
  }

  async function enqueue(
    input: EnqueueInput<TPayload>,
  ): Promise<OutboxMutation<TPayload>> {
    const queue = ensureClientQueue();
    if (!queue) {
      throw new Error(
        'OfflineSync client boundary cannot enqueue mutations on the server.',
      );
    }
    return queue.enqueue(input);
  }

  async function flush(): Promise<FlushResult<TPayload, TData>> {
    const queue = ensureClientQueue();
    if (!queue) {
      return {
        skipped: true,
        reason: 'offline',
        processed: 0,
        succeeded: 0,
        failed: 0,
        deadLettered: 0,
        remaining: 0,
        resolutions: [],
        summary: {
          flushed: 0,
          failed: 0,
          deadLettered: 0,
          conflictsResolved: 0,
          durationMs: 0,
        },
      };
    }
    return queue.flush();
  }

  function pause(): void {
    ensureClientQueue()?.pause();
  }

  async function resume(resumeOptions?: {
    flush?: boolean;
  }): Promise<FlushResult<TPayload, TData> | null> {
    const queue = ensureClientQueue();
    if (!queue) {
      return null;
    }
    return queue.resume(resumeOptions);
  }

  function setOnline(online: boolean): void {
    ensureClientQueue()?.setOnline(online);
  }

  async function getDeadLetters(): Promise<DeadLetterMutation<TPayload>[]> {
    const queue = ensureClientQueue();
    if (!queue) {
      return [];
    }
    return queue.getDeadLetters();
  }

  async function retryDeadLetter(
    id: string,
  ): Promise<OutboxMutation<TPayload> | undefined> {
    const queue = ensureClientQueue();
    if (!queue) {
      return undefined;
    }
    return queue.retryDeadLetter(id);
  }

  async function discardDeadLetter(id: string): Promise<boolean> {
    const queue = ensureClientQueue();
    if (!queue) {
      return false;
    }
    return queue.discardDeadLetter(id);
  }

  async function clearDeadLetters(): Promise<void> {
    const queue = ensureClientQueue();
    if (!queue) {
      return;
    }
    await queue.clearDeadLetters();
  }

  async function clear(): Promise<void> {
    const queue = ensureClientQueue();
    if (!queue) {
      return;
    }
    await queue.clear();
  }

  function destroy(): void {
    if (queueInstance) {
      queueInstance.destroy();
      queueInstance = null;
      mounted = false;
    }
  }

  return {
    get isClient() {
      return checkBrowser();
    },
    mount,
    getQueue,
    getServerSnapshot,
    getSnapshot,
    subscribe,
    enqueue,
    flush,
    pause,
    resume,
    setOnline,
    getDeadLetters,
    retryDeadLetter,
    discardDeadLetter,
    clearDeadLetters,
    clear,
    destroy,
  };
}
