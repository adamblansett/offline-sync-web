import {
  DestroyRef,
  InjectionToken,
  computed,
  inject,
  signal,
  type Provider,
  type Signal,
} from '@angular/core';
import type {
  EnqueueInput,
  FlushResult,
  OfflineSyncQueue,
  QueueStateSnapshot,
  QueueStatus,
} from '../core/queue.js';
import type { DeadLetterMutation, OutboxMutation } from '../core/storage.js';

export const OFFLINE_SYNC_QUEUE = new InjectionToken<
  OfflineSyncQueue<unknown, unknown>
>('OFFLINE_SYNC_QUEUE');

export function provideOfflineSync<TPayload = unknown, TData = unknown>(
  queue: OfflineSyncQueue<TPayload, TData>,
): Provider {
  return {
    provide: OFFLINE_SYNC_QUEUE,
    useValue: queue as OfflineSyncQueue<unknown, unknown>,
  };
}

export function injectSyncQueue<TPayload = unknown, TData = unknown>(): OfflineSyncQueue<
  TPayload,
  TData
> {
  return inject(OFFLINE_SYNC_QUEUE) as OfflineSyncQueue<TPayload, TData>;
}

export interface SyncQueueSignals<TPayload = unknown, TData = unknown> {
  queue: OfflineSyncQueue<TPayload, TData>;
  state: Signal<QueueStateSnapshot<TPayload>>;
  status: Signal<QueueStatus>;
  online: Signal<boolean>;
  paused: Signal<boolean>;
  syncing: Signal<boolean>;
  pendingCount: Signal<number>;
  deadLetterCount: Signal<number>;
  mutations: Signal<OutboxMutation<TPayload>[]>;
  lastSyncAt: Signal<number | null>;
  lastError: Signal<string | null>;
  enqueue: (input: EnqueueInput<TPayload>) => Promise<OutboxMutation<TPayload>>;
  flush: () => Promise<FlushResult<TPayload, TData>>;
  pause: () => void;
  resume: (options?: {
    flush?: boolean;
  }) => Promise<FlushResult<TPayload, TData> | null>;
  setOnline: (online: boolean) => void;
  getDeadLetters: () => Promise<DeadLetterMutation<TPayload>[]>;
  retryDeadLetter: (id: string) => Promise<OutboxMutation<TPayload> | undefined>;
  discardDeadLetter: (id: string) => Promise<boolean>;
  clearDeadLetters: () => Promise<void>;
  clear: () => Promise<void>;
  destroy: () => void;
}

export function createSyncQueueSignals<TPayload = unknown, TData = unknown>(
  explicitQueue?: OfflineSyncQueue<TPayload, TData>,
): SyncQueueSignals<TPayload, TData> {
  const queue = explicitQueue ?? injectSyncQueue<TPayload, TData>();
  const state = signal<QueueStateSnapshot<TPayload>>(queue.getSnapshot());

  const unsubscribe = queue.subscribe((nextState) => {
    state.set(nextState);
  });

  const destroyRef = inject(DestroyRef, { optional: true });
  destroyRef?.onDestroy(unsubscribe);

  return {
    queue,
    state: state.asReadonly(),
    status: computed(() => state().status),
    online: computed(() => state().online),
    paused: computed(() => state().paused),
    syncing: computed(() => state().syncing),
    pendingCount: computed(() => state().pendingCount),
    deadLetterCount: computed(() => state().deadLetterCount),
    mutations: computed(() => state().mutations),
    lastSyncAt: computed(() => state().lastSyncAt),
    lastError: computed(() => state().lastError),
    enqueue: (input) => queue.enqueue(input),
    flush: () => queue.flush(),
    pause: () => queue.pause(),
    resume: (options) => queue.resume(options),
    setOnline: (online) => queue.setOnline(online),
    getDeadLetters: () => queue.getDeadLetters(),
    retryDeadLetter: (id) => queue.retryDeadLetter(id),
    discardDeadLetter: (id) => queue.discardDeadLetter(id),
    clearDeadLetters: () => queue.clearDeadLetters(),
    clear: () => queue.clear(),
    destroy: unsubscribe,
  };
}
