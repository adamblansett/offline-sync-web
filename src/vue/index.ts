import {
  computed,
  getCurrentScope,
  inject,
  onScopeDispose,
  provide,
  ref,
  type ComputedRef,
  type InjectionKey,
  type Ref,
} from 'vue';
import type {
  EnqueueInput,
  FlushResult,
  OfflineSyncQueue,
  QueueStateSnapshot,
  QueueStatus,
} from '../core/queue.js';
import type { DeadLetterMutation, OutboxMutation } from '../core/storage.js';

export const OFFLINE_SYNC_KEY: InjectionKey<
  OfflineSyncQueue<unknown, unknown>
> = Symbol('OFFLINE_SYNC_QUEUE');

export function provideOfflineSync<TPayload = unknown, TData = unknown>(
  queue: OfflineSyncQueue<TPayload, TData>,
): void {
  provide(OFFLINE_SYNC_KEY, queue as OfflineSyncQueue<unknown, unknown>);
}

export interface UseVueSyncQueueResult<TPayload = unknown, TData = unknown> {
  queue: OfflineSyncQueue<TPayload, TData>;
  state: Ref<QueueStateSnapshot<TPayload>>;
  status: ComputedRef<QueueStatus>;
  online: ComputedRef<boolean>;
  paused: ComputedRef<boolean>;
  syncing: ComputedRef<boolean>;
  pendingCount: ComputedRef<number>;
  deadLetterCount: ComputedRef<number>;
  mutations: ComputedRef<OutboxMutation<TPayload>[]>;
  lastSyncAt: ComputedRef<number | null>;
  lastError: ComputedRef<string | null>;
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
  stop: () => void;
}

export function useSyncQueue<TPayload = unknown, TData = unknown>(
  explicitQueue?: OfflineSyncQueue<TPayload, TData>,
): UseVueSyncQueueResult<TPayload, TData> {
  const injected = explicitQueue ?? inject(OFFLINE_SYNC_KEY, undefined);
  if (!injected) {
    throw new Error(
      'useSyncQueue requires provideOfflineSync(queue) in an ancestor component or an explicit queue argument.',
    );
  }

  const queue = injected as OfflineSyncQueue<TPayload, TData>;
  const state = ref(queue.getSnapshot()) as Ref<QueueStateSnapshot<TPayload>>;

  const unsubscribe = queue.subscribe((nextState) => {
    state.value = nextState;
  });

  if (getCurrentScope()) {
    onScopeDispose(unsubscribe);
  }

  return {
    queue,
    state,
    status: computed(() => state.value.status),
    online: computed(() => state.value.online),
    paused: computed(() => state.value.paused),
    syncing: computed(() => state.value.syncing),
    pendingCount: computed(() => state.value.pendingCount),
    deadLetterCount: computed(() => state.value.deadLetterCount),
    mutations: computed(() => state.value.mutations),
    lastSyncAt: computed(() => state.value.lastSyncAt),
    lastError: computed(() => state.value.lastError),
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
    stop: unsubscribe,
  };
}
