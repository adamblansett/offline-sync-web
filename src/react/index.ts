import {
  createContext,
  createElement,
  useCallback,
  useContext,
  useSyncExternalStore,
  type ReactNode,
} from 'react';
import type {
  EnqueueInput,
  FlushResult,
  OfflineSyncQueue,
  QueueStateSnapshot,
  QueueStatus,
} from '../core/queue.js';
import type { DeadLetterMutation, OutboxMutation } from '../core/storage.js';

const OfflineSyncContext = createContext<OfflineSyncQueue<
  unknown,
  unknown
> | null>(null);

export interface OfflineSyncProviderProps<
  TPayload = unknown,
  TData = unknown,
> {
  queue: OfflineSyncQueue<TPayload, TData>;
  children?: ReactNode;
}

export function OfflineSyncProvider<TPayload = unknown, TData = unknown>(
  props: OfflineSyncProviderProps<TPayload, TData>,
) {
  return createElement(
    OfflineSyncContext.Provider,
    { value: props.queue as OfflineSyncQueue<unknown, unknown> },
    props.children,
  );
}

export interface UseSyncQueueResult<TPayload = unknown, TData = unknown> {
  queue: OfflineSyncQueue<TPayload, TData>;
  state: QueueStateSnapshot<TPayload>;
  status: QueueStatus;
  online: boolean;
  paused: boolean;
  syncing: boolean;
  pendingCount: number;
  deadLetterCount: number;
  mutations: OutboxMutation<TPayload>[];
  lastSyncAt: number | null;
  lastError: string | null;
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
}

export function useSyncQueue<TPayload = unknown, TData = unknown>(
  explicitQueue?: OfflineSyncQueue<TPayload, TData>,
): UseSyncQueueResult<TPayload, TData> {
  const contextQueue = useContext(OfflineSyncContext);
  const queue =
    explicitQueue ??
    (contextQueue as OfflineSyncQueue<TPayload, TData> | null);

  if (!queue) {
    throw new Error(
      'useSyncQueue must be used within an <OfflineSyncProvider> or given an explicit queue instance.',
    );
  }

  const subscribe = useCallback(
    (onStoreChange: () => void) => queue.subscribe(onStoreChange),
    [queue],
  );

  const getSnapshot = useCallback(() => queue.getSnapshot(), [queue]);

  const state = useSyncExternalStore(subscribe, getSnapshot, getSnapshot);

  const enqueue = useCallback(
    (input: EnqueueInput<TPayload>) => queue.enqueue(input),
    [queue],
  );
  const flush = useCallback(() => queue.flush(), [queue]);
  const pause = useCallback(() => queue.pause(), [queue]);
  const resume = useCallback(
    (options?: { flush?: boolean }) => queue.resume(options),
    [queue],
  );
  const setOnline = useCallback(
    (online: boolean) => queue.setOnline(online),
    [queue],
  );
  const getDeadLetters = useCallback(() => queue.getDeadLetters(), [queue]);
  const retryDeadLetter = useCallback(
    (id: string) => queue.retryDeadLetter(id),
    [queue],
  );
  const discardDeadLetter = useCallback(
    (id: string) => queue.discardDeadLetter(id),
    [queue],
  );
  const clearDeadLetters = useCallback(() => queue.clearDeadLetters(), [queue]);
  const clear = useCallback(() => queue.clear(), [queue]);

  return {
    queue,
    state,
    status: state.status,
    online: state.online,
    paused: state.paused,
    syncing: state.syncing,
    pendingCount: state.pendingCount,
    deadLetterCount: state.deadLetterCount,
    mutations: state.mutations,
    lastSyncAt: state.lastSyncAt,
    lastError: state.lastError,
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
  };
}
