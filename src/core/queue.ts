import {
  lastWriteWins,
  type ConflictResolution,
  type ConflictResolver,
} from './conflicts.js';
import {
  MemoryOutboxStorage,
  type MutationOperation,
  type OutboxMutation,
  type OutboxStorage,
} from './storage.js';
import { WebLocksTabLock, type TabLockCoordinator } from './tab-lock.js';

export type SyncTransportResult<TData = unknown> =
  | { status: 'ok'; data?: TData }
  | {
      status: 'conflict';
      serverValue: TData;
      serverTimestamp: number;
      baseValue?: TData;
    }
  | { status: 'retry'; error: string; retryAfterMs?: number }
  | { status: 'fatal'; error: string };

export type SyncTransport<TPayload = unknown, TData = unknown> = (
  mutation: OutboxMutation<TPayload>,
) => Promise<SyncTransportResult<TData>>;

export type QueueStatus = 'idle' | 'syncing' | 'paused' | 'offline';

export interface QueueStateSnapshot<TPayload = unknown> {
  status: QueueStatus;
  online: boolean;
  paused: boolean;
  syncing: boolean;
  pendingCount: number;
  mutations: OutboxMutation<TPayload>[];
  lastSyncAt: number | null;
  lastError: string | null;
}

export type QueueEvent<TPayload = unknown, TData = unknown> =
  | {
      type: 'enqueued';
      mutation: OutboxMutation<TPayload>;
      coalesced: boolean;
      cancelled: boolean;
    }
  | { type: 'sync-started'; pendingCount: number }
  | { type: 'mutation-synced'; mutation: OutboxMutation<TPayload>; data?: TData }
  | {
      type: 'conflict-resolved';
      mutation: OutboxMutation<TPayload>;
      resolution: ConflictResolution<TData>;
    }
  | {
      type: 'mutation-retry';
      mutation: OutboxMutation<TPayload>;
      attempt: number;
      delayMs: number;
      error: string;
    }
  | {
      type: 'mutation-failed';
      mutation: OutboxMutation<TPayload>;
      error: string;
    }
  | {
      type: 'sync-completed';
      processed: number;
      succeeded: number;
      failed: number;
      remaining: number;
    }
  | { type: 'online-changed'; online: boolean }
  | { type: 'paused-changed'; paused: boolean }
  | { type: 'state-changed'; state: QueueStateSnapshot<TPayload> };

export interface BackoffOptions {
  baseDelayMs?: number;
  maxDelayMs?: number;
  maxAttempts?: number;
  jitter?: 'full' | 'none';
}

export interface CoalesceOptions<TPayload = unknown> {
  enabled?: boolean;
  mergePayloads?: (existing: TPayload, incoming: TPayload) => TPayload;
}

export interface EnqueueInput<TPayload = unknown> {
  id?: string;
  entity: string;
  entityId: string;
  operation: MutationOperation;
  payload: TPayload;
  idempotencyKey?: string;
  baseVersion?: number | string;
  metadata?: Record<string, unknown>;
}

export interface FlushResult<TPayload = unknown, TData = unknown> {
  skipped: boolean;
  reason?: 'offline' | 'paused' | 'lock-unavailable';
  processed: number;
  succeeded: number;
  failed: number;
  remaining: number;
  resolutions: Array<{
    mutation: OutboxMutation<TPayload>;
    resolution: ConflictResolution<TData>;
  }>;
}

export interface OfflineSyncQueueOptions<TPayload = unknown, TData = unknown> {
  storage?: OutboxStorage<TPayload>;
  transport: SyncTransport<TPayload, TData>;
  conflictResolver?: ConflictResolver<TData>;
  replayOnConflict?: boolean;
  extractClientValue?: (payload: TPayload) => TData;
  resolvedToPayload?: (resolved: TData, originalPayload: TPayload) => TPayload;
  tabLock?: TabLockCoordinator;
  lockName?: string;
  lockIfAvailable?: boolean;
  coalesce?: boolean | CoalesceOptions<TPayload>;
  backoff?: BackoffOptions;
  autoStart?: boolean;
  autoFlushOnReconnect?: boolean;
  initialOnline?: boolean;
  now?: () => number;
  random?: () => number;
  sleep?: (ms: number) => Promise<void>;
  generateId?: () => string;
}

export interface OfflineSyncQueue<TPayload = unknown, TData = unknown> {
  enqueue(input: EnqueueInput<TPayload>): Promise<OutboxMutation<TPayload>>;
  flush(): Promise<FlushResult<TPayload, TData>>;
  pause(): void;
  resume(options?: { flush?: boolean }): Promise<FlushResult<TPayload, TData> | null>;
  setOnline(online: boolean): void;
  getState(): Promise<QueueStateSnapshot<TPayload>>;
  getSnapshot(): QueueStateSnapshot<TPayload>;
  subscribe(listener: (state: QueueStateSnapshot<TPayload>) => void): () => void;
  onEvent(listener: (event: QueueEvent<TPayload, TData>) => void): () => void;
  clear(): Promise<void>;
  start(): void;
  destroy(): void;
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return false;
  }
  const proto = Object.getPrototypeOf(value) as object | null;
  return proto === Object.prototype || proto === null;
}

function defaultMergePayloads<TPayload>(
  existing: TPayload,
  incoming: TPayload,
): TPayload {
  if (isPlainRecord(existing) && isPlainRecord(incoming)) {
    return { ...existing, ...incoming } as TPayload;
  }
  return incoming;
}

function defaultGenerateId(): string {
  if (
    typeof globalThis.crypto !== 'undefined' &&
    typeof globalThis.crypto.randomUUID === 'function'
  ) {
    return globalThis.crypto.randomUUID();
  }
  return `mut-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
}

function defaultSleep(ms: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
}

export function calculateBackoffDelay(
  attempt: number,
  options: BackoffOptions & { random?: () => number } = {},
): number {
  const baseDelayMs = options.baseDelayMs ?? 500;
  const maxDelayMs = options.maxDelayMs ?? 30_000;
  const jitter = options.jitter ?? 'full';
  const random = options.random ?? Math.random;

  const safeAttempt = Math.max(1, attempt);
  const exponential = Math.min(maxDelayMs, baseDelayMs * 2 ** (safeAttempt - 1));

  if (jitter === 'none') {
    return Math.round(exponential);
  }

  const ratio = Math.min(1, Math.max(0, random()));
  return Math.floor(ratio * exponential);
}

export function createOfflineSyncQueue<TPayload = unknown, TData = unknown>(
  options: OfflineSyncQueueOptions<TPayload, TData>,
): OfflineSyncQueue<TPayload, TData> {
  const storage = options.storage ?? new MemoryOutboxStorage<TPayload>();
  const transport = options.transport;
  const conflictResolver =
    options.conflictResolver ??
    (lastWriteWins as unknown as ConflictResolver<TData>);
  const replayOnConflict = options.replayOnConflict ?? false;
  const extractClientValue =
    options.extractClientValue ??
    ((payload: TPayload) => payload as unknown as TData);
  const resolvedToPayload =
    options.resolvedToPayload ??
    ((resolved: TData) => resolved as unknown as TPayload);

  const tabLock = options.tabLock ?? new WebLocksTabLock();
  const lockName = options.lockName ?? 'offline-sync-queue';
  const lockIfAvailable = options.lockIfAvailable ?? false;

  const coalesceConfig: CoalesceOptions<TPayload> =
    typeof options.coalesce === 'boolean'
      ? { enabled: options.coalesce }
      : (options.coalesce ?? {});
  const coalesceEnabled = coalesceConfig.enabled ?? true;
  const mergePayloads = coalesceConfig.mergePayloads ?? defaultMergePayloads;

  const backoffConfig: Required<BackoffOptions> = {
    baseDelayMs: options.backoff?.baseDelayMs ?? 500,
    maxDelayMs: options.backoff?.maxDelayMs ?? 30_000,
    maxAttempts: options.backoff?.maxAttempts ?? 5,
    jitter: options.backoff?.jitter ?? 'full',
  };

  const autoFlushOnReconnect = options.autoFlushOnReconnect ?? true;
  const now = options.now ?? (() => Date.now());
  const random = options.random ?? (() => Math.random());
  const sleep = options.sleep ?? defaultSleep;
  const generateId = options.generateId ?? defaultGenerateId;

  let online =
    options.initialOnline ??
    (typeof globalThis.navigator !== 'undefined' &&
    typeof globalThis.navigator.onLine === 'boolean'
      ? globalThis.navigator.onLine
      : true);
  let paused = false;
  let syncing = false;
  let lastSyncAt: number | null = null;
  let lastError: string | null = null;
  let cachedMutations: OutboxMutation<TPayload>[] = [];
  let activeFlushPromise: Promise<FlushResult<TPayload, TData>> | null = null;
  let inFlightMutationId: string | null = null;
  let listenersAttached = false;
  let destroyed = false;

  const stateListeners = new Set<(state: QueueStateSnapshot<TPayload>) => void>();
  const eventListeners = new Set<
    (event: QueueEvent<TPayload, TData>) => void
  >();

  function deriveStatus(): QueueStatus {
    if (!online) {
      return 'offline';
    }
    if (paused) {
      return 'paused';
    }
    if (syncing) {
      return 'syncing';
    }
    return 'idle';
  }

  let currentSnapshot: QueueStateSnapshot<TPayload> = {
    status: deriveStatus(),
    online,
    paused,
    syncing,
    pendingCount: 0,
    mutations: [],
    lastSyncAt,
    lastError,
  };

  function emitEvent(event: QueueEvent<TPayload, TData>): void {
    for (const listener of eventListeners) {
      listener(event);
    }
  }

  function publishSnapshot(): QueueStateSnapshot<TPayload> {
    currentSnapshot = {
      status: deriveStatus(),
      online,
      paused,
      syncing,
      pendingCount: cachedMutations.length,
      mutations: [...cachedMutations],
      lastSyncAt,
      lastError,
    };
    for (const listener of stateListeners) {
      listener(currentSnapshot);
    }
    emitEvent({ type: 'state-changed', state: currentSnapshot });
    return currentSnapshot;
  }

  async function refreshMutationsFromStorage(): Promise<
    OutboxMutation<TPayload>[]
  > {
    cachedMutations = await storage.list();
    return cachedMutations;
  }

  async function enqueue(
    input: EnqueueInput<TPayload>,
  ): Promise<OutboxMutation<TPayload>> {
    const timestamp = now();
    const currentList = await storage.list();

    if (coalesceEnabled) {
      const existing = currentList.find(
        (m) =>
          m.entity === input.entity &&
          m.entityId === input.entityId &&
          m.id !== inFlightMutationId,
      );

      if (existing) {
        if (existing.operation === 'create' && input.operation === 'delete') {
          await storage.delete(existing.id);
          await refreshMutationsFromStorage();
          const cancelledRecord: OutboxMutation<TPayload> = {
            ...existing,
            operation: 'delete',
            payload: input.payload,
            updatedAt: timestamp,
          };
          emitEvent({
            type: 'enqueued',
            mutation: cancelledRecord,
            coalesced: true,
            cancelled: true,
          });
          publishSnapshot();
          return cancelledRecord;
        }

        let nextOperation: MutationOperation = input.operation;
        let nextPayload: TPayload = input.payload;

        if (existing.operation === 'create' && input.operation === 'update') {
          nextOperation = 'create';
          nextPayload = mergePayloads(existing.payload, input.payload);
        } else if (
          existing.operation === 'update' &&
          input.operation === 'update'
        ) {
          nextOperation = 'update';
          nextPayload = mergePayloads(existing.payload, input.payload);
        } else if (
          existing.operation === 'update' &&
          input.operation === 'delete'
        ) {
          nextOperation = 'delete';
          nextPayload = input.payload;
        } else if (
          existing.operation === 'delete' &&
          input.operation === 'create'
        ) {
          nextOperation = 'update';
          nextPayload = input.payload;
        } else if (
          existing.operation === 'create' &&
          input.operation === 'create'
        ) {
          nextOperation = 'create';
          nextPayload = mergePayloads(existing.payload, input.payload);
        }

        const coalescedMutation: OutboxMutation<TPayload> = {
          ...existing,
          operation: nextOperation,
          payload: nextPayload,
          updatedAt: timestamp,
          ...(input.metadata
            ? { metadata: { ...(existing.metadata ?? {}), ...input.metadata } }
            : {}),
        };

        await storage.put(coalescedMutation);
        await refreshMutationsFromStorage();
        emitEvent({
          type: 'enqueued',
          mutation: coalescedMutation,
          coalesced: true,
          cancelled: false,
        });
        publishSnapshot();
        return coalescedMutation;
      }
    }

    const mutation: OutboxMutation<TPayload> = {
      id: input.id ?? generateId(),
      entity: input.entity,
      entityId: input.entityId,
      operation: input.operation,
      payload: input.payload,
      createdAt: timestamp,
      updatedAt: timestamp,
      attempts: 0,
      nextRetryAt: null,
      ...(input.idempotencyKey ? { idempotencyKey: input.idempotencyKey } : {}),
      ...(input.baseVersion !== undefined
        ? { baseVersion: input.baseVersion }
        : {}),
      ...(input.metadata ? { metadata: { ...input.metadata } } : {}),
    };

    await storage.put(mutation);
    await refreshMutationsFromStorage();
    emitEvent({
      type: 'enqueued',
      mutation,
      coalesced: false,
      cancelled: false,
    });
    publishSnapshot();
    return mutation;
  }

  async function processSingleMutation(
    initialMutation: OutboxMutation<TPayload>,
    resolutions: Array<{
      mutation: OutboxMutation<TPayload>;
      resolution: ConflictResolution<TData>;
    }>,
  ): Promise<'succeeded' | 'failed' | 'paused'> {
    let mutation = initialMutation;
    inFlightMutationId = mutation.id;

    try {
      while (!destroyed) {
        if (!online || paused) {
          return 'paused';
        }

        const attemptNumber = mutation.attempts + 1;
        const result = await transport(mutation);

        if (result.status === 'ok') {
          await storage.delete(mutation.id);
          lastError = null;
          lastSyncAt = now();
          emitEvent({
            type: 'mutation-synced',
            mutation,
            data: result.data,
          });
          return 'succeeded';
        }

        if (result.status === 'conflict') {
          const resolution = conflictResolver({
            entity: mutation.entity,
            entityId: mutation.entityId,
            clientValue: extractClientValue(mutation.payload),
            serverValue: result.serverValue,
            clientTimestamp: mutation.updatedAt,
            serverTimestamp: result.serverTimestamp,
            ...(result.baseValue !== undefined
              ? { baseValue: result.baseValue }
              : {}),
          });

          resolutions.push({ mutation, resolution });
          emitEvent({
            type: 'conflict-resolved',
            mutation,
            resolution,
          });

          if (replayOnConflict && resolution.metadata.winner !== 'server') {
            const replayedMutation: OutboxMutation<TPayload> = {
              ...mutation,
              payload: resolvedToPayload(resolution.resolved, mutation.payload),
              updatedAt: now(),
            };
            await storage.put(replayedMutation);
            const replayResult = await transport(replayedMutation);
            if (replayResult.status === 'ok') {
              await storage.delete(replayedMutation.id);
              lastError = null;
              lastSyncAt = now();
              emitEvent({
                type: 'mutation-synced',
                mutation: replayedMutation,
                data: replayResult.data,
              });
              return 'succeeded';
            }
            if (replayResult.status === 'fatal') {
              await storage.delete(replayedMutation.id);
              lastError = replayResult.error;
              emitEvent({
                type: 'mutation-failed',
                mutation: replayedMutation,
                error: replayResult.error,
              });
              return 'failed';
            }
            // Fall through to retry/failure if replay requested retry
            mutation = {
              ...replayedMutation,
              attempts: attemptNumber,
              lastError:
                replayResult.status === 'retry'
                  ? replayResult.error
                  : 'Conflict persisted after replay',
            };
            await storage.put(mutation);
          } else {
            await storage.delete(mutation.id);
            lastError = null;
            lastSyncAt = now();
            return 'succeeded';
          }
        }

        if (result.status === 'fatal') {
          await storage.delete(mutation.id);
          lastError = result.error;
          emitEvent({
            type: 'mutation-failed',
            mutation,
            error: result.error,
          });
          return 'failed';
        }

        const errorMessage =
          result.status === 'retry' ? result.error : 'Conflict retry requested';

        if (attemptNumber >= backoffConfig.maxAttempts) {
          await storage.delete(mutation.id);
          lastError = errorMessage;
          emitEvent({
            type: 'mutation-failed',
            mutation: {
              ...mutation,
              attempts: attemptNumber,
              lastError: errorMessage,
            },
            error: errorMessage,
          });
          return 'failed';
        }

        const computedDelay = calculateBackoffDelay(attemptNumber, {
          baseDelayMs: backoffConfig.baseDelayMs,
          maxDelayMs: backoffConfig.maxDelayMs,
          jitter: backoffConfig.jitter,
          random,
        });
        const retryAfter =
          result.status === 'retry' && result.retryAfterMs !== undefined
            ? result.retryAfterMs
            : 0;
        const delayMs = Math.max(computedDelay, retryAfter);

        mutation = {
          ...mutation,
          attempts: attemptNumber,
          nextRetryAt: now() + delayMs,
          lastError: errorMessage,
        };
        lastError = errorMessage;
        await storage.put(mutation);
        await refreshMutationsFromStorage();
        emitEvent({
          type: 'mutation-retry',
          mutation,
          attempt: attemptNumber,
          delayMs,
          error: errorMessage,
        });
        publishSnapshot();

        if (delayMs > 0) {
          await sleep(delayMs);
        }
      }
      return 'paused';
    } finally {
      inFlightMutationId = null;
    }
  }

  async function executeFlush(): Promise<FlushResult<TPayload, TData>> {
    if (!online) {
      const pending = await refreshMutationsFromStorage();
      publishSnapshot();
      return {
        skipped: true,
        reason: 'offline',
        processed: 0,
        succeeded: 0,
        failed: 0,
        remaining: pending.length,
        resolutions: [],
      };
    }

    if (paused) {
      const pending = await refreshMutationsFromStorage();
      publishSnapshot();
      return {
        skipped: true,
        reason: 'paused',
        processed: 0,
        succeeded: 0,
        failed: 0,
        remaining: pending.length,
        resolutions: [],
      };
    }

    const lockResult = await tabLock.withLock(
      lockName,
      async () => {
        const pending = await refreshMutationsFromStorage();
        syncing = true;
        emitEvent({ type: 'sync-started', pendingCount: pending.length });
        publishSnapshot();

        let processed = 0;
        let succeeded = 0;
        let failed = 0;
        const resolutions: Array<{
          mutation: OutboxMutation<TPayload>;
          resolution: ConflictResolution<TData>;
        }> = [];

        try {
          for (const item of pending) {
            if (!online || paused || destroyed) {
              break;
            }
            const latest = await storage.get(item.id);
            if (!latest) {
              continue;
            }
            processed += 1;
            const outcome = await processSingleMutation(latest, resolutions);
            if (outcome === 'succeeded') {
              succeeded += 1;
            } else if (outcome === 'failed') {
              failed += 1;
            } else {
              break;
            }
            await refreshMutationsFromStorage();
            publishSnapshot();
          }
        } finally {
          syncing = false;
          await refreshMutationsFromStorage();
          publishSnapshot();
        }

        const remaining = cachedMutations.length;
        emitEvent({
          type: 'sync-completed',
          processed,
          succeeded,
          failed,
          remaining,
        });

        return {
          skipped: false,
          processed,
          succeeded,
          failed,
          remaining,
          resolutions,
        } satisfies FlushResult<TPayload, TData>;
      },
      { ifAvailable: lockIfAvailable },
    );

    if (!lockResult.acquired) {
      const pending = await refreshMutationsFromStorage();
      return {
        skipped: true,
        reason: 'lock-unavailable',
        processed: 0,
        succeeded: 0,
        failed: 0,
        remaining: pending.length,
        resolutions: [],
      };
    }

    return lockResult.value;
  }

  function flush(): Promise<FlushResult<TPayload, TData>> {
    if (activeFlushPromise) {
      return activeFlushPromise;
    }
    const promise = executeFlush().finally(() => {
      activeFlushPromise = null;
    });
    activeFlushPromise = promise;
    return promise;
  }

  function pause(): void {
    if (paused) {
      return;
    }
    paused = true;
    emitEvent({ type: 'paused-changed', paused: true });
    publishSnapshot();
  }

  async function resume(resumeOptions: { flush?: boolean } = {}) {
    if (paused) {
      paused = false;
      emitEvent({ type: 'paused-changed', paused: false });
      publishSnapshot();
    }
    const shouldFlush = resumeOptions.flush ?? true;
    if (shouldFlush && online && !destroyed) {
      return flush();
    }
    return null;
  }

  function setOnline(nextOnline: boolean): void {
    if (online === nextOnline) {
      return;
    }
    online = nextOnline;
    emitEvent({ type: 'online-changed', online });
    publishSnapshot();
    if (online && !paused && autoFlushOnReconnect && !destroyed) {
      void flush();
    }
  }

  async function getState(): Promise<QueueStateSnapshot<TPayload>> {
    await refreshMutationsFromStorage();
    return {
      status: deriveStatus(),
      online,
      paused,
      syncing,
      pendingCount: cachedMutations.length,
      mutations: [...cachedMutations],
      lastSyncAt,
      lastError,
    };
  }

  function getSnapshot(): QueueStateSnapshot<TPayload> {
    return currentSnapshot;
  }

  function subscribe(
    listener: (state: QueueStateSnapshot<TPayload>) => void,
  ): () => void {
    stateListeners.add(listener);
    return () => {
      stateListeners.delete(listener);
    };
  }

  function onEvent(
    listener: (event: QueueEvent<TPayload, TData>) => void,
  ): () => void {
    eventListeners.add(listener);
    return () => {
      eventListeners.delete(listener);
    };
  }

  async function clear(): Promise<void> {
    await storage.clear();
    lastError = null;
    await refreshMutationsFromStorage();
    publishSnapshot();
  }

  const handleOnline = () => setOnline(true);
  const handleOffline = () => setOnline(false);

  function start(): void {
    if (
      listenersAttached ||
      destroyed ||
      typeof globalThis.addEventListener !== 'function'
    ) {
      return;
    }
    globalThis.addEventListener('online', handleOnline);
    globalThis.addEventListener('offline', handleOffline);
    listenersAttached = true;
  }

  function destroy(): void {
    destroyed = true;
    if (
      listenersAttached &&
      typeof globalThis.removeEventListener === 'function'
    ) {
      globalThis.removeEventListener('online', handleOnline);
      globalThis.removeEventListener('offline', handleOffline);
      listenersAttached = false;
    }
    tabLock.destroy?.();
    stateListeners.clear();
    eventListeners.clear();
  }

  if (options.autoStart) {
    start();
  }

  return {
    enqueue,
    flush,
    pause,
    resume,
    setOnline,
    getState,
    getSnapshot,
    subscribe,
    onEvent,
    clear,
    start,
    destroy,
  };
}
