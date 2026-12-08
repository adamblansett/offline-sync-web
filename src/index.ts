export {
  IndexedDbOutboxStorage,
  MemoryOutboxStorage,
  type DeadLetterMutation,
  type DeadLetterReason,
  type IndexedDbOutboxStorageOptions,
  type IndexedDbSsrFallback,
  type MutationOperation,
  type OutboxMutation,
  type OutboxStorage,
} from './core/storage.js';

export {
  clientWins,
  createFieldLevelMerge,
  fieldLevelMerge,
  lastWriteWins,
  serverWins,
  type ConflictContext,
  type ConflictResolution,
  type ConflictResolutionMetadata,
  type ConflictResolver,
  type ConflictStrategy,
  type ConflictWinner,
  type FieldConflictPolicy,
  type FieldLevelMergeOptions,
  type FieldResolutionDetail,
  type LastWriteWinsOptions,
} from './core/conflicts.js';

export {
  MemoryTabLock,
  WebLocksTabLock,
  type BroadcastChannelConstructorLike,
  type BroadcastChannelLike,
  type TabLockAcquireOptions,
  type TabLockCoordinator,
  type TabLockExecutionResult,
  type TabLockHandle,
  type WebLocksTabLockOptions,
} from './core/tab-lock.js';

export {
  calculateBackoffDelay,
  createOfflineSyncQueue,
  type BackoffOptions,
  type CoalesceOptions,
  type EnqueueInput,
  type FlushResult,
  type FlushSummary,
  type OfflineSyncQueue,
  type OfflineSyncQueueOptions,
  type QueueEvent,
  type QueueStateSnapshot,
  type QueueStatus,
  type SyncTransport,
  type SyncTransportResult,
} from './core/queue.js';
