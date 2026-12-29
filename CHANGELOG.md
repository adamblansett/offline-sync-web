# Changelog

All notable changes to `@adamblansett/offline-sync-web` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - 2026-12-29

### Added

- Added `.github/workflows/publish-npm.yml` for Node 24 npm release publishing with OIDC Trusted Publishing (`id-token: write`, `npm >= 11.5.1` check), SLSA `--provenance` attestations, idempotent version checks, and optional `NPM_TOKEN` fallback.

### Changed

- Bumped package version to `0.2.0`.

## [0.1.0] - 2026-12-08

### Added

- **Core Outbox & Queue (`@adamblansett/offline-sync-web`)**:
  - `createOfflineSyncQueue` with mutation coalescing, pause/resume, online/offline reconnection tracking, and snapshot/event subscriptions.
  - `MemoryOutboxStorage` and SSR-safe `IndexedDbOutboxStorage` (`memory`, `noop`, and `throw` SSR fallbacks).
  - Exponential backoff with full jitter (`calculateBackoffDelay`) and injectable `now`, `random`, `sleep`, and `generateId` hooks.
  - Deterministic conflict resolution strategies (`lastWriteWins`, `serverWins`, `clientWins`, `fieldLevelMerge`, and `createFieldLevelMerge`) with structured `ConflictResolutionMetadata` and optional `replayOnConflict`.
  - Cross-tab lock coordination (`WebLocksTabLock` with `BroadcastChannel` fallback and `MemoryTabLock` for SSR/Node).
- **Dead-Letter Queue (DLQ) Management & Flush Telemetry**:
  - `DeadLetterMutation` and `DeadLetterReason` (`'fatal' | 'max-attempts'`) capturing the failed mutation, `failedAt`, `attempts`, `lastError`, and `reason`.
  - `getDeadLetters()`, `retryDeadLetter(id)`, `discardDeadLetter(id)`, and `clearDeadLetters()` on both storage (`MemoryOutboxStorage`, `IndexedDbOutboxStorage`) and queue instances.
  - `deadLetterCount` in `QueueStateSnapshot` and `'dead-letter'` events emitted on `queue.onEvent(...)` when a mutation moves to the DLQ.
  - `FlushSummary` (`flushed`, `failed`, `deadLettered`, `conflictsResolved`, `durationMs`) included in `FlushResult.summary` and `'sync-completed'` events.
- **Framework Adapters**:
  - `@adamblansett/offline-sync-web/react` (`OfflineSyncProvider`, `useSyncQueue`)
  - `@adamblansett/offline-sync-web/next` (`createClientSyncBoundary`)
  - `@adamblansett/offline-sync-web/vue` (`provideOfflineSync`, `useSyncQueue`)
  - `@adamblansett/offline-sync-web/angular` (`provideOfflineSync`, `injectSyncQueue`, `createSyncQueueSignals`)
- **Examples & Documentation**:
  - Added `examples/outbox-and-dlq.ts`, `CONTRIBUTING.md`, `SECURITY.md`, and `CHANGELOG.md`.
