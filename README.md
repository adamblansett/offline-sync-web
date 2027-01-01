# @adamblansett/offline-sync-web

Zero-dependency offline-first mutation outbox, coalescing, exponential backoff with full jitter, deterministic conflict resolution, and cross-tab lock coordination across **Vanilla TypeScript**, **React**, **Next.js**, **Vue 3**, and **Angular**.

> **Important Offline Sync Disclaimer (Test Persistence & Conflicts Thoroughly):**
> `offline-sync-web` is an open-source client outbox and conflict-resolution library provided **"as is"**, without warranty of any kind, under the MIT License. Test offline mutation persistence, cross-tab locking, retry backoff, and conflict resolution thoroughly in staging before production use.
> **AI & Automated Output Notice:** AI models and automated tools can make mistakes—outputs may be inaccurate, incomplete, outdated, or hallucinated and do not constitute financial, investment, accounting, tax, legal, or other professional advice. Always verify results independently with a qualified professional before acting or relying on them.
> **No Liability (Use at Your Own Risk):** Neither the author nor any contributors shall be held liable for any direct, indirect, incidental, consequential, financial, or other damages, losses, penalties, or decisions arising from the use of or reliance on this software or its outputs.

## Features

- **Zero runtime dependencies** (`dependencies: {}`, ESM + full `.d.ts` declarations, tree-shakeable `sideEffects: false`)
- **Outbox Storage**: `MemoryOutboxStorage` and SSR-safe `IndexedDbOutboxStorage` (safe when `indexedDB` is undefined)
- **Dead-Letter Queue (DLQ)**: Captures fatal or max-attempt-exhausted mutations (`DeadLetterMutation`) with `getDeadLetters()`, `retryDeadLetter(id)`, `discardDeadLetter(id)`, `clearDeadLetters()`, `deadLetterCount` snapshots, and `'dead-letter'` events
- **Flush Telemetry**: Structured `FlushSummary` (`flushed`, `failed`, `deadLettered`, `conflictsResolved`, `durationMs`) on every `flush()` and `'sync-completed'` event
- **Mutation Coalescing**: Automatically merges consecutive pending mutations targeting the same `(entity, entityId)` (`create + update -> create`, `create + delete -> cancel`, `update + update -> update`, `update + delete -> delete`, `delete + create -> update`)
- **Exponential Backoff with Full Jitter**: Injectable `random` and `sleep` hooks for deterministic unit testing
- **Deterministic Conflict Resolution**: Built-in `lastWriteWins`, `serverWins`, `clientWins`, and 2-way / 3-way `fieldLevelMerge` with structured `ConflictResolutionMetadata`
- **Cross-Tab Lock Coordination**: `WebLocksTabLock` using `navigator.locks` with automatic `BroadcastChannel` fallback (and `MemoryTabLock` for Node/SSR)
- **First-class Framework Adapters**: `./react`, `./next`, `./vue`, `./angular`

## Installation

```bash
npm install @adamblansett/offline-sync-web
```

## 60-Second Quickstart

```ts
import {
  IndexedDbOutboxStorage,
  WebLocksTabLock,
  createOfflineSyncQueue,
  fieldLevelMerge,
} from '@adamblansett/offline-sync-web';

const queue = createOfflineSyncQueue({
  storage: new IndexedDbOutboxStorage({ dbName: 'app-outbox' }),
  tabLock: new WebLocksTabLock(),
  conflictResolver: fieldLevelMerge,
  autoStart: true,
  transport: async (mutation) => {
    const res = await fetch(`/api/${mutation.entity}/${mutation.entityId}`, {
      method: mutation.operation === 'delete' ? 'DELETE' : 'PUT',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(mutation.payload),
    });

    if (res.status === 409) {
      const body = await res.json();
      return {
        status: 'conflict',
        serverValue: body.serverRecord,
        serverTimestamp: body.updatedAt,
        baseValue: body.baseRecord,
      };
    }

    if (res.status >= 500 || res.status === 429) {
      return { status: 'retry', error: `HTTP ${res.status}` };
    }

    if (!res.ok) {
      return { status: 'fatal', error: `HTTP ${res.status}` };
    }

    return { status: 'ok', data: await res.json() };
  },
});

await queue.enqueue({
  entity: 'todos',
  entityId: 'todo-42',
  operation: 'update',
  payload: { title: 'Ship offline sync', completed: true },
});

const result = await queue.flush();
console.log(result.summary);
// { flushed: 1, failed: 0, deadLettered: 0, conflictsResolved: 0, durationMs: 14 }
```

## Dead-Letter Queue (DLQ) & `FlushSummary`

Mutations that fail with `status: 'fatal'` or exhaust `backoff.maxAttempts` are automatically moved out of the pending outbox into the dead-letter store, emitting a `'dead-letter'` event and updating `deadLetterCount` on queue snapshots.

```ts
const unsubscribe = queue.onEvent((event) => {
  if (event.type === 'dead-letter') {
    console.warn('Moved to DLQ:', event.deadLetter.id, event.deadLetter.reason, event.deadLetter.lastError);
  }
  if (event.type === 'sync-completed') {
    console.log('Flush summary:', event.summary);
    // { flushed, failed, deadLettered, conflictsResolved, durationMs }
  }
});

const flushResult = await queue.flush();
console.log(flushResult.summary);
console.log('Dead letters:', queue.getSnapshot().deadLetterCount);

// Inspect dead-lettered mutations
const deadLetters = await queue.getDeadLetters();
for (const entry of deadLetters) {
  if (entry.reason === 'max-attempts') {
    // Re-queue for another sync pass (resets attempts to 0 and clears lastError)
    await queue.retryDeadLetter(entry.id);
  } else {
    // Permanently drop unrecoverable mutations
    await queue.discardDeadLetter(entry.id);
  }
}

// Or clear the entire dead-letter queue
await queue.clearDeadLetters();
unsubscribe();
```

See [examples/outbox-and-dlq.ts](./examples/outbox-and-dlq.ts) for a complete runnable walkthrough.

## Framework Examples

### React (`@adamblansett/offline-sync-web/react`)

```tsx
import {
  OfflineSyncProvider,
  useSyncQueue,
} from '@adamblansett/offline-sync-web/react';

function TodoSyncBar() {
  const { status, pendingCount, enqueue, flush } = useSyncQueue();

  return (
    <div>
      <span>{status} ({pendingCount} pending)</span>
      <button
        onClick={() =>
          enqueue({
            entity: 'todos',
            entityId: 'todo-1',
            operation: 'update',
            payload: { completed: true },
          })
        }
      >
        Save Offline
      </button>
      <button onClick={() => flush()}>Sync Now</button>
    </div>
  );
}

export function App({ queue }: { queue: ReturnType<typeof createOfflineSyncQueue> }) {
  return (
    <OfflineSyncProvider queue={queue}>
      <TodoSyncBar />
    </OfflineSyncProvider>
  );
}
```

### Next.js (`@adamblansett/offline-sync-web/next`)

```ts
'use client';

import { useEffect, useSyncExternalStore } from 'react';
import {
  IndexedDbOutboxStorage,
  createOfflineSyncQueue,
} from '@adamblansett/offline-sync-web';
import { createClientSyncBoundary } from '@adamblansett/offline-sync-web/next';

export const syncBoundary = createClientSyncBoundary({
  createQueue: () =>
    createOfflineSyncQueue({
      storage: new IndexedDbOutboxStorage(),
      transport: async () => ({ status: 'ok' }),
    }),
});

export function useNextSyncStatus() {
  useEffect(() => {
    syncBoundary.mount();
    return () => syncBoundary.destroy();
  }, []);

  return useSyncExternalStore(
    syncBoundary.subscribe,
    syncBoundary.getSnapshot,
    syncBoundary.getServerSnapshot,
  );
}
```

### Vue 3 (`@adamblansett/offline-sync-web/vue`)

```ts
import { defineComponent } from 'vue';
import {
  provideOfflineSync,
  useSyncQueue,
} from '@adamblansett/offline-sync-web/vue';

export const Root = defineComponent({
  setup() {
    provideOfflineSync(queue);
    // Child components can now call useSyncQueue()
  },
});

export const Child = defineComponent({
  setup() {
    const { status, pendingCount, enqueue, flush } = useSyncQueue();
    return { status, pendingCount, enqueue, flush };
  },
});
```

### Angular (`@adamblansett/offline-sync-web/angular`)

```ts
import { Component } from '@angular/core';
import {
  createSyncQueueSignals,
  provideOfflineSync,
} from '@adamblansett/offline-sync-web/angular';

// In app.config.ts:
// providers: [provideOfflineSync(queue)]

@Component({
  selector: 'app-sync-indicator',
  template: `<span>{{ sync.status() }} ({{ sync.pendingCount() }})</span>`,
})
export class SyncIndicatorComponent {
  readonly sync = createSyncQueueSignals();
}
```

## Related Repositories

- [flutter-offline-first-starter](https://github.com/adamblansett/flutter-offline-first-starter) — Offline-first Flutter architecture starter with local persistence and sync queue patterns
- [drift-sync-conflict-bench](https://github.com/adamblansett/drift-sync-conflict-bench) — Deterministic conflict-resolution benchmarks and Drift SQLite sync strategies

## License

[MIT](./LICENSE) © 2026 Adam Blansett
