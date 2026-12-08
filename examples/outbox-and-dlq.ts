/**
 * Runnable example demonstrating `createOfflineSyncQueue`, deterministic
 * 3-way field-level conflict resolution, `FlushSummary`, and dead-letter queue
 * (DLQ) retry/discard workflows.
 *
 * In your application, import from '@adamblansett/offline-sync-web'.
 */
import {
  MemoryOutboxStorage,
  MemoryTabLock,
  createOfflineSyncQueue,
  fieldLevelMerge,
  type QueueEvent,
} from '../src/index.js';

interface TodoRecord extends Record<string, unknown> {
  title: string;
  completed: boolean;
  priority: number;
}

async function main(): Promise<void> {
  let rejectFlaky = true;
  let serverCallsForTodo2 = 0;

  const queue = createOfflineSyncQueue<TodoRecord, TodoRecord>({
    storage: new MemoryOutboxStorage<TodoRecord>(),
    tabLock: new MemoryTabLock(),
    conflictResolver: fieldLevelMerge,
    replayOnConflict: true,
    coalesce: false,
    backoff: {
      baseDelayMs: 25,
      maxDelayMs: 100,
      maxAttempts: 2,
      jitter: 'none',
    },
    transport: async (mutation) => {
      if (mutation.entityId === 'todo-conflict') {
        serverCallsForTodo2 += 1;
        if (serverCallsForTodo2 === 1) {
          return {
            status: 'conflict',
            baseValue: { title: 'Draft spec', completed: false, priority: 1 },
            serverValue: { title: 'Draft spec', completed: true, priority: 1 },
            serverTimestamp: Date.now() - 500,
          };
        }
        return { status: 'ok', data: mutation.payload };
      }

      if (mutation.entityId === 'todo-flaky' && rejectFlaky) {
        return { status: 'retry', error: 'HTTP 503 Service Unavailable' };
      }

      if (mutation.entityId === 'todo-invalid') {
        return { status: 'fatal', error: 'HTTP 422 Invalid payload' };
      }

      return { status: 'ok', data: mutation.payload };
    },
  });

  const unsubscribeEvents = queue.onEvent((event: QueueEvent<TodoRecord, TodoRecord>) => {
    if (event.type === 'conflict-resolved') {
      console.log(
        '[conflict-resolved]',
        event.mutation.entityId,
        'winner:',
        event.resolution.metadata.winner,
      );
    } else if (event.type === 'dead-letter') {
      console.log(
        '[dead-letter]',
        event.deadLetter.id,
        'reason:',
        event.deadLetter.reason,
        'error:',
        event.deadLetter.lastError,
      );
    } else if (event.type === 'sync-completed') {
      console.log('[sync-completed]', event.summary);
    }
  });

  await queue.enqueue({
    id: 'mut-conflict',
    entity: 'todos',
    entityId: 'todo-conflict',
    operation: 'update',
    payload: { title: 'Publish spec', completed: false, priority: 2 },
  });

  await queue.enqueue({
    id: 'mut-flaky',
    entity: 'todos',
    entityId: 'todo-flaky',
    operation: 'create',
    payload: { title: 'Retryable item', completed: false, priority: 1 },
  });

  await queue.enqueue({
    id: 'mut-invalid',
    entity: 'todos',
    entityId: 'todo-invalid',
    operation: 'create',
    payload: { title: 'Fatal item', completed: false, priority: 0 },
  });

  const firstFlush = await queue.flush();
  console.log('First flush summary:', firstFlush.summary);
  console.log('Snapshot deadLetterCount:', queue.getSnapshot().deadLetterCount);

  const deadLetters = await queue.getDeadLetters();
  console.log(
    'Dead letters:',
    deadLetters.map((entry) => ({
      id: entry.id,
      reason: entry.reason,
      attempts: entry.attempts,
      lastError: entry.lastError,
    })),
  );

  // Recover the transient item after the upstream service recovers, and discard the invalid item.
  rejectFlaky = false;
  await queue.retryDeadLetter('mut-flaky');
  await queue.discardDeadLetter('mut-invalid');

  const secondFlush = await queue.flush();
  console.log('Second flush summary:', secondFlush.summary);
  console.log('Remaining dead letters:', await queue.getDeadLetters());

  unsubscribeEvents();
  queue.destroy();
}

void main();
