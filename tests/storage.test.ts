import { describe, expect, it } from 'vitest';
import {
  IndexedDbOutboxStorage,
  MemoryOutboxStorage,
  type OutboxMutation,
} from '../src/index.js';

function createSampleMutation(
  overrides: Partial<OutboxMutation<{ title: string }>> = {},
): OutboxMutation<{ title: string }> {
  return {
    id: overrides.id ?? 'mut-1',
    entity: overrides.entity ?? 'todos',
    entityId: overrides.entityId ?? 'todo-1',
    operation: overrides.operation ?? 'create',
    payload: overrides.payload ?? { title: 'Write offline queue' },
    createdAt: overrides.createdAt ?? 1000,
    updatedAt: overrides.updatedAt ?? 1000,
    attempts: overrides.attempts ?? 0,
    nextRetryAt: overrides.nextRetryAt ?? null,
    ...overrides,
  };
}

function createMockIndexedDbFactory(): IDBFactory {
  const stores = new Map<string, Map<string, unknown>>();
  const createdIndexes: Array<{ name: string; keyPath: string | string[] }> = [];

  function makeRequest<T>(executor: () => T): IDBRequest<T> {
    const req = {
      result: undefined as unknown as T,
      error: null,
      onsuccess: null as ((this: IDBRequest<T>, ev: Event) => unknown) | null,
      onerror: null as ((this: IDBRequest<T>, ev: Event) => unknown) | null,
    } as unknown as IDBRequest<T>;

    queueMicrotask(() => {
      try {
        (req as unknown as { result: T }).result = executor();
        req.onsuccess?.call(req, new Event('success'));
      } catch (err) {
        (req as unknown as { error: DOMException }).error =
          err instanceof DOMException
            ? err
            : new DOMException(String(err), 'UnknownError');
        req.onerror?.call(req, new Event('error'));
      }
    });

    return req;
  }

  return {
    open(name: string) {
      let storeMap = stores.get(name);
      const isUpgrade = !storeMap;
      if (!storeMap) {
        storeMap = new Map<string, unknown>();
        stores.set(name, storeMap);
      }

      const objectStoreNames = {
        contains: (storeName: string) => storeMap!.has(`__meta:${storeName}`),
      } as DOMStringList;

      const db = {
        objectStoreNames,
        onversionchange: null,
        close: () => {},
        createObjectStore(storeName: string) {
          const dataMap = new Map<string, unknown>();
          storeMap!.set(`__meta:${storeName}`, dataMap);
          return {
            createIndex(indexName: string, keyPath: string | string[]) {
              createdIndexes.push({ name: indexName, keyPath });
              return {} as IDBIndex;
            },
          } as unknown as IDBObjectStore;
        },
        transaction(storeName: string) {
          const dataMap =
            (storeMap!.get(`__meta:${storeName}`) as Map<string, unknown>) ??
            new Map<string, unknown>();
          const tx = {
            error: null,
            oncomplete: null as ((this: IDBTransaction, ev: Event) => unknown) | null,
            onerror: null as ((this: IDBTransaction, ev: Event) => unknown) | null,
            onabort: null as ((this: IDBTransaction, ev: Event) => unknown) | null,
            objectStore() {
              const scheduleComplete = () => {
                queueMicrotask(() => {
                  queueMicrotask(() => {
                    tx.oncomplete?.call(tx as unknown as IDBTransaction, new Event('complete'));
                  });
                });
              };
              return {
                put(value: { id: string }) {
                  const req = makeRequest(() => {
                    dataMap.set(value.id, value);
                    return value.id;
                  });
                  scheduleComplete();
                  return req;
                },
                get(key: string) {
                  const req = makeRequest(() => dataMap.get(key));
                  scheduleComplete();
                  return req;
                },
                getAll() {
                  const req = makeRequest(() => Array.from(dataMap.values()));
                  scheduleComplete();
                  return req;
                },
                delete(key: string) {
                  const req = makeRequest(() => {
                    dataMap.delete(key);
                    return undefined;
                  });
                  scheduleComplete();
                  return req;
                },
                clear() {
                  const req = makeRequest(() => {
                    dataMap.clear();
                    return undefined;
                  });
                  scheduleComplete();
                  return req;
                },
                count() {
                  const req = makeRequest(() => dataMap.size);
                  scheduleComplete();
                  return req;
                },
              } as unknown as IDBObjectStore;
            },
          };
          return tx as unknown as IDBTransaction;
        },
      } as unknown as IDBDatabase;

      const openRequest = {
        result: db,
        error: null,
        onupgradeneeded: null as
          | ((this: IDBOpenDBRequest, ev: IDBVersionChangeEvent) => unknown)
          | null,
        onsuccess: null as ((this: IDBOpenDBRequest, ev: Event) => unknown) | null,
        onerror: null as ((this: IDBOpenDBRequest, ev: Event) => unknown) | null,
      } as unknown as IDBOpenDBRequest;

      queueMicrotask(() => {
        if (isUpgrade) {
          openRequest.onupgradeneeded?.call(
            openRequest,
            new Event('upgradeneeded') as IDBVersionChangeEvent,
          );
        }
        openRequest.onsuccess?.call(openRequest, new Event('success'));
      });

      return openRequest;
    },
  } as unknown as IDBFactory;
}

describe('OutboxStorage implementations', () => {
  it('supports CRUD and createdAt ordering in MemoryOutboxStorage', async () => {
    const storage = new MemoryOutboxStorage<{ title: string }>();
    await storage.put(createSampleMutation({ id: 'm2', createdAt: 200 }));
    await storage.put(createSampleMutation({ id: 'm1', createdAt: 100 }));

    expect(await storage.count()).toBe(2);
    const listed = await storage.list();
    expect(listed.map((m) => m.id)).toEqual(['m1', 'm2']);

    const fetched = await storage.get('m1');
    expect(fetched?.payload.title).toBe('Write offline queue');

    await storage.delete('m1');
    expect(await storage.count()).toBe(1);

    await storage.clear();
    expect(await storage.count()).toBe(0);
  });

  it('is SSR-safe in IndexedDbOutboxStorage when indexedDB is undefined', async () => {
    const storage = new IndexedDbOutboxStorage<{ title: string }>();
    expect(storage.isIndexedDbAvailable).toBe(false);

    await storage.put(createSampleMutation({ id: 'ssr-1' }));
    expect(await storage.count()).toBe(1);
    expect((await storage.list()).map((m) => m.id)).toEqual(['ssr-1']);

    const noopStorage = new IndexedDbOutboxStorage<{ title: string }>({
      ssrFallback: 'noop',
    });
    await noopStorage.put(createSampleMutation({ id: 'ssr-2' }));
    expect(await noopStorage.count()).toBe(0);
    expect(await noopStorage.list()).toEqual([]);

    const strictStorage = new IndexedDbOutboxStorage<{ title: string }>({
      ssrFallback: 'throw',
    });
    await expect(strictStorage.list()).rejects.toThrow(
      'indexedDB is not available',
    );
  });

  it('reads and writes via IndexedDB factory when available', async () => {
    const mockFactory = createMockIndexedDbFactory();
    const storage = new IndexedDbOutboxStorage<{ title: string }>({
      dbName: 'test-db',
      storeName: 'outbox',
      indexedDB: mockFactory,
    });

    expect(storage.isIndexedDbAvailable).toBe(true);
    await storage.put(createSampleMutation({ id: 'idb-2', createdAt: 20 }));
    await storage.put(createSampleMutation({ id: 'idb-1', createdAt: 10 }));

    expect(await storage.count()).toBe(2);
    const all = await storage.list();
    expect(all.map((m) => m.id)).toEqual(['idb-1', 'idb-2']);
    expect((await storage.get('idb-1'))?.id).toBe('idb-1');

    await storage.delete('idb-1');
    expect(await storage.count()).toBe(1);

    await storage.clear();
    expect(await storage.count()).toBe(0);
    storage.close();
  });

  it('supports dead-letter CRUD, retryDeadLetter, discardDeadLetter, and clearDeadLetters in MemoryOutboxStorage', async () => {
    const storage = new MemoryOutboxStorage<{ title: string }>();
    const m1 = createSampleMutation({
      id: 'dlq-1',
      attempts: 3,
      lastError: 'HTTP 503',
    });
    const m2 = createSampleMutation({
      id: 'dlq-2',
      attempts: 1,
      lastError: 'HTTP 422',
    });

    await storage.putDeadLetter({
      id: m2.id,
      mutation: m2,
      failedAt: 2000,
      attempts: 1,
      lastError: 'HTTP 422',
      reason: 'fatal',
    });
    await storage.putDeadLetter({
      id: m1.id,
      mutation: m1,
      failedAt: 1000,
      attempts: 3,
      lastError: 'HTTP 503',
      reason: 'max-attempts',
    });

    expect(await storage.countDeadLetters()).toBe(2);
    const deadLetters = await storage.getDeadLetters();
    expect(deadLetters.map((d) => d.id)).toEqual(['dlq-1', 'dlq-2']);
    expect((await storage.getDeadLetter('dlq-1'))?.reason).toBe(
      'max-attempts',
    );

    const restored = await storage.retryDeadLetter('dlq-1', 5000);
    expect(restored).toBeDefined();
    expect(restored?.attempts).toBe(0);
    expect(restored?.nextRetryAt).toBeNull();
    expect(restored?.lastError).toBeUndefined();
    expect(restored?.updatedAt).toBe(5000);
    expect(await storage.count()).toBe(1);
    expect(await storage.countDeadLetters()).toBe(1);
    expect(await storage.retryDeadLetter('missing')).toBeUndefined();

    expect(await storage.discardDeadLetter('dlq-2')).toBe(true);
    expect(await storage.discardDeadLetter('dlq-2')).toBe(false);
    expect(await storage.countDeadLetters()).toBe(0);

    await storage.putDeadLetter({
      id: 'dlq-3',
      mutation: createSampleMutation({ id: 'dlq-3' }),
      failedAt: 3000,
      attempts: 2,
      lastError: 'Timeout',
      reason: 'max-attempts',
    });
    await storage.clearDeadLetters();
    expect(await storage.countDeadLetters()).toBe(0);
  });

  it('supports dead-letter persistence in IndexedDbOutboxStorage and SSR fallbacks', async () => {
    const ssrStorage = new IndexedDbOutboxStorage<{ title: string }>();
    await ssrStorage.putDeadLetter({
      id: 'ssr-dlq-1',
      mutation: createSampleMutation({ id: 'ssr-dlq-1', attempts: 2 }),
      failedAt: 100,
      attempts: 2,
      lastError: 'Offline SSR failure',
      reason: 'max-attempts',
    });
    expect(await ssrStorage.countDeadLetters()).toBe(1);
    const ssrRestored = await ssrStorage.retryDeadLetter('ssr-dlq-1', 250);
    expect(ssrRestored?.id).toBe('ssr-dlq-1');
    expect(await ssrStorage.count()).toBe(1);
    expect(await ssrStorage.countDeadLetters()).toBe(0);

    const mockFactory = createMockIndexedDbFactory();
    const idbStorage = new IndexedDbOutboxStorage<{ title: string }>({
      dbName: 'test-dlq-db',
      indexedDB: mockFactory,
    });

    await idbStorage.putDeadLetter({
      id: 'idb-dlq-1',
      mutation: createSampleMutation({ id: 'idb-dlq-1', attempts: 5 }),
      failedAt: 1500,
      attempts: 5,
      lastError: 'HTTP 500',
      reason: 'max-attempts',
    });
    await idbStorage.putDeadLetter({
      id: 'idb-dlq-2',
      mutation: createSampleMutation({ id: 'idb-dlq-2', attempts: 1 }),
      failedAt: 1200,
      attempts: 1,
      lastError: 'HTTP 400',
      reason: 'fatal',
    });

    expect(await idbStorage.countDeadLetters()).toBe(2);
    expect((await idbStorage.getDeadLetters()).map((d) => d.id)).toEqual([
      'idb-dlq-2',
      'idb-dlq-1',
    ]);
    expect((await idbStorage.getDeadLetter('idb-dlq-1'))?.lastError).toBe(
      'HTTP 500',
    );

    const retried = await idbStorage.retryDeadLetter('idb-dlq-1', 9000);
    expect(retried?.attempts).toBe(0);
    expect(retried?.updatedAt).toBe(9000);
    expect(await idbStorage.count()).toBe(1);
    expect(await idbStorage.countDeadLetters()).toBe(1);

    expect(await idbStorage.discardDeadLetter('idb-dlq-2')).toBe(true);
    expect(await idbStorage.discardDeadLetter('idb-dlq-2')).toBe(false);
    expect(await idbStorage.countDeadLetters()).toBe(0);

    await idbStorage.putDeadLetter({
      id: 'idb-dlq-3',
      mutation: createSampleMutation({ id: 'idb-dlq-3' }),
      failedAt: 2000,
      attempts: 1,
      lastError: 'Fatal',
      reason: 'fatal',
    });
    await idbStorage.clearDeadLetters();
    expect(await idbStorage.countDeadLetters()).toBe(0);
    idbStorage.close();
  });
});
