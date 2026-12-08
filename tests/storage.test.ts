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
});
