export type MutationOperation = 'create' | 'update' | 'delete' | (string & {});

export interface OutboxMutation<TPayload = unknown> {
  id: string;
  entity: string;
  entityId: string;
  operation: MutationOperation;
  payload: TPayload;
  createdAt: number;
  updatedAt: number;
  attempts: number;
  nextRetryAt: number | null;
  lastError?: string;
  idempotencyKey?: string;
  baseVersion?: number | string;
  metadata?: Record<string, unknown>;
}

export interface OutboxStorage<TPayload = unknown> {
  list(): Promise<OutboxMutation<TPayload>[]>;
  get(id: string): Promise<OutboxMutation<TPayload> | undefined>;
  put(mutation: OutboxMutation<TPayload>): Promise<void>;
  delete(id: string): Promise<void>;
  clear(): Promise<void>;
  count(): Promise<number>;
}

function cloneMutation<TPayload>(
  mutation: OutboxMutation<TPayload>,
): OutboxMutation<TPayload> {
  if (typeof globalThis.structuredClone === 'function') {
    try {
      return globalThis.structuredClone(mutation);
    } catch {
      // Fallback for non-cloneable custom payloads in memory tests
    }
  }
  return {
    ...mutation,
    metadata: mutation.metadata ? { ...mutation.metadata } : undefined,
  };
}

function sortMutations<TPayload>(
  mutations: OutboxMutation<TPayload>[],
): OutboxMutation<TPayload>[] {
  return [...mutations].sort((a, b) => a.createdAt - b.createdAt);
}

/**
 * Deterministic in-memory outbox storage suitable for SSR, Node, and tests.
 */
export class MemoryOutboxStorage<TPayload = unknown>
  implements OutboxStorage<TPayload>
{
  private readonly records = new Map<string, OutboxMutation<TPayload>>();

  async list(): Promise<OutboxMutation<TPayload>[]> {
    return sortMutations(
      Array.from(this.records.values(), (entry) => cloneMutation(entry)),
    );
  }

  async get(id: string): Promise<OutboxMutation<TPayload> | undefined> {
    const entry = this.records.get(id);
    return entry ? cloneMutation(entry) : undefined;
  }

  async put(mutation: OutboxMutation<TPayload>): Promise<void> {
    this.records.set(mutation.id, cloneMutation(mutation));
  }

  async delete(id: string): Promise<void> {
    this.records.delete(id);
  }

  async clear(): Promise<void> {
    this.records.clear();
  }

  async count(): Promise<number> {
    return this.records.size;
  }
}

export type IndexedDbSsrFallback = 'memory' | 'noop' | 'throw';

export interface IndexedDbOutboxStorageOptions {
  dbName?: string;
  storeName?: string;
  version?: number;
  indexedDB?: IDBFactory;
  ssrFallback?: IndexedDbSsrFallback;
}

/**
 * Zero-dependency IndexedDB outbox storage with SSR safety when `indexedDB` is undefined.
 */
export class IndexedDbOutboxStorage<TPayload = unknown>
  implements OutboxStorage<TPayload>
{
  private readonly dbName: string;
  private readonly storeName: string;
  private readonly version: number;
  private readonly providedFactory: IDBFactory | undefined;
  private readonly ssrFallback: IndexedDbSsrFallback;
  private readonly memoryFallback = new MemoryOutboxStorage<TPayload>();
  private dbPromise: Promise<IDBDatabase> | null = null;

  constructor(options: IndexedDbOutboxStorageOptions = {}) {
    this.dbName = options.dbName ?? 'offline-sync-web';
    this.storeName = options.storeName ?? 'outbox';
    this.version = options.version ?? 1;
    this.providedFactory = options.indexedDB;
    this.ssrFallback = options.ssrFallback ?? 'memory';
  }

  get isIndexedDbAvailable(): boolean {
    return this.resolveFactory() !== undefined;
  }

  private resolveFactory(): IDBFactory | undefined {
    if (this.providedFactory) {
      return this.providedFactory;
    }
    if (typeof globalThis !== 'undefined' && 'indexedDB' in globalThis) {
      return globalThis.indexedDB;
    }
    return undefined;
  }

  private async openDatabase(): Promise<IDBDatabase | null> {
    const factory = this.resolveFactory();
    if (!factory) {
      if (this.ssrFallback === 'throw') {
        throw new Error(
          'IndexedDbOutboxStorage: indexedDB is not available in this environment.',
        );
      }
      return null;
    }

    if (!this.dbPromise) {
      this.dbPromise = new Promise<IDBDatabase>((resolve, reject) => {
        const request = factory.open(this.dbName, this.version);

        request.onupgradeneeded = () => {
          const db = request.result;
          if (!db.objectStoreNames.contains(this.storeName)) {
            const store = db.createObjectStore(this.storeName, {
              keyPath: 'id',
            });
            store.createIndex('by_createdAt', 'createdAt', { unique: false });
          }
        };

        request.onsuccess = () => {
          const db = request.result;
          db.onversionchange = () => {
            db.close();
            this.dbPromise = null;
          };
          resolve(db);
        };

        request.onerror = () => {
          this.dbPromise = null;
          reject(
            request.error ??
              new Error(`Failed to open IndexedDB database "${this.dbName}".`),
          );
        };
      });
    }

    return this.dbPromise;
  }

  private runTransaction<TResult>(
    db: IDBDatabase,
    mode: IDBTransactionMode,
    executor: (store: IDBObjectStore) => IDBRequest<TResult>,
  ): Promise<TResult> {
    return new Promise<TResult>((resolve, reject) => {
      const tx = db.transaction(this.storeName, mode);
      const store = tx.objectStore(this.storeName);
      const request = executor(store);
      let result: TResult;

      request.onsuccess = () => {
        result = request.result;
      };

      tx.oncomplete = () => {
        resolve(result);
      };

      tx.onerror = () => {
        reject(tx.error ?? new Error('IndexedDB transaction failed.'));
      };

      tx.onabort = () => {
        reject(tx.error ?? new Error('IndexedDB transaction aborted.'));
      };
    });
  }

  async list(): Promise<OutboxMutation<TPayload>[]> {
    const db = await this.openDatabase();
    if (!db) {
      return this.ssrFallback === 'memory' ? this.memoryFallback.list() : [];
    }
    const items = await this.runTransaction<OutboxMutation<TPayload>[]>(
      db,
      'readonly',
      (store) => store.getAll() as IDBRequest<OutboxMutation<TPayload>[]>,
    );
    return sortMutations(items.map((item) => cloneMutation(item)));
  }

  async get(id: string): Promise<OutboxMutation<TPayload> | undefined> {
    const db = await this.openDatabase();
    if (!db) {
      return this.ssrFallback === 'memory'
        ? this.memoryFallback.get(id)
        : undefined;
    }
    const item = await this.runTransaction<OutboxMutation<TPayload> | undefined>(
      db,
      'readonly',
      (store) =>
        store.get(id) as IDBRequest<OutboxMutation<TPayload> | undefined>,
    );
    return item ? cloneMutation(item) : undefined;
  }

  async put(mutation: OutboxMutation<TPayload>): Promise<void> {
    const db = await this.openDatabase();
    if (!db) {
      if (this.ssrFallback === 'memory') {
        await this.memoryFallback.put(mutation);
      }
      return;
    }
    await this.runTransaction<IDBValidKey>(db, 'readwrite', (store) =>
      store.put(cloneMutation(mutation)),
    );
  }

  async delete(id: string): Promise<void> {
    const db = await this.openDatabase();
    if (!db) {
      if (this.ssrFallback === 'memory') {
        await this.memoryFallback.delete(id);
      }
      return;
    }
    await this.runTransaction<undefined>(db, 'readwrite', (store) =>
      store.delete(id),
    );
  }

  async clear(): Promise<void> {
    const db = await this.openDatabase();
    if (!db) {
      if (this.ssrFallback === 'memory') {
        await this.memoryFallback.clear();
      }
      return;
    }
    await this.runTransaction<undefined>(db, 'readwrite', (store) =>
      store.clear(),
    );
  }

  async count(): Promise<number> {
    const db = await this.openDatabase();
    if (!db) {
      return this.ssrFallback === 'memory' ? this.memoryFallback.count() : 0;
    }
    return this.runTransaction<number>(db, 'readonly', (store) =>
      store.count(),
    );
  }

  close(): void {
    if (!this.dbPromise) {
      return;
    }
    const current = this.dbPromise;
    this.dbPromise = null;
    void current.then((db) => db.close()).catch(() => {});
  }
}
