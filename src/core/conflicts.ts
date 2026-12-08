export type ConflictWinner = 'client' | 'server' | 'merged';

export type ConflictStrategy =
  | 'last-write-wins'
  | 'server-wins'
  | 'client-wins'
  | 'field-level-merge';

export type FieldConflictPolicy =
  | 'last-write-wins'
  | 'server-wins'
  | 'client-wins';

export interface ConflictContext<T> {
  entity: string;
  entityId: string;
  clientValue: T;
  serverValue: T;
  clientTimestamp: number;
  serverTimestamp: number;
  baseValue?: T;
}

export interface FieldResolutionDetail {
  field: string;
  source: 'client' | 'server' | 'base';
  reason: string;
}

export interface ConflictResolutionMetadata {
  strategy: ConflictStrategy;
  winner: ConflictWinner;
  clientTimestamp: number;
  serverTimestamp: number;
  tieBreaker?: 'server' | 'client';
  conflicts: string[];
  fieldResolutions?: FieldResolutionDetail[];
}

export interface ConflictResolution<T> {
  resolved: T;
  metadata: ConflictResolutionMetadata;
}

export type ConflictResolver<T = Record<string, unknown>> = (
  context: ConflictContext<T>,
) => ConflictResolution<T>;

export interface LastWriteWinsOptions {
  tieBreaker?: 'server' | 'client';
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return false;
  }
  const proto = Object.getPrototypeOf(value) as object | null;
  return proto === Object.prototype || proto === null;
}

function deepEqual(a: unknown, b: unknown): boolean {
  if (Object.is(a, b)) {
    return true;
  }
  if (a instanceof Date && b instanceof Date) {
    return a.getTime() === b.getTime();
  }
  if (Array.isArray(a) && Array.isArray(b)) {
    if (a.length !== b.length) {
      return false;
    }
    for (let i = 0; i < a.length; i += 1) {
      if (!deepEqual(a[i], b[i])) {
        return false;
      }
    }
    return true;
  }
  if (isPlainObject(a) && isPlainObject(b)) {
    const keysA = Object.keys(a);
    const keysB = Object.keys(b);
    if (keysA.length !== keysB.length) {
      return false;
    }
    for (const key of keysA) {
      if (!Object.prototype.hasOwnProperty.call(b, key)) {
        return false;
      }
      if (!deepEqual(a[key], b[key])) {
        return false;
      }
    }
    return true;
  }
  return false;
}

function collectDivergentKeys(clientValue: unknown, serverValue: unknown): string[] {
  if (!isPlainObject(clientValue) || !isPlainObject(serverValue)) {
    return deepEqual(clientValue, serverValue) ? [] : ['$value'];
  }
  const allKeys = Array.from(
    new Set([...Object.keys(clientValue), ...Object.keys(serverValue)]),
  ).sort();
  return allKeys.filter((key) => !deepEqual(clientValue[key], serverValue[key]));
}

export function lastWriteWins<T>(
  context: ConflictContext<T>,
  options: LastWriteWinsOptions = {},
): ConflictResolution<T> {
  const tieBreaker = options.tieBreaker ?? 'server';
  const conflicts = collectDivergentKeys(
    context.clientValue,
    context.serverValue,
  );

  let winner: 'client' | 'server';
  if (context.clientTimestamp > context.serverTimestamp) {
    winner = 'client';
  } else if (context.serverTimestamp > context.clientTimestamp) {
    winner = 'server';
  } else {
    winner = tieBreaker;
  }

  return {
    resolved: winner === 'client' ? context.clientValue : context.serverValue,
    metadata: {
      strategy: 'last-write-wins',
      winner,
      clientTimestamp: context.clientTimestamp,
      serverTimestamp: context.serverTimestamp,
      tieBreaker,
      conflicts,
    },
  };
}

export function serverWins<T>(
  context: ConflictContext<T>,
): ConflictResolution<T> {
  return {
    resolved: context.serverValue,
    metadata: {
      strategy: 'server-wins',
      winner: 'server',
      clientTimestamp: context.clientTimestamp,
      serverTimestamp: context.serverTimestamp,
      conflicts: collectDivergentKeys(context.clientValue, context.serverValue),
    },
  };
}

export function clientWins<T>(
  context: ConflictContext<T>,
): ConflictResolution<T> {
  return {
    resolved: context.clientValue,
    metadata: {
      strategy: 'client-wins',
      winner: 'client',
      clientTimestamp: context.clientTimestamp,
      serverTimestamp: context.serverTimestamp,
      conflicts: collectDivergentKeys(context.clientValue, context.serverValue),
    },
  };
}

export interface FieldLevelMergeOptions<
  T extends Record<string, unknown> = Record<string, unknown>,
> {
  onFieldConflict?: FieldConflictPolicy;
  tieBreaker?: 'server' | 'client';
  fieldPolicies?: Partial<Record<keyof T, FieldConflictPolicy>>;
}

function pickByPolicy(
  policy: FieldConflictPolicy,
  clientTimestamp: number,
  serverTimestamp: number,
  tieBreaker: 'server' | 'client',
): { source: 'client' | 'server'; reason: string } {
  if (policy === 'server-wins') {
    return { source: 'server', reason: 'policy:server-wins' };
  }
  if (policy === 'client-wins') {
    return { source: 'client', reason: 'policy:client-wins' };
  }
  if (clientTimestamp > serverTimestamp) {
    return { source: 'client', reason: 'lww:client-newer' };
  }
  if (serverTimestamp > clientTimestamp) {
    return { source: 'server', reason: 'lww:server-newer' };
  }
  return {
    source: tieBreaker,
    reason: `lww:tie-${tieBreaker}`,
  };
}

export function fieldLevelMerge<T extends Record<string, unknown>>(
  context: ConflictContext<T>,
  options: FieldLevelMergeOptions<T> = {},
): ConflictResolution<T> {
  const defaultPolicy = options.onFieldConflict ?? 'last-write-wins';
  const tieBreaker = options.tieBreaker ?? 'server';
  const fieldPolicies = options.fieldPolicies ?? {};

  const clientObj = context.clientValue;
  const serverObj = context.serverValue;
  const baseObj = context.baseValue;

  const keySet = new Set<string>([
    ...Object.keys(clientObj),
    ...Object.keys(serverObj),
    ...(baseObj ? Object.keys(baseObj) : []),
  ]);
  const sortedKeys = Array.from(keySet).sort();

  const resolvedRecord: Record<string, unknown> = {};
  const conflicts: string[] = [];
  const fieldResolutions: FieldResolutionDetail[] = [];

  let pickedFromClient = false;
  let pickedFromServer = false;

  for (const key of sortedKeys) {
    const hasClient = Object.prototype.hasOwnProperty.call(clientObj, key);
    const hasServer = Object.prototype.hasOwnProperty.call(serverObj, key);
    const clientVal = clientObj[key];
    const serverVal = serverObj[key];
    const hasBase = baseObj
      ? Object.prototype.hasOwnProperty.call(baseObj, key)
      : false;
    const baseVal = baseObj ? baseObj[key] : undefined;

    if (baseObj) {
      const clientChanged =
        hasClient !== hasBase || (hasClient && !deepEqual(clientVal, baseVal));
      const serverChanged =
        hasServer !== hasBase || (hasServer && !deepEqual(serverVal, baseVal));

      if (!clientChanged && !serverChanged) {
        if (hasServer) {
          resolvedRecord[key] = serverVal;
        }
        fieldResolutions.push({
          field: key,
          source: 'base',
          reason: 'unchanged',
        });
        continue;
      }

      if (clientChanged && !serverChanged) {
        if (hasClient) {
          resolvedRecord[key] = clientVal;
        }
        pickedFromClient = true;
        fieldResolutions.push({
          field: key,
          source: 'client',
          reason: 'client-only-change',
        });
        continue;
      }

      if (!clientChanged && serverChanged) {
        if (hasServer) {
          resolvedRecord[key] = serverVal;
        }
        pickedFromServer = true;
        fieldResolutions.push({
          field: key,
          source: 'server',
          reason: 'server-only-change',
        });
        continue;
      }

      if (hasClient === hasServer && deepEqual(clientVal, serverVal)) {
        if (hasServer) {
          resolvedRecord[key] = serverVal;
        }
        fieldResolutions.push({
          field: key,
          source: 'server',
          reason: 'convergent-change',
        });
        continue;
      }

      conflicts.push(key);
      const policy =
        (fieldPolicies as Record<string, FieldConflictPolicy | undefined>)[key] ??
        defaultPolicy;
      const decision = pickByPolicy(
        policy,
        context.clientTimestamp,
        context.serverTimestamp,
        tieBreaker,
      );
      if (decision.source === 'client') {
        if (hasClient) {
          resolvedRecord[key] = clientVal;
        }
        pickedFromClient = true;
      } else {
        if (hasServer) {
          resolvedRecord[key] = serverVal;
        }
        pickedFromServer = true;
      }
      fieldResolutions.push({
        field: key,
        source: decision.source,
        reason: decision.reason,
      });
      continue;
    }

    // 2-way merge when no baseValue is provided
    if (hasClient && !hasServer) {
      resolvedRecord[key] = clientVal;
      pickedFromClient = true;
      fieldResolutions.push({
        field: key,
        source: 'client',
        reason: 'client-only-field',
      });
      continue;
    }

    if (!hasClient && hasServer) {
      resolvedRecord[key] = serverVal;
      pickedFromServer = true;
      fieldResolutions.push({
        field: key,
        source: 'server',
        reason: 'server-only-field',
      });
      continue;
    }

    if (deepEqual(clientVal, serverVal)) {
      resolvedRecord[key] = serverVal;
      fieldResolutions.push({
        field: key,
        source: 'server',
        reason: 'equal',
      });
      continue;
    }

    conflicts.push(key);
    const policy =
      (fieldPolicies as Record<string, FieldConflictPolicy | undefined>)[key] ??
      defaultPolicy;
    const decision = pickByPolicy(
      policy,
      context.clientTimestamp,
      context.serverTimestamp,
      tieBreaker,
    );
    if (decision.source === 'client') {
      resolvedRecord[key] = clientVal;
      pickedFromClient = true;
    } else {
      resolvedRecord[key] = serverVal;
      pickedFromServer = true;
    }
    fieldResolutions.push({
      field: key,
      source: decision.source,
      reason: decision.reason,
    });
  }

  let winner: ConflictWinner;
  if (pickedFromClient && pickedFromServer) {
    winner = 'merged';
  } else if (pickedFromClient) {
    winner = 'client';
  } else if (pickedFromServer) {
    winner = 'server';
  } else {
    winner = 'merged';
  }

  return {
    resolved: resolvedRecord as T,
    metadata: {
      strategy: 'field-level-merge',
      winner,
      clientTimestamp: context.clientTimestamp,
      serverTimestamp: context.serverTimestamp,
      tieBreaker,
      conflicts,
      fieldResolutions,
    },
  };
}

export function createFieldLevelMerge<T extends Record<string, unknown>>(
  options: FieldLevelMergeOptions<T> = {},
): ConflictResolver<T> {
  return (context) => fieldLevelMerge(context, options);
}
