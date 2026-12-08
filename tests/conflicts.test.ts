import { describe, expect, it } from 'vitest';
import {
  clientWins,
  createFieldLevelMerge,
  fieldLevelMerge,
  lastWriteWins,
  serverWins,
} from '../src/index.js';

interface TodoRecord extends Record<string, unknown> {
  title: string;
  completed: boolean;
  priority: number;
  notes?: string;
}

describe('Deterministic conflict resolvers', () => {
  it('resolves using lastWriteWins with timestamp comparison and deterministic tie-breaker', () => {
    const clientNewer = lastWriteWins({
      entity: 'todos',
      entityId: '1',
      clientValue: { title: 'Client', completed: true },
      serverValue: { title: 'Server', completed: false },
      clientTimestamp: 2000,
      serverTimestamp: 1000,
    });
    expect(clientNewer.resolved).toEqual({ title: 'Client', completed: true });
    expect(clientNewer.metadata.winner).toBe('client');
    expect(clientNewer.metadata.conflicts).toEqual(['completed', 'title']);

    const serverNewer = lastWriteWins({
      entity: 'todos',
      entityId: '1',
      clientValue: { title: 'Client' },
      serverValue: { title: 'Server' },
      clientTimestamp: 1000,
      serverTimestamp: 2000,
    });
    expect(serverNewer.metadata.winner).toBe('server');

    const defaultTie = lastWriteWins({
      entity: 'todos',
      entityId: '1',
      clientValue: { title: 'Client' },
      serverValue: { title: 'Server' },
      clientTimestamp: 1500,
      serverTimestamp: 1500,
    });
    expect(defaultTie.metadata.winner).toBe('server');
    expect(defaultTie.metadata.tieBreaker).toBe('server');

    const clientTie = lastWriteWins(
      {
        entity: 'todos',
        entityId: '1',
        clientValue: { title: 'Client' },
        serverValue: { title: 'Server' },
        clientTimestamp: 1500,
        serverTimestamp: 1500,
      },
      { tieBreaker: 'client' },
    );
    expect(clientTie.metadata.winner).toBe('client');
  });

  it('always selects serverValue in serverWins', () => {
    const result = serverWins({
      entity: 'todos',
      entityId: '1',
      clientValue: { title: 'Client' },
      serverValue: { title: 'Server' },
      clientTimestamp: 9999,
      serverTimestamp: 100,
    });

    expect(result.resolved).toEqual({ title: 'Server' });
    expect(result.metadata.strategy).toBe('server-wins');
    expect(result.metadata.winner).toBe('server');
    expect(result.metadata.conflicts).toEqual(['title']);
  });

  it('always selects clientValue in clientWins', () => {
    const result = clientWins({
      entity: 'todos',
      entityId: '1',
      clientValue: { title: 'Client' },
      serverValue: { title: 'Server' },
      clientTimestamp: 100,
      serverTimestamp: 9999,
    });

    expect(result.resolved).toEqual({ title: 'Client' });
    expect(result.metadata.strategy).toBe('client-wins');
    expect(result.metadata.winner).toBe('client');
    expect(result.metadata.conflicts).toEqual(['title']);
  });

  it('performs deterministic 3-way and 2-way fieldLevelMerge with metadata', () => {
    const threeWay = fieldLevelMerge<TodoRecord>({
      entity: 'todos',
      entityId: '1',
      baseValue: { title: 'Draft', completed: false, priority: 1 },
      clientValue: { title: 'Updated Title', completed: false, priority: 1 },
      serverValue: { title: 'Draft', completed: true, priority: 1 },
      clientTimestamp: 2000,
      serverTimestamp: 1500,
    });

    expect(threeWay.resolved).toEqual({
      title: 'Updated Title',
      completed: true,
      priority: 1,
    });
    expect(threeWay.metadata.strategy).toBe('field-level-merge');
    expect(threeWay.metadata.winner).toBe('merged');
    expect(threeWay.metadata.conflicts).toEqual([]);

    const customMerger = createFieldLevelMerge<TodoRecord>({
      onFieldConflict: 'last-write-wins',
      fieldPolicies: {
        priority: 'server-wins',
      },
    });

    const conflictedMerge = customMerger({
      entity: 'todos',
      entityId: '1',
      baseValue: { title: 'Old', completed: false, priority: 1 },
      clientValue: {
        title: 'Client Title',
        completed: true,
        priority: 5,
        notes: 'client note',
      },
      serverValue: {
        title: 'Server Title',
        completed: false,
        priority: 3,
      },
      clientTimestamp: 3000,
      serverTimestamp: 2000,
    });

    expect(conflictedMerge.resolved).toEqual({
      title: 'Client Title',
      completed: true,
      priority: 3,
      notes: 'client note',
    });
    expect(conflictedMerge.metadata.conflicts).toEqual(['priority', 'title']);
    expect(conflictedMerge.metadata.winner).toBe('merged');
  });
});
