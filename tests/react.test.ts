// @vitest-environment jsdom
import { Component, act, createElement, type ReactNode } from 'react';
import { createRoot } from 'react-dom/client';
import { describe, expect, it } from 'vitest';
import { createOfflineSyncQueue } from '../src/index.js';
import {
  OfflineSyncProvider,
  useSyncQueue,
  type UseSyncQueueResult,
} from '../src/react/index.js';

(globalThis as Record<string, unknown>)['IS_REACT_ACT_ENVIRONMENT'] = true;

interface NotePayload {
  text: string;
}

describe('React adapter', () => {
  it('subscribes to queue updates inside OfflineSyncProvider and flushes mutations', async () => {
    const queue = createOfflineSyncQueue<NotePayload, NotePayload>({
      transport: async (mutation) => ({ status: 'ok', data: mutation.payload }),
    });

    let hookResult: UseSyncQueueResult<NotePayload, NotePayload> | undefined;

    function SyncStatus() {
      hookResult = useSyncQueue<NotePayload, NotePayload>();
      return createElement(
        'div',
        null,
        `${hookResult.status}:${hookResult.pendingCount}`,
      );
    }

    const container = document.createElement('div');
    const root = createRoot(container);

    await act(async () => {
      root.render(
        createElement(
          OfflineSyncProvider,
          { queue },
          createElement(SyncStatus),
        ),
      );
    });

    expect(container.textContent).toBe('idle:0');

    await act(async () => {
      await hookResult!.enqueue({
        entity: 'notes',
        entityId: 'n1',
        operation: 'create',
        payload: { text: 'Offline note' },
      });
    });

    expect(container.textContent).toBe('idle:1');
    expect(hookResult?.pendingCount).toBe(1);

    await act(async () => {
      const res = await hookResult!.flush();
      expect(res.succeeded).toBe(1);
    });

    expect(container.textContent).toBe('idle:0');
    expect(hookResult?.pendingCount).toBe(0);

    await act(async () => {
      root.unmount();
    });
  });

  it('throws a descriptive error when useSyncQueue is called outside OfflineSyncProvider', async () => {
    let caughtError: Error | null = null;

    class TestErrorBoundary extends Component<
      { children?: ReactNode },
      { hasError: boolean }
    > {
      constructor(props: { children?: ReactNode }) {
        super(props);
        this.state = { hasError: false };
      }

      static getDerivedStateFromError(error: Error) {
        caughtError = error;
        return { hasError: true };
      }

      override render() {
        if (this.state.hasError) {
          return createElement('div', null, 'error');
        }
        return this.props.children;
      }
    }

    function BrokenConsumer() {
      useSyncQueue();
      return createElement('div');
    }

    const container = document.createElement('div');
    const root = createRoot(container);

    await act(async () => {
      root.render(
        createElement(
          TestErrorBoundary,
          null,
          createElement(BrokenConsumer),
        ),
      );
    });

    expect(caughtError).toBeInstanceOf(Error);
    expect((caughtError as Error | null)?.message).toContain(
      'useSyncQueue must be used within an <OfflineSyncProvider>',
    );

    await act(async () => {
      root.unmount();
    });
  });
});
