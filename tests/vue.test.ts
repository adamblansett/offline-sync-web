// @vitest-environment jsdom
import { createApp, defineComponent, h } from 'vue';
import { describe, expect, it } from 'vitest';
import { createOfflineSyncQueue } from '../src/index.js';
import {
  provideOfflineSync,
  useSyncQueue,
  type UseVueSyncQueueResult,
} from '../src/vue/index.js';

interface TaskPayload {
  title: string;
}

describe('Vue 3 adapter', () => {
  it('provides and injects sync queue with reactive refs and automatic scope cleanup', async () => {
    const queue = createOfflineSyncQueue<TaskPayload, TaskPayload>({
      transport: async (mutation) => ({ status: 'ok', data: mutation.payload }),
    });

    let vueSync: UseVueSyncQueueResult<TaskPayload, TaskPayload> | undefined;

    const Child = defineComponent({
      setup() {
        vueSync = useSyncQueue<TaskPayload, TaskPayload>();
        return () =>
          h('div', `${vueSync?.status.value}:${vueSync?.pendingCount.value}`);
      },
    });

    const Root = defineComponent({
      setup() {
        provideOfflineSync(queue);
        return () => h(Child);
      },
    });

    const target = document.createElement('div');
    const app = createApp(Root);
    app.mount(target);

    expect(vueSync).toBeDefined();
    expect(vueSync!.status.value).toBe('idle');
    expect(vueSync!.pendingCount.value).toBe(0);

    await vueSync!.enqueue({
      entity: 'tasks',
      entityId: 'task-1',
      operation: 'create',
      payload: { title: 'Vue offline task' },
    });
    expect(vueSync!.pendingCount.value).toBe(1);

    const flushResult = await vueSync!.flush();
    expect(flushResult.succeeded).toBe(1);
    expect(vueSync!.pendingCount.value).toBe(0);

    app.unmount();

    // After unmount/scope disposal, further queue mutations should not update the unmounted ref
    await queue.enqueue({
      entity: 'tasks',
      entityId: 'task-2',
      operation: 'create',
      payload: { title: 'After unmount' },
    });
    expect(vueSync!.pendingCount.value).toBe(0);
  });
});
