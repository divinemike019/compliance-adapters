import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import {
  FileDeadLetterQueue,
  InMemoryDeadLetterQueue,
  replayDeadLetterQueue,
} from '../src/deadLetterQueue';

function makeEvent(id: string) {
  return { id, contractId: 'C', ledger: 1, timestamp: 't', type: 'ev', data: {} } as never;
}

describe('dlq replay (#821)', () => {
  it('removes successes and keeps failures (File DLQ)', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dlq-'));
    const file = path.join(dir, 'dlq.jsonl');
    const queue = new FileDeadLetterQueue(file);
    await queue.enqueue(makeEvent('ok-1'), new Error('boom'));
    await queue.enqueue(makeEvent('fail-1'), new Error('boom'));
    await queue.enqueue(makeEvent('ok-2'), new Error('boom'));

    const result = await replayDeadLetterQueue({
      queue,
      send: async (event) => {
        if ((event as { id: string }).id.startsWith('fail')) throw new Error('down');
      },
      limit: 10,
    });

    expect(result).toEqual({ delivered: 2, failed: 1, attempted: 3 });
    expect(queue.getAll().map((e) => e.event.id)).toEqual(['fail-1']);

    const dry = await replayDeadLetterQueue({
      queue,
      send: async () => {},
      dryRun: true,
    });
    expect(dry).toEqual({ delivered: 0, failed: 0, attempted: 1 });
    expect(queue.getAll()).toHaveLength(1);
  });
});

describe('replayDeadLetterQueue dry-run (#1258)', () => {
  it('never calls send when dryRun is true', async () => {
    const queue = new InMemoryDeadLetterQueue();
    await queue.enqueue(makeEvent('evt-1'), new Error('boom'));
    await queue.enqueue(makeEvent('evt-2'), new Error('boom'));

    let sendCalls = 0;
    const result = await replayDeadLetterQueue({
      queue,
      send: async () => {
        sendCalls++;
      },
      dryRun: true,
    });

    expect(sendCalls).toBe(0);
    expect(result).toEqual({ delivered: 0, failed: 0, attempted: 2 });
  });

  it('leaves the queue unchanged when dryRun is true', async () => {
    const queue = new InMemoryDeadLetterQueue();
    await queue.enqueue(makeEvent('evt-1'), new Error('boom'));
    await queue.enqueue(makeEvent('evt-2'), new Error('boom'));

    await replayDeadLetterQueue({ queue, send: async () => {}, dryRun: true });

    expect(queue.getAll()).toHaveLength(2);
    expect(queue.getAll().map((e) => e.event.id)).toEqual(['evt-1', 'evt-2']);
  });

  it('respects limit in dry-run mode', async () => {
    const queue = new InMemoryDeadLetterQueue();
    await queue.enqueue(makeEvent('evt-1'), new Error('boom'));
    await queue.enqueue(makeEvent('evt-2'), new Error('boom'));
    await queue.enqueue(makeEvent('evt-3'), new Error('boom'));

    let sendCalls = 0;
    const result = await replayDeadLetterQueue({
      queue,
      send: async () => {
        sendCalls++;
      },
      dryRun: true,
      limit: 2,
    });

    expect(sendCalls).toBe(0);
    expect(result).toEqual({ delivered: 0, failed: 0, attempted: 2 });
    expect(queue.getAll()).toHaveLength(3);
  });

  it('send is called normally when dryRun is false', async () => {
    const queue = new InMemoryDeadLetterQueue();
    await queue.enqueue(makeEvent('evt-1'), new Error('boom'));

    let sendCalls = 0;
    const result = await replayDeadLetterQueue({
      queue,
      send: async () => {
        sendCalls++;
      },
      dryRun: false,
    });

    expect(sendCalls).toBe(1);
    expect(result).toEqual({ delivered: 1, failed: 0, attempted: 1 });
    expect(queue.getAll()).toHaveLength(0);
  });
});
