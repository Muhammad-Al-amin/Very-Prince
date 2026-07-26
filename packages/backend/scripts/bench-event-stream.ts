/**
 * Latency and fan-out benchmark for the Redis Streams event transport.
 *
 * Spawns N in-process consumers (each with its own consumer group, mirroring N
 * Fastify instances), publishes M events, and reports per-event end-to-end
 * latency plus the pending-entries list of every group once drained.
 *
 * Usage:
 *   REDIS_URL=redis://localhost:6379 npx tsx scripts/bench-event-stream.ts [events] [instances]
 */

import { Redis } from 'ioredis';

const REDIS_URL = process.env['REDIS_URL'] || 'redis://localhost:6379';
const STREAM_KEY = process.env['EVENT_STREAM_KEY'] || 'very-prince:bench';
const EVENT_COUNT = Number(process.argv[2] || 1_000);
const INSTANCES = Number(process.argv[3] || 4);
const MAX_LEN = 10_000;

interface Consumer {
  group: string;
  client: Redis;
  received: number;
  stop: () => void;
}

function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const index = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return sorted[index] as number;
}

async function startConsumer(index: number, latencies: number[], onEvent: () => void): Promise<Consumer> {
  const group = `bench-instance-${index}`;
  const client = new Redis(REDIS_URL, { maxRetriesPerRequest: null });

  try {
    await client.xgroup('CREATE', STREAM_KEY, group, '$', 'MKSTREAM');
  } catch (error) {
    if (!String(error).includes('BUSYGROUP')) throw error;
  }

  const consumer: Consumer = { group, client, received: 0, stop: () => {} };
  let running = true;
  consumer.stop = () => {
    running = false;
  };

  void (async () => {
    while (running) {
      let response: [string, [string, string[]][]][] | null;
      try {
        response = (await client.xreadgroup(
        'GROUP',
        group,
        `consumer-${index}`,
        'COUNT',
        100,
        'BLOCK',
        1_000,
        'STREAMS',
        STREAM_KEY,
        '>',
        )) as [string, [string, string[]][]][] | null;
      } catch (error) {
        if (!running) break;
        throw error;
      }

      if (!response) continue;

      for (const [, entries] of response) {
        const ids: string[] = [];
        for (const [id, fields] of entries) {
          ids.push(id);
          const dataIndex = fields.indexOf('data');
          const payload = JSON.parse(fields[dataIndex + 1] as string) as { sentAt: number };
          latencies.push(Number(process.hrtime.bigint() / 1_000_000n) - payload.sentAt);
          consumer.received++;
          onEvent();
        }
        await client.xack(STREAM_KEY, group, ...ids);
      }
    }
  })();

  return consumer;
}

async function main(): Promise<void> {
  const publisher = new Redis(REDIS_URL, { maxRetriesPerRequest: 1 });
  await publisher.del(STREAM_KEY);

  const latencies: number[] = [];
  const expected = EVENT_COUNT * INSTANCES;
  let delivered = 0;
  let resolveDone: () => void = () => {};
  const done = new Promise<void>((resolve) => {
    resolveDone = resolve;
  });

  const consumers: Consumer[] = [];
  for (let i = 0; i < INSTANCES; i++) {
    consumers.push(
      await startConsumer(i, latencies, () => {
        if (++delivered >= expected) resolveDone();
      }),
    );
  }

  const publishStart = Date.now();
  for (let i = 0; i < EVENT_COUNT; i++) {
    await publisher.xadd(
      STREAM_KEY,
      'MAXLEN',
      '~',
      String(MAX_LEN),
      '*',
      'event',
      'payout_claimed',
      'data',
      JSON.stringify({ seq: i, sentAt: Number(process.hrtime.bigint() / 1_000_000n) }),
    );
  }
  const publishMs = Date.now() - publishStart;

  const timeout = setTimeout(() => resolveDone(), 30_000);
  await done;
  clearTimeout(timeout);
  await new Promise((resolve) => setTimeout(resolve, 500));

  const sorted = [...latencies].sort((a, b) => a - b);
  console.log(`events published : ${EVENT_COUNT}`);
  console.log(`instances        : ${INSTANCES}`);
  console.log(`deliveries       : ${delivered} / ${expected}`);
  console.log(`publish throughput: ${Math.round((EVENT_COUNT / publishMs) * 1000)} events/s`);
  console.log(`latency p50/p95/p99/max (ms): ${percentile(sorted, 50)} / ${percentile(sorted, 95)} / ${percentile(sorted, 99)} / ${sorted[sorted.length - 1]}`);

  for (const consumer of consumers) {
    const pending = (await publisher.xpending(STREAM_KEY, consumer.group)) as [number, ...unknown[]];
    console.log(`group ${consumer.group}: received=${consumer.received} pending=${pending[0]}`);
  }

  const streamLen = await publisher.xlen(STREAM_KEY);
  console.log(`stream length    : ${streamLen} (MAXLEN ~ ${MAX_LEN})`);

  for (const consumer of consumers) {
    consumer.stop();
  }
  // Let each blocking XREADGROUP time out before the groups disappear.
  await new Promise((resolve) => setTimeout(resolve, 1_200));

  for (const consumer of consumers) {
    await publisher.xgroup('DESTROY', STREAM_KEY, consumer.group);
    consumer.client.disconnect();
  }
  await publisher.del(STREAM_KEY);
  publisher.disconnect();
  process.exit(0);
}

void main();
