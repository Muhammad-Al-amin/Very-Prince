/**
 * @file eventStream.ts
 * @description Redis Streams transport for live blockchain state mutations.
 *
 * The indexer appends parsed Soroban events to an append-only Redis Stream
 * instead of relying on database polling. Every Fastify instance runs its own
 * consumer group over that stream, so each instance receives the full event
 * fan-out and re-emits it on the in-process `eventBus`, which backs both the
 * tRPC WebSocket subscriptions and the SSE endpoint.
 *
 * Per-instance consumer groups (rather than one shared group) are required for
 * broadcast semantics: a shared group would load-balance each event to exactly
 * one instance, and clients connected elsewhere would never see it.
 *
 * Memory safety:
 * - Every delivered entry is `XACK`-ed immediately after local delivery, so the
 *   pending-entries list stays empty.
 * - Entries left pending by a crashed instance are reclaimed and acknowledged
 *   by `XAUTOCLAIM` sweeps.
 * - The stream itself is capped with `XADD ... MAXLEN ~`.
 * - Consumer groups are destroyed on graceful shutdown.
 */

import { Redis } from 'ioredis';
import { randomUUID } from 'node:crypto';
import { redis } from './cache.js';
import { emitSSEEvent } from './sse.js';
import { logger } from '../utils/logger.js';

const REDIS_URL = process.env['REDIS_URL'] || 'redis://localhost:6379';

export const EVENT_STREAM_KEY = process.env['EVENT_STREAM_KEY'] || 'very-prince:events';

/** Approximate cap on retained stream entries. */
const STREAM_MAX_LEN = Number(process.env['EVENT_STREAM_MAX_LEN'] || 10_000);

/** How long an entry may stay pending before another consumer reclaims it. */
const PENDING_IDLE_RECLAIM_MS = Number(process.env['EVENT_STREAM_RECLAIM_IDLE_MS'] || 60_000);

const RECLAIM_INTERVAL_MS = Number(process.env['EVENT_STREAM_RECLAIM_INTERVAL_MS'] || 30_000);

const READ_BLOCK_MS = 5_000;
const READ_COUNT = 100;

const instanceId = process.env['INSTANCE_ID'] || randomUUID();

export const consumerGroup = `vp-instance-${instanceId}`;
export const consumerName = `consumer-${instanceId}`;

interface StreamEvent {
  event: string;
  data: unknown;
}

/**
 * Append an event to the Redis Stream so every backend instance can fan it out.
 * Falls back to local-only delivery when Redis is unavailable.
 */
export async function publishEvent(event: string, data: unknown): Promise<void> {
  try {
    await redis.xadd(
      EVENT_STREAM_KEY,
      'MAXLEN',
      '~',
      String(STREAM_MAX_LEN),
      '*',
      'event',
      event,
      'data',
      JSON.stringify(data ?? null),
    );
  } catch (error) {
    logger.error({ err: error, event }, 'Failed to publish event to Redis Stream, delivering locally');
    emitSSEEvent(event, data);
  }
}

function parseEntry(fields: string[]): StreamEvent | null {
  let event: string | undefined;
  let raw: string | undefined;

  for (let i = 0; i < fields.length - 1; i += 2) {
    const key = fields[i];
    const value = fields[i + 1];
    if (key === 'event') event = value;
    if (key === 'data') raw = value;
  }

  if (!event) return null;

  let data: unknown = null;
  if (raw !== undefined) {
    try {
      data = JSON.parse(raw);
    } catch (error) {
      logger.warn({ err: error, event }, 'Malformed event payload on stream');
    }
  }

  return { event, data };
}

export class EventStreamConsumer {
  private client: Redis | null = null;
  private reclaimTimer: ReturnType<typeof setInterval> | null = null;
  private running = false;
  private loop: Promise<void> = Promise.resolve();

  isRunning(): boolean {
    return this.running;
  }

  async start(): Promise<void> {
    if (this.running) return;

    this.client = new Redis(REDIS_URL, { maxRetriesPerRequest: null });
    this.client.on('error', (err) => {
      logger.error({ err }, 'Event stream Redis client error');
    });

    await this.ensureGroup();

    this.running = true;
    this.loop = this.consume();
    this.reclaimTimer = setInterval(() => {
      void this.reclaimStale();
    }, RECLAIM_INTERVAL_MS);

    logger.info({ stream: EVENT_STREAM_KEY, consumerGroup }, 'Redis Streams event consumer started');
  }

  async stop(): Promise<void> {
    if (!this.running) return;
    this.running = false;

    if (this.reclaimTimer) {
      clearInterval(this.reclaimTimer);
      this.reclaimTimer = null;
    }

    await this.loop;

    // Destroying the per-instance group releases any residual pending entries
    // so a restarting instance cannot leak an ever-growing PEL.
    try {
      await this.client?.xgroup('DESTROY', EVENT_STREAM_KEY, consumerGroup);
    } catch (error) {
      logger.warn({ err: error }, 'Failed to destroy consumer group on shutdown');
    }

    this.client?.disconnect();
    this.client = null;
    logger.info({ consumerGroup }, 'Redis Streams event consumer stopped');
  }

  private async ensureGroup(): Promise<void> {
    try {
      await this.client?.xgroup('CREATE', EVENT_STREAM_KEY, consumerGroup, '$', 'MKSTREAM');
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      if (!message.includes('BUSYGROUP')) throw error;
    }
  }

  private async consume(): Promise<void> {
    while (this.running) {
      try {
        const response = (await this.client?.xreadgroup(
          'GROUP',
          consumerGroup,
          consumerName,
          'COUNT',
          READ_COUNT,
          'BLOCK',
          READ_BLOCK_MS,
          'STREAMS',
          EVENT_STREAM_KEY,
          '>',
        )) as [string, [string, string[]][]][] | null;

        if (!response) continue;

        for (const [, entries] of response) {
          await this.deliver(entries);
        }
      } catch (error) {
        if (!this.running) break;
        logger.error({ err: error }, 'Event stream read failed, retrying');
        await new Promise((resolve) => setTimeout(resolve, 1_000));
      }
    }
  }

  private async deliver(entries: [string, string[]][]): Promise<void> {
    const ids: string[] = [];

    for (const [id, fields] of entries) {
      ids.push(id);
      const parsed = parseEntry(fields);
      if (!parsed) {
        logger.warn({ id }, 'Skipping stream entry without an event name');
        continue;
      }
      emitSSEEvent(parsed.event, parsed.data);
    }

    if (ids.length > 0) {
      await this.ack(ids);
    }
  }

  private async ack(ids: string[]): Promise<void> {
    try {
      await this.client?.xack(EVENT_STREAM_KEY, consumerGroup, ...ids);
    } catch (error) {
      logger.error({ err: error, count: ids.length }, 'Failed to acknowledge stream entries');
    }
  }

  /**
   * Reclaim entries this group left pending (for example after a crash mid
   * delivery) and acknowledge them so the pending-entries list cannot grow
   * unbounded.
   */
  private async reclaimStale(): Promise<void> {
    if (!this.running || !this.client) return;

    try {
      const result = (await this.client.xautoclaim(
        EVENT_STREAM_KEY,
        consumerGroup,
        consumerName,
        PENDING_IDLE_RECLAIM_MS,
        '0-0',
        'COUNT',
        READ_COUNT,
      )) as [string, [string, string[]][]] | null;

      const entries = result?.[1] ?? [];
      if (entries.length > 0) {
        logger.warn({ count: entries.length }, 'Reclaiming stale pending stream entries');
        await this.deliver(entries);
      }
    } catch (error) {
      logger.error({ err: error }, 'Failed to reclaim stale stream entries');
    }
  }
}

export const eventStreamConsumer = new EventStreamConsumer();
