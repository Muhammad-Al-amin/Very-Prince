# Real-time Event Fan-out (Redis Streams)

Live blockchain state mutations reach connected Next.js clients over tRPC
WebSockets. The transport between backend instances is a Redis Stream, not the
PostgreSQL indexer tables — no client-facing path polls the database.

## Flow

```
Soroban RPC → IndexerService.handleContractEvent
                 ├─ persists to PostgreSQL (history / analytics)
                 └─ publishEvent() → XADD very-prince:events (MAXLEN ~ 10000)

very-prince:events ──XREADGROUP──> instance A (group vp-instance-A) → eventBus → tRPC WS + SSE
                   └─XREADGROUP──> instance B (group vp-instance-B) → eventBus → tRPC WS + SSE
```

`packages/backend/src/services/eventStream.ts` owns both sides:

- `publishEvent(event, data)` appends to the stream, capped with `MAXLEN ~`.
  If Redis is unreachable it degrades to local-only delivery rather than
  dropping the event.
- `eventStreamConsumer` runs a blocking `XREADGROUP` loop (`BLOCK 5000`,
  `COUNT 100`) and re-emits each entry through `emitSSEEvent`, which feeds the
  in-process `eventBus` that `subscriptionRouter` and the SSE endpoint read.

## Why one consumer group per instance

A single shared group load-balances each entry to exactly one consumer, so a
client attached to another instance would never see the event. Each instance
therefore owns a group named `vp-instance-<INSTANCE_ID>`, giving broadcast
semantics while keeping per-instance delivery tracking and acknowledgement.

## Preventing unacknowledged bloat

- Every delivered entry is `XACK`-ed immediately after local delivery,
  including entries that fail to parse.
- A periodic `XAUTOCLAIM` sweep reclaims and acknowledges entries left pending
  by a consumer that died mid-delivery.
- The group is destroyed on graceful shutdown, so a rolling restart cannot
  leave an orphaned pending-entries list behind.
- `XADD ... MAXLEN ~ EVENT_STREAM_MAX_LEN` bounds the stream itself, so slow or
  disconnected clients can never grow Redis memory without limit.

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `REDIS_URL` | `redis://localhost:6379` | Redis connection |
| `EVENT_STREAM_KEY` | `very-prince:events` | Stream key |
| `EVENT_STREAM_MAX_LEN` | `10000` | Approximate retained entries |
| `EVENT_STREAM_RECLAIM_IDLE_MS` | `60000` | Pending idle time before reclaim |
| `EVENT_STREAM_RECLAIM_INTERVAL_MS` | `30000` | Reclaim sweep interval |
| `INSTANCE_ID` | random UUID | Consumer group / consumer suffix |

Set `INSTANCE_ID` to a stable value (for example the ECS task ID) so a
restarted instance reuses its own group instead of creating a new one.

## Benchmark

`packages/backend/scripts/bench-event-stream.ts` spawns N consumers, each with
its own group (mirroring N Fastify instances), publishes M events, and reports
end-to-end latency, per-group delivery counts and pending-entry counts:

```bash
npx tsx scripts/bench-event-stream.ts <events> <instances>
```

Measured against `redis:7-alpine` on a single container (publisher, consumers
and Redis all local):

| events | instances | deliveries | p50 | p95 | p99 | max | pending |
|---|---|---|---|---|---|---|---|
| 2,000 | 4 | 8,000 | 2 ms | 5 ms | 7 ms | 14 ms | 0 per group |
| 20,000 | 8 | 160,000 | 2 ms | 5 ms | 8 ms | 18 ms | 0 per group |

The 20k/8 run left the stream at 10,003 entries against `MAXLEN ~ 10000`,
confirming the cap holds under sustained load. The benchmark publishes
sequentially (one awaited `XADD` at a time), so its ~800 events/s is a
publisher round-trip limit, not a Redis fan-out limit.

## Operational checks

```bash
redis-cli XINFO STREAM very-prince:events
redis-cli XINFO GROUPS very-prince:events   # `pending` should stay at ~0
```

A steadily growing `pending` count for a group means an instance is consuming
but not acknowledging — check that instance's logs for
`Failed to acknowledge stream entries`.
