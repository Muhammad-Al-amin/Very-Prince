import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';


const xadd = vi.fn();
const emitSSEEvent = vi.fn();

const streamClient = {
  on: vi.fn(),
  xgroup: vi.fn(),
  xreadgroup: vi.fn(),
  xack: vi.fn(),
  xautoclaim: vi.fn(),
  disconnect: vi.fn(),
};

vi.mock('ioredis', () => ({
  Redis: vi.fn(() => streamClient),
}));

vi.mock('./cache.js', () => ({
  redis: { xadd: (...args: unknown[]) => xadd(...args) },
}));

vi.mock('./sse.js', () => ({
  emitSSEEvent: (...args: unknown[]) => emitSSEEvent(...args),
}));

vi.mock('../utils/logger.js', () => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

const { publishEvent, EventStreamConsumer, EVENT_STREAM_KEY, consumerGroup } = await import('./eventStream.js');

/** Let the consumer's blocking read loop run one iteration. */
async function flush(): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, 20));
}

/** Stands in for a real `XREADGROUP ... BLOCK` that times out with no entries. */
function blockingEmptyRead(): Promise<null> {
  return new Promise((resolve) => setTimeout(() => resolve(null), 10));
}

describe('publishEvent', () => {
  beforeEach(() => {
    xadd.mockReset().mockResolvedValue('1-0');
    emitSSEEvent.mockReset();
  });

  it('appends the event to the capped stream', async () => {
    await publishEvent('payout_claimed', { amountXlm: '10' });

    expect(xadd).toHaveBeenCalledWith(
      EVENT_STREAM_KEY,
      'MAXLEN',
      '~',
      expect.any(String),
      '*',
      'event',
      'payout_claimed',
      'data',
      JSON.stringify({ amountXlm: '10' }),
    );
    expect(emitSSEEvent).not.toHaveBeenCalled();
  });

  it('falls back to local delivery when Redis is unavailable', async () => {
    xadd.mockRejectedValueOnce(new Error('ECONNREFUSED'));

    await publishEvent('org_registered', { orgId: 'stellar' });

    expect(emitSSEEvent).toHaveBeenCalledWith('org_registered', { orgId: 'stellar' });
  });
});

describe('EventStreamConsumer', () => {
  let consumer: InstanceType<typeof EventStreamConsumer>;

  beforeEach(() => {
    emitSSEEvent.mockReset();
    streamClient.xgroup.mockReset().mockResolvedValue('OK');
    streamClient.xack.mockReset().mockResolvedValue(1);
    streamClient.xautoclaim.mockReset().mockResolvedValue(['0-0', []]);
    streamClient.disconnect.mockReset();
    streamClient.xreadgroup.mockReset().mockImplementation(blockingEmptyRead);
    consumer = new EventStreamConsumer();
  });

  afterEach(async () => {
    await consumer.stop();
  });

  it('creates the consumer group and tolerates an existing one', async () => {
    streamClient.xgroup.mockRejectedValueOnce(new Error('BUSYGROUP Consumer Group name already exists'));

    await consumer.start();

    expect(streamClient.xgroup).toHaveBeenCalledWith('CREATE', EVENT_STREAM_KEY, consumerGroup, '$', 'MKSTREAM');
    expect(consumer.isRunning()).toBe(true);
  });

  it('emits delivered entries locally and acknowledges them', async () => {
    streamClient.xreadgroup.mockResolvedValueOnce([
      [
        EVENT_STREAM_KEY,
        [['5-0', ['event', 'funds_deposited', 'data', JSON.stringify({ orgId: 'stellar' })]]],
      ],
    ] as unknown as null);

    await consumer.start();
    await flush();

    expect(emitSSEEvent).toHaveBeenCalledWith('funds_deposited', { orgId: 'stellar' });
    expect(streamClient.xack).toHaveBeenCalledWith(EVENT_STREAM_KEY, consumerGroup, '5-0');
  });

  it('acknowledges entries it cannot parse so the PEL cannot grow', async () => {
    streamClient.xreadgroup.mockResolvedValueOnce([
      [EVENT_STREAM_KEY, [['6-0', ['data', 'not-an-event']]]],
    ] as unknown as null);

    await consumer.start();
    await flush();

    expect(emitSSEEvent).not.toHaveBeenCalled();
    expect(streamClient.xack).toHaveBeenCalledWith(EVENT_STREAM_KEY, consumerGroup, '6-0');
  });

  it('destroys the consumer group on shutdown', async () => {
    await consumer.start();
    await consumer.stop();

    expect(streamClient.xgroup).toHaveBeenCalledWith('DESTROY', EVENT_STREAM_KEY, consumerGroup);
    expect(streamClient.disconnect).toHaveBeenCalled();
    expect(consumer.isRunning()).toBe(false);
  });
});
