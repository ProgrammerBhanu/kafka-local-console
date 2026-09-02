import assert from 'node:assert/strict';
import test from 'node:test';

import {
  normalizeTopicDataLimit,
  readKafkaTopicData
} from '../server/kafka-topic-data.js';

function fakeKafka({
  offsets = [],
  records = [],
  adminError = null,
  consumerError = null,
  firstBatchDelayMs = 0
} = {}) {
  const calls = {
    adminConnect: 0,
    adminDisconnect: 0,
    fetchTopicOffsets: [],
    consumerConfigs: [],
    consumerConnect: 0,
    consumerSubscribe: [],
    consumerSeek: [],
    consumerPause: [],
    consumerResume: [],
    consumerRun: [],
    consumerStop: 0,
    consumerDisconnect: 0
  };

  const admin = {
    async connect() {
      calls.adminConnect += 1;
    },
    async fetchTopicOffsets(topic) {
      calls.fetchTopicOffsets.push(topic);
      if (adminError) {
        throw adminError;
      }
      return offsets.map((offset) => ({ ...offset }));
    },
    async disconnect() {
      calls.adminDisconnect += 1;
    }
  };
  let runOptions;
  let processing;
  const processRecords = async () => {
    if (firstBatchDelayMs > 0) {
      await new Promise((resolve) => setTimeout(resolve, firstBatchDelayMs));
    }

    const options = runOptions;
    if (!options) {
      return;
    }

    if (options.eachBatch) {
      const batches = new Map();
      records.forEach(({ topic, partition, message }) => {
        const key = `${topic}:${partition}`;
        const batch = batches.get(key) || { topic, partition, messages: [] };
        batch.messages.push(message);
        batches.set(key, batch);
      });
      for (const batch of batches.values()) {
        await options.eachBatch({
          batch,
          resolveOffset() {},
          async heartbeat() {},
          isRunning: () => true,
          isStale: () => false,
          pause() {}
        });
      }
      return;
    }

    for (const current of records) {
      await options.eachMessage(current);
    }
  };
  const consumer = {
    async connect() {
      calls.consumerConnect += 1;
    },
    async subscribe(options) {
      calls.consumerSubscribe.push(options);
    },
    seek(options) {
      calls.consumerSeek.push(options);
    },
    pause(options) {
      calls.consumerPause.push(options);
    },
    resume(options) {
      calls.consumerResume.push(options);
      processing = processRecords();
    },
    async run(options) {
      calls.consumerRun.push(options);
      if (consumerError) {
        throw consumerError;
      }
      runOptions = options;
    },
    async stop() {
      await processing;
      calls.consumerStop += 1;
    },
    async disconnect() {
      calls.consumerDisconnect += 1;
    }
  };

  return {
    calls,
    kafka: {
      admin() {
        return admin;
      },
      consumer(config) {
        calls.consumerConfigs.push(config);
        return consumer;
      }
    }
  };
}

function record(topic, partition, offset, overrides = {}) {
  return {
    topic,
    partition,
    message: {
      offset: String(offset),
      timestamp: String(1000 + Number(offset)),
      key: Buffer.from(`key-${offset}`),
      value: Buffer.from(`value-${offset}`),
      headers: {},
      size: 20,
      ...overrides
    }
  };
}

test('normalizes topic-data limits to a safe bounded page size', () => {
  assert.equal(normalizeTopicDataLimit(), 200);
  assert.equal(normalizeTopicDataLimit(''), 200);
  assert.equal(normalizeTopicDataLimit(0), 200);
  assert.equal(normalizeTopicDataLimit(-5), 200);
  assert.equal(normalizeTopicDataLimit(1.5), 200);
  assert.equal(normalizeTopicDataLimit('25'), 25);
  assert.equal(normalizeTopicDataLimit(1000), 1000);
  assert.equal(normalizeTopicDataLimit(50000), 1000);
});

test('returns partition metadata without creating a consumer for an empty topic', async () => {
  const { kafka, calls } = fakeKafka({
    offsets: [
      { partition: 2, low: '8', high: '8' },
      { partition: 0, low: '0', high: '0' }
    ]
  });

  const result = await readKafkaTopicData({
    kafka,
    topic: 'orders',
    limit: 50
  });

  assert.deepEqual(result, {
    messages: [],
    partitions: [
      { partition: 0, low: '0', high: '0', messages: '0' },
      { partition: 2, low: '8', high: '8', messages: '0' }
    ],
    totalMessages: '0',
    truncated: false,
    timedOut: false
  });
  assert.equal(calls.adminConnect, 1);
  assert.deepEqual(calls.fetchTopicOffsets, ['orders']);
  assert.equal(calls.adminDisconnect, 1);
  assert.equal(calls.consumerConfigs.length, 0);
});

test('reads through captured high watermarks and serializes Kafka message metadata', async () => {
  const { kafka, calls } = fakeKafka({
    offsets: [
      { partition: 1, low: '5', high: '7' },
      { partition: 0, low: '0', high: '2' }
    ],
    records: [
      record('orders', 1, 5, {
        timestamp: '300',
        headers: {
          source: Buffer.from('api'),
          attempt: 2,
          empty: null
        }
      }),
      record('orders', 0, 0, { timestamp: '200' }),
      record('orders', 1, 6, {
        timestamp: '100',
        value: null,
        size: 0
      }),
      record('orders', 0, 1, { timestamp: '200' })
    ]
  });

  const result = await readKafkaTopicData({
    kafka,
    topic: 'orders',
    limit: 20,
    timeoutMs: 100
  });

  assert.equal(result.totalMessages, '4');
  assert.equal(result.truncated, false);
  assert.equal(result.timedOut, false);
  assert.deepEqual(
    result.messages.map(({ partition, offset }) => `${partition}:${offset}`),
    ['1:6', '0:0', '0:1', '1:5']
  );
  assert.equal(result.messages[0].value, null);
  assert.deepEqual(result.messages[3].headers, {
    source: 'api',
    attempt: '2',
    empty: ''
  });
  assert.equal(result.messages[3].key, 'key-5');
  assert.equal(result.messages[3].value, 'value-5');
  assert.equal(result.messages[3].size, 20);

  assert.equal(calls.consumerConfigs.length, 1);
  assert.match(calls.consumerConfigs[0].groupId, /^kafka-local-console-data-/);
  assert.equal(calls.consumerConfigs[0].allowAutoTopicCreation, false);
  assert.equal(calls.consumerConnect, 1);
  assert.deepEqual(calls.consumerSubscribe, [{ topic: 'orders', fromBeginning: true }]);
  assert.equal(calls.consumerRun[0].autoCommit, false);
  assert.equal(calls.consumerRun[0].eachBatchAutoResolve, false);
  assert.equal(calls.consumerRun[0].partitionsConsumedConcurrently, 2);
  assert.equal(calls.consumerStop, 1);
  assert.equal(calls.consumerDisconnect, 1);
});

test('stops at the requested limit and reports the retained snapshot as truncated', async () => {
  const { kafka } = fakeKafka({
    offsets: [{ partition: 0, low: '0', high: '10' }],
    records: [
      record('events', 0, 0),
      record('events', 0, 1),
      record('events', 0, 2)
    ]
  });

  const result = await readKafkaTopicData({
    kafka,
    topic: 'events',
    limit: 2,
    timeoutMs: 100
  });

  assert.deepEqual(result.messages.map(({ offset }) => offset), ['0', '1']);
  assert.equal(result.totalMessages, '10');
  assert.equal(result.truncated, true);
  assert.equal(result.timedOut, false);
});

test('takes a fair page across partitions and can read newest offsets first', async () => {
  const { kafka, calls } = fakeKafka({
    offsets: [
      { partition: 0, low: '0', high: '5' },
      { partition: 1, low: '10', high: '15' }
    ],
    records: [
      record('events', 0, 3, { timestamp: '300' }),
      record('events', 0, 4, { timestamp: '500' }),
      record('events', 1, 13, { timestamp: '400' }),
      record('events', 1, 14, { timestamp: '600' })
    ]
  });

  const result = await readKafkaTopicData({
    kafka,
    topic: 'events',
    limit: 2,
    sort: 'newest',
    timeoutMs: 100
  });

  assert.deepEqual(
    result.messages.map(({ partition, offset }) => `${partition}:${offset}`),
    ['1:14', '0:4']
  );
  assert.deepEqual(calls.consumerSeek, [
    { topic: 'events', partition: 0, offset: '3' },
    { topic: 'events', partition: 1, offset: '13' }
  ]);
  assert.equal(result.totalMessages, '10');
  assert.equal(result.truncated, true);
});

test('returns a partial snapshot on timeout and still closes the consumer', async () => {
  const { kafka, calls } = fakeKafka({
    offsets: [{ partition: 0, low: '0', high: '2' }],
    records: [record('slow-events', 0, 0)]
  });

  const result = await readKafkaTopicData({
    kafka,
    topic: 'slow-events',
    limit: 10,
    timeoutMs: 5
  });

  assert.deepEqual(result.messages.map(({ offset }) => offset), ['0']);
  assert.equal(result.totalMessages, '2');
  assert.equal(result.truncated, true);
  assert.equal(result.timedOut, true);
  assert.equal(calls.consumerStop, 1);
  assert.equal(calls.consumerDisconnect, 1);
});

test('waits for a delayed first batch instead of treating startup as idle', async () => {
  const { kafka } = fakeKafka({
    offsets: [{ partition: 0, low: '0', high: '1' }],
    records: [record('slow-start-events', 0, 0)],
    firstBatchDelayMs: 25
  });

  const result = await readKafkaTopicData({
    kafka,
    topic: 'slow-start-events',
    limit: 10,
    idleMs: 5,
    timeoutMs: 100
  });

  assert.deepEqual(result.messages.map(({ offset }) => offset), ['0']);
  assert.equal(result.totalMessages, '1');
  assert.equal(result.truncated, false);
  assert.equal(result.timedOut, false);
});

test('disconnects clients when offset lookup or consumption fails', async () => {
  const adminFailure = fakeKafka({ adminError: new Error('metadata unavailable') });
  await assert.rejects(
    readKafkaTopicData({
      kafka: adminFailure.kafka,
      topic: 'orders'
    }),
    /metadata unavailable/
  );
  assert.equal(adminFailure.calls.adminDisconnect, 1);

  const consumerFailure = fakeKafka({
    offsets: [{ partition: 0, low: '0', high: '1' }],
    consumerError: new Error('consumer unavailable')
  });
  await assert.rejects(
    readKafkaTopicData({
      kafka: consumerFailure.kafka,
      topic: 'orders',
      timeoutMs: 100
    }),
    /consumer unavailable/
  );
  assert.equal(consumerFailure.calls.consumerStop, 1);
  assert.equal(consumerFailure.calls.consumerDisconnect, 1);
});
