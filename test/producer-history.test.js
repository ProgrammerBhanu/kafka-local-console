import assert from 'node:assert/strict';
import test from 'node:test';

import {
  PRODUCER_EVENT_SLOTS,
  clearProducerEventsFor,
  loadProducerHistory,
  loadProducerHistoryState,
  nextAvailableProducerSlot,
  normalizeProducerEvent,
  producerSlotsFor,
  storeProducerHistory,
  upsertProducerEventSlot
} from '../public/producer-history.js';

const BROKERS_A = 'broker-a:9092,broker-b:9092';
const BROKERS_B = 'broker-c:9092';
const MQTT_BROKER = 'mqtt://broker-a:1883';
const V2_STORAGE_KEY = 'kafka-local-console.producer-events.v2';
const V1_STORAGE_KEY = 'kafka-local-console.producer-history.v1';

function completeEvent(index, overrides = {}) {
  return {
    id: `event-${index}`,
    producedAt: `2026-07-23T10:00:${String(index).padStart(2, '0')}.000Z`,
    brokers: BROKERS_A,
    topic: 'orders',
    key: `order-${index}`,
    partition: String(index % 3),
    headers: {
      'content-type': 'application/json',
      'trace-id': `trace-${index}`
    },
    acks: -1,
    value: JSON.stringify({
      eventId: `evt-${index}`,
      amount: index * 10
    }),
    valueFormat: 'json',
    result: [{
      topicName: 'orders',
      partition: index % 3,
      errorCode: 0,
      baseOffset: String(index)
    }],
    ...overrides
  };
}

function completeMqttEvent(index, overrides = {}) {
  return completeEvent(index, {
    messagingSystem: 'mqtt',
    brokers: MQTT_BROKER,
    topic: 'devices/temperature',
    key: '',
    partition: '',
    headers: {
      'content-type': 'application/json',
      source: `sensor-${index}`
    },
    acks: -1,
    qos: index % 3,
    retain: index % 2 === 1,
    result: {
      topic: 'devices/temperature',
      qos: index % 3,
      retain: index % 2 === 1,
      packetId: index
    },
    ...overrides
  });
}

function memoryStorage(initial = {}) {
  const values = new Map(Object.entries(initial));

  return {
    values,
    getItem(key) {
      return values.has(key) ? values.get(key) : null;
    },
    setItem(key, value) {
      values.set(key, value);
    }
  };
}

function fillScope(events = [completeEvent(1), completeEvent(2), completeEvent(3)]) {
  return events.reduce((history, event) => {
    const slot = nextAvailableProducerSlot(
      history,
      event.brokers,
      event.topic
    );

    assert.notEqual(slot, null);
    return upsertProducerEventSlot(history, event, slot);
  }, []);
}

test('exposes the fixed A, B, and C producer slots', () => {
  assert.deepEqual(PRODUCER_EVENT_SLOTS, ['A', 'B', 'C']);
  assert.equal(Object.isFrozen(PRODUCER_EVENT_SLOTS), true);
});

test('normalizes a complete producer event and its slot', () => {
  const result = [{
    topicName: 'orders',
    partition: 0,
    baseOffset: '42'
  }];
  const event = normalizeProducerEvent({
    slot: 'a',
    id: 'fixed-id',
    producedAt: '2026-07-23T10:30:00.000Z',
    brokers: [' broker-b:9092 ', 'broker-a:9092', 'broker-a:9092'],
    topic: ' orders ',
    key: 101,
    partition: 0,
    headers: {
      ' trace-id ': 123,
      empty: null,
      '': 'ignored'
    },
    acks: '1',
    value: '{"eventId":"evt-101"}',
    valueFormat: 'json',
    result
  });

  assert.deepEqual(event, {
    slot: 'A',
    id: 'fixed-id',
    producedAt: '2026-07-23T10:30:00.000Z',
    messagingSystem: 'kafka',
    brokers: BROKERS_A,
    topic: 'orders',
    key: '101',
    partition: '0',
    headers: {
      'trace-id': '123',
      empty: ''
    },
    acks: 1,
    value: '{"eventId":"evt-101"}',
    valueFormat: 'json',
    qos: null,
    retain: false,
    result
  });
  assert.notStrictEqual(event.result, result);

  assert.throws(
    () => normalizeProducerEvent({ ...completeEvent(1), slot: 'D' }),
    /slot must be A, B, or C/i
  );
  assert.throws(
    () => normalizeProducerEvent({ slot: 'A', topic: '  ' }),
    /topic is required/i
  );
});

test('normalizes complete MQTT details and accepts the system and broker aliases', () => {
  const result = {
    topic: 'devices/temperature',
    qos: 2,
    retain: true,
    packetId: 42
  };
  const event = normalizeProducerEvent({
    slot: 'b',
    id: 'mqtt-event',
    producedAt: '2026-07-23T10:31:00.000Z',
    system: 'MQTT',
    broker: ` ${MQTT_BROKER} `,
    topic: ' devices/temperature ',
    headers: {
      ' content-type ': 'application/json',
      source: 'sensor-42'
    },
    value: '{"temperature":21.5}',
    valueFormat: 'json',
    qos: '2',
    retain: true,
    result
  });

  assert.deepEqual(event, {
    slot: 'B',
    id: 'mqtt-event',
    producedAt: '2026-07-23T10:31:00.000Z',
    messagingSystem: 'mqtt',
    brokers: MQTT_BROKER,
    topic: 'devices/temperature',
    key: '',
    partition: '',
    headers: {
      'content-type': 'application/json',
      source: 'sensor-42'
    },
    acks: -1,
    value: '{"temperature":21.5}',
    valueFormat: 'json',
    qos: 2,
    retain: true,
    result
  });
  assert.notStrictEqual(event.result, result);

  assert.throws(
    () => normalizeProducerEvent({ ...completeMqttEvent(1), messagingSystem: 'amqp', slot: 'A' }),
    /messaging system must be Kafka or MQTT/i
  );
  assert.throws(
    () => normalizeProducerEvent({ ...completeMqttEvent(1), qos: 3, slot: 'A' }),
    /QoS must be 0, 1, or 2/i
  );
  assert.throws(
    () => normalizeProducerEvent({ ...completeMqttEvent(1), retain: 'false', slot: 'A' }),
    /retain flag must be a boolean/i
  );
});

test('assigns the first three complete events to A, B, and C', () => {
  let history = [];

  for (let index = 1; index <= 3; index += 1) {
    const event = completeEvent(index);
    const slot = nextAvailableProducerSlot(history, event.brokers, event.topic);

    assert.equal(slot, PRODUCER_EVENT_SLOTS[index - 1]);
    history = upsertProducerEventSlot(history, event, slot);
  }

  const slots = producerSlotsFor(history, BROKERS_A, 'orders');
  assert.deepEqual(slots.map(({ slot }) => slot), ['A', 'B', 'C']);
  assert.deepEqual(
    slots.map(({ event }) => event?.id),
    ['event-1', 'event-2', 'event-3']
  );

  for (const { slot, event } of slots) {
    const index = PRODUCER_EVENT_SLOTS.indexOf(slot) + 1;

    assert.equal(event.topic, 'orders');
    assert.equal(event.key, `order-${index}`);
    assert.equal(event.partition, String(index % 3));
    assert.deepEqual(event.headers, {
      'content-type': 'application/json',
      'trace-id': `trace-${index}`
    });
    assert.equal(event.acks, -1);
    assert.equal(event.value, JSON.stringify({
      eventId: `evt-${index}`,
      amount: index * 10
    }));
    assert.equal(event.valueFormat, 'json');
    assert.equal(event.result[0].baseOffset, String(index));
  }
});

test('returns null when all slots are full and leaves a fourth event unsaved', () => {
  const history = fillScope();
  const beforeFourth = structuredClone(history);
  const fourth = completeEvent(4);
  const slot = nextAvailableProducerSlot(history, fourth.brokers, fourth.topic);
  const afterFourth = slot
    ? upsertProducerEventSlot(history, fourth, slot)
    : history;

  assert.equal(slot, null);
  assert.deepEqual(afterFourth, beforeFourth);
  assert.deepEqual(
    producerSlotsFor(afterFourth, BROKERS_A, 'orders')
      .map(({ event }) => event?.id),
    ['event-1', 'event-2', 'event-3']
  );
});

test('updates only slot A in a full scope', () => {
  const history = fillScope();
  const beforeSlots = producerSlotsFor(history, BROKERS_A, 'orders');
  const unchangedB = structuredClone(beforeSlots[1].event);
  const unchangedC = structuredClone(beforeSlots[2].event);
  const replacement = completeEvent(4, {
    producedAt: '2026-07-23T12:34:56.000Z',
    key: 'replacement-key',
    partition: '9',
    headers: { revision: '2' },
    acks: 1,
    value: 'replacement-body',
    valueFormat: 'string',
    result: [{
      topicName: 'orders',
      partition: 9,
      errorCode: 0,
      baseOffset: '900'
    }]
  });
  const updated = upsertProducerEventSlot(
    history,
    replacement,
    'A'
  );
  const slots = producerSlotsFor(updated, BROKERS_A, 'orders');

  assert.equal(updated.length, 3);
  assert.deepEqual(slots[0].event, normalizeProducerEvent({
    ...replacement,
    slot: 'A'
  }));
  assert.deepEqual(slots[1].event, unchangedB);
  assert.deepEqual(slots[2].event, unchangedC);
});

test('repeated writes to A replace the same slot instead of adding records', () => {
  let history = [];

  history = upsertProducerEventSlot(history, completeEvent(1), 'A');
  history = upsertProducerEventSlot(history, completeEvent(2), 'a');
  history = upsertProducerEventSlot(history, completeEvent(3), 'A');

  assert.equal(history.length, 1);
  assert.deepEqual(producerSlotsFor(history, BROKERS_A, 'orders'), [
    {
      slot: 'A',
      event: normalizeProducerEvent({
        ...completeEvent(3),
        slot: 'A'
      })
    },
    { slot: 'B', event: null },
    { slot: 'C', event: null }
  ]);
  assert.equal(nextAvailableProducerSlot(history, BROKERS_A, 'orders'), 'B');
});

test('isolates slots by normalized broker set and topic', () => {
  let history = [];

  history = upsertProducerEventSlot(history, completeEvent(1), 'A');
  history = upsertProducerEventSlot(
    history,
    completeEvent(2, { topic: 'payments' }),
    'A'
  );
  history = upsertProducerEventSlot(
    history,
    completeEvent(3, { brokers: BROKERS_B }),
    'A'
  );
  history = upsertProducerEventSlot(history, completeEvent(4), 'B');

  assert.deepEqual(
    producerSlotsFor(history, ' broker-b:9092, broker-a:9092 ', ' orders ')
      .map(({ event }) => event?.id || null),
    ['event-1', 'event-4', null]
  );
  assert.deepEqual(
    producerSlotsFor(history, BROKERS_A, 'payments')
      .map(({ event }) => event?.id || null),
    ['event-2', null, null]
  );
  assert.deepEqual(
    producerSlotsFor(history, BROKERS_B, 'orders')
      .map(({ event }) => event?.id || null),
    ['event-3', null, null]
  );
  assert.equal(nextAvailableProducerSlot(history, BROKERS_A, 'orders'), 'C');
  assert.equal(nextAvailableProducerSlot(history, BROKERS_A, 'payments'), 'B');
});

test('isolates Kafka and MQTT slots sharing the same broker and topic identity', () => {
  const sharedBroker = 'shared-broker:1883';
  const sharedTopic = 'shared-events';
  let history = [];

  history = upsertProducerEventSlot(history, completeEvent(1, {
    brokers: sharedBroker,
    topic: sharedTopic
  }), 'A');
  history = upsertProducerEventSlot(history, completeMqttEvent(2, {
    brokers: sharedBroker,
    topic: sharedTopic
  }), 'A');
  history = upsertProducerEventSlot(history, completeMqttEvent(3, {
    brokers: sharedBroker,
    topic: sharedTopic
  }), 'B');

  assert.equal(history.length, 3);
  assert.deepEqual(
    producerSlotsFor(history, sharedBroker, sharedTopic)
      .map(({ event }) => event?.id || null),
    ['event-1', null, null]
  );
  assert.deepEqual(
    producerSlotsFor(history, sharedBroker, sharedTopic, 'MQTT')
      .map(({ event }) => event?.id || null),
    ['event-2', 'event-3', null]
  );
  assert.equal(
    nextAvailableProducerSlot(history, sharedBroker, sharedTopic, 'mqtt'),
    'C'
  );

  const updated = upsertProducerEventSlot(history, completeMqttEvent(4, {
    brokers: sharedBroker,
    topic: sharedTopic,
    qos: 2,
    retain: true
  }), 'A');

  assert.deepEqual(
    producerSlotsFor(updated, sharedBroker, sharedTopic)
      .map(({ event }) => event?.id || null),
    ['event-1', null, null]
  );
  assert.deepEqual(
    producerSlotsFor(updated, sharedBroker, sharedTopic, 'mqtt')
      .map(({ event }) => event?.id || null),
    ['event-4', 'event-3', null]
  );

  const clearedKafka = clearProducerEventsFor(
    updated,
    sharedBroker,
    sharedTopic
  );
  assert.deepEqual(
    producerSlotsFor(clearedKafka, sharedBroker, sharedTopic)
      .map(({ event }) => event),
    [null, null, null]
  );
  assert.deepEqual(
    producerSlotsFor(clearedKafka, sharedBroker, sharedTopic, 'mqtt')
      .map(({ event }) => event?.id || null),
    ['event-4', 'event-3', null]
  );
});

test('takes deep snapshots without mutating or sharing input state', () => {
  const source = completeEvent(1);
  const history = upsertProducerEventSlot([], source, 'A');

  source.headers['trace-id'] = 'changed-at-source';
  source.result[0].baseOffset = '999';
  source.result.push({ topicName: 'unexpected' });

  assert.equal(history[0].headers['trace-id'], 'trace-1');
  assert.equal(history[0].result[0].baseOffset, '1');
  assert.equal(history[0].result.length, 1);

  const nextHistory = upsertProducerEventSlot(history, completeEvent(2), 'B');
  assert.notStrictEqual(nextHistory, history);
  assert.notStrictEqual(nextHistory[0], history[0]);
  assert.notStrictEqual(nextHistory[0].headers, history[0].headers);
  assert.notStrictEqual(nextHistory[0].result, history[0].result);

  nextHistory[0].headers['trace-id'] = 'changed-in-next-history';
  nextHistory[0].result[0].baseOffset = '888';
  assert.equal(history[0].headers['trace-id'], 'trace-1');
  assert.equal(history[0].result[0].baseOffset, '1');
});

test('clears only the requested broker and topic scope', () => {
  let history = [];

  history = upsertProducerEventSlot(history, completeEvent(1), 'A');
  history = upsertProducerEventSlot(history, completeEvent(2), 'B');
  history = upsertProducerEventSlot(
    history,
    completeEvent(3, { topic: 'payments' }),
    'A'
  );
  history = upsertProducerEventSlot(
    history,
    completeEvent(4, { brokers: BROKERS_B }),
    'A'
  );

  const cleared = clearProducerEventsFor(
    history,
    'broker-b:9092,broker-a:9092',
    'orders'
  );

  assert.deepEqual(
    producerSlotsFor(cleared, BROKERS_A, 'orders')
      .map(({ event }) => event),
    [null, null, null]
  );
  assert.deepEqual(
    producerSlotsFor(cleared, BROKERS_A, 'payments')
      .map(({ event }) => event?.id || null),
    ['event-3', null, null]
  );
  assert.deepEqual(
    producerSlotsFor(cleared, BROKERS_B, 'orders')
      .map(({ event }) => event?.id || null),
    ['event-4', null, null]
  );
  assert.equal(history.length, 4);
});

test('stores and loads v2 slot history', () => {
  const storage = memoryStorage();
  const history = fillScope([
    completeEvent(1),
    completeEvent(2, { topic: 'payments' }),
    completeEvent(3)
  ]);

  assert.equal(storeProducerHistory(history, storage), true);
  assert.deepEqual([...storage.values.keys()], [V2_STORAGE_KEY]);

  const storedPayload = JSON.parse(storage.values.get(V2_STORAGE_KEY));
  assert.equal(storedPayload.version, 2);
  assert.equal(storedPayload.events.length, 3);
  assert.deepEqual(loadProducerHistory(storage), storedPayload.events);
  assert.deepEqual(
    producerSlotsFor(loadProducerHistory(storage), BROKERS_A, 'orders')
      .map(({ event }) => event?.id || null),
    ['event-1', 'event-3', null]
  );
  assert.deepEqual(
    producerSlotsFor(loadProducerHistory(storage), BROKERS_A, 'payments')
      .map(({ event }) => event?.id || null),
    ['event-2', null, null]
  );
});

test('stores and reloads complete MQTT slot details in the existing v2 payload', () => {
  const storage = memoryStorage();
  let history = [];
  history = upsertProducerEventSlot(history, completeMqttEvent(1), 'A');
  history = upsertProducerEventSlot(history, completeMqttEvent(2), 'B');

  assert.equal(storeProducerHistory(history, storage), true);

  const payload = JSON.parse(storage.values.get(V2_STORAGE_KEY));
  assert.equal(payload.version, 2);
  assert.deepEqual(
    payload.events.map(({ slot, messagingSystem, qos, retain }) => ({
      slot,
      messagingSystem,
      qos,
      retain
    })),
    [
      { slot: 'A', messagingSystem: 'mqtt', qos: 1, retain: true },
      { slot: 'B', messagingSystem: 'mqtt', qos: 2, retain: false }
    ]
  );

  const loaded = loadProducerHistory(storage);
  assert.deepEqual(loaded, payload.events);
  assert.deepEqual(
    producerSlotsFor(loaded, MQTT_BROKER, 'devices/temperature', 'mqtt')
      .map(({ event }) => event?.result || null),
    [completeMqttEvent(1).result, completeMqttEvent(2).result, null]
  );
  assert.deepEqual(
    producerSlotsFor(loaded, MQTT_BROKER, 'devices/temperature')
      .map(({ event }) => event),
    [null, null, null]
  );
});

test('loads pre-enhancement v2 records as canonical Kafka slots without rewriting storage', () => {
  const oldV2Event = normalizeProducerEvent({
    ...completeEvent(1),
    slot: 'A'
  });
  delete oldV2Event.messagingSystem;
  delete oldV2Event.qos;
  delete oldV2Event.retain;
  const rawPayload = JSON.stringify({
    version: 2,
    events: [oldV2Event]
  });
  const storage = memoryStorage({
    [V2_STORAGE_KEY]: rawPayload
  });

  const state = loadProducerHistoryState(storage);

  assert.equal(state.safeToWrite, true);
  assert.equal(state.warning, '');
  assert.deepEqual(state.events, [{
    slot: 'A',
    ...completeEvent(1),
    messagingSystem: 'kafka',
    qos: null,
    retain: false
  }]);
  assert.equal(storage.values.get(V2_STORAGE_KEY), rawPayload);
});

test('migrates legacy v1 history oldest-first into A, B, and C', () => {
  const legacyEvents = [
    completeEvent(4, { producedAt: '2026-07-23T10:04:00.000Z' }),
    completeEvent(3, { producedAt: '2026-07-23T10:03:00.000Z' }),
    completeEvent(2, { producedAt: '2026-07-23T10:02:00.000Z' }),
    completeEvent(1, { producedAt: '2026-07-23T10:01:00.000Z' })
  ];
  const storage = memoryStorage({
    [V1_STORAGE_KEY]: JSON.stringify({
      version: 1,
      events: legacyEvents
    })
  });

  const migrated = loadProducerHistory(storage);

  assert.deepEqual(
    producerSlotsFor(migrated, BROKERS_A, 'orders')
      .map(({ slot, event }) => [slot, event?.id]),
    [
      ['A', 'event-1'],
      ['B', 'event-2'],
      ['C', 'event-3']
    ]
  );

  const v2Payload = JSON.parse(storage.values.get(V2_STORAGE_KEY));
  assert.equal(v2Payload.version, 2);
  assert.deepEqual(
    v2Payload.events.map(({ slot, id }) => [slot, id]),
    [
      ['A', 'event-1'],
      ['B', 'event-2'],
      ['C', 'event-3']
    ]
  );
});

test('marks unavailable and unrecoverably corrupt storage unsafe to write', () => {
  const unavailable = loadProducerHistoryState(null);

  assert.deepEqual(unavailable.events, []);
  assert.equal(unavailable.safeToWrite, false);
  assert.match(unavailable.warning, /storage is unavailable/i);

  const corrupt = loadProducerHistoryState(memoryStorage({
    [V2_STORAGE_KEY]: '{not-json'
  }));

  assert.deepEqual(corrupt.events, []);
  assert.equal(corrupt.safeToWrite, false);
  assert.match(corrupt.warning, /invalid.*no recoverable legacy history/i);

  const unreadable = loadProducerHistoryState({
    getItem() {
      throw new Error('storage read blocked');
    }
  });

  assert.deepEqual(unreadable.events, []);
  assert.equal(unreadable.safeToWrite, false);
  assert.match(unreadable.warning, /could not be read/i);
});

test('returns migrated legacy events with a warning when the v2 write fails', () => {
  const legacyEvents = [
    completeEvent(2, { producedAt: '2026-07-23T10:02:00.000Z' }),
    completeEvent(1, { producedAt: '2026-07-23T10:01:00.000Z' })
  ];
  const storedValues = {
    [V1_STORAGE_KEY]: JSON.stringify({
      version: 1,
      events: legacyEvents
    })
  };
  const storage = {
    getItem(key) {
      return storedValues[key] || null;
    },
    setItem() {
      throw new Error('quota exceeded');
    }
  };

  const state = loadProducerHistoryState(storage);

  assert.equal(state.safeToWrite, true);
  assert.match(state.warning, /loaded for this page.*could not be migrated/i);
  assert.deepEqual(
    producerSlotsFor(state.events, BROKERS_A, 'orders')
      .map(({ event }) => event?.id || null),
    ['event-1', 'event-2', null]
  );
});

test('falls back to and migrates valid v1 history when v2 JSON is corrupt', () => {
  const storage = memoryStorage({
    [V2_STORAGE_KEY]: '{not-json',
    [V1_STORAGE_KEY]: JSON.stringify({
      version: 1,
      events: [
        completeEvent(2, { producedAt: '2026-07-23T10:02:00.000Z' }),
        completeEvent(1, { producedAt: '2026-07-23T10:01:00.000Z' })
      ]
    })
  });

  const state = loadProducerHistoryState(storage);

  assert.equal(state.safeToWrite, true);
  assert.equal(state.warning, '');
  assert.deepEqual(
    producerSlotsFor(state.events, BROKERS_A, 'orders')
      .map(({ event }) => event?.id || null),
    ['event-1', 'event-2', null]
  );

  const migratedPayload = JSON.parse(storage.values.get(V2_STORAGE_KEY));
  assert.equal(migratedPayload.version, 2);
  assert.deepEqual(
    migratedPayload.events.map(({ slot, id }) => [slot, id]),
    [['A', 'event-1'], ['B', 'event-2']]
  );
});

test('falls back to valid v1 history when the v2 payload has an invalid shape', () => {
  const storage = memoryStorage({
    [V2_STORAGE_KEY]: JSON.stringify({
      version: 2,
      events: 'not-an-array'
    }),
    [V1_STORAGE_KEY]: JSON.stringify({
      version: 1,
      events: [completeEvent(1)]
    })
  });

  const state = loadProducerHistoryState(storage);

  assert.equal(state.safeToWrite, true);
  assert.equal(state.warning, '');
  assert.deepEqual(
    producerSlotsFor(state.events, BROKERS_A, 'orders')
      .map(({ event }) => event?.id || null),
    ['event-1', null, null]
  );

  const migratedPayload = JSON.parse(storage.values.get(V2_STORAGE_KEY));
  assert.equal(migratedPayload.version, 2);
  assert.deepEqual(
    migratedPayload.events.map(({ slot, id }) => [slot, id]),
    [['A', 'event-1']]
  );
});

test('rejects a mixed valid and malformed v2 payload unless legacy can recover it', () => {
  const mixedV2 = JSON.stringify({
    version: 2,
    events: [
      normalizeProducerEvent({
        ...completeEvent(1),
        slot: 'A'
      }),
      {
        ...completeEvent(2),
        slot: 'not-a-slot'
      }
    ]
  });
  const unsafeState = loadProducerHistoryState(memoryStorage({
    [V2_STORAGE_KEY]: mixedV2
  }));

  assert.deepEqual(unsafeState.events, []);
  assert.equal(unsafeState.safeToWrite, false);
  assert.match(
    unsafeState.warning,
    /invalid.*no recoverable legacy history/i
  );

  const recoveryStorage = memoryStorage({
    [V2_STORAGE_KEY]: mixedV2,
    [V1_STORAGE_KEY]: JSON.stringify({
      version: 1,
      events: [completeEvent(3)]
    })
  });
  const recoveredState = loadProducerHistoryState(recoveryStorage);

  assert.equal(recoveredState.safeToWrite, true);
  assert.equal(recoveredState.warning, '');
  assert.deepEqual(
    producerSlotsFor(recoveredState.events, BROKERS_A, 'orders')
      .map(({ event }) => event?.id || null),
    ['event-3', null, null]
  );
  assert.deepEqual(
    JSON.parse(recoveryStorage.values.get(V2_STORAGE_KEY)).events
      .map(({ slot, id }) => [slot, id]),
    [['A', 'event-3']]
  );
});

test('rejects duplicate scope and slot records unless legacy can recover them', () => {
  const duplicateV2 = JSON.stringify({
    version: 2,
    events: [
      normalizeProducerEvent({
        ...completeEvent(1),
        slot: 'A'
      }),
      normalizeProducerEvent({
        ...completeEvent(2),
        slot: 'A'
      })
    ]
  });
  const unsafeState = loadProducerHistoryState(memoryStorage({
    [V2_STORAGE_KEY]: duplicateV2
  }));

  assert.deepEqual(unsafeState.events, []);
  assert.equal(unsafeState.safeToWrite, false);
  assert.match(
    unsafeState.warning,
    /invalid.*no recoverable legacy history/i
  );

  const recoveryStorage = memoryStorage({
    [V2_STORAGE_KEY]: duplicateV2,
    [V1_STORAGE_KEY]: JSON.stringify({
      version: 1,
      events: [completeEvent(3)]
    })
  });
  const recoveredState = loadProducerHistoryState(recoveryStorage);

  assert.equal(recoveredState.safeToWrite, true);
  assert.equal(recoveredState.warning, '');
  assert.deepEqual(
    producerSlotsFor(recoveredState.events, BROKERS_A, 'orders')
      .map(({ event }) => event?.id || null),
    ['event-3', null, null]
  );
  assert.deepEqual(
    JSON.parse(recoveryStorage.values.get(V2_STORAGE_KEY)).events
      .map(({ slot, id }) => [slot, id]),
    [['A', 'event-3']]
  );
});

test('rejects field-level v2 corruption and unsupported storage versions', () => {
  const completeStoredEvent = normalizeProducerEvent({
    ...completeEvent(1),
    slot: 'A'
  });

  for (const missingField of ['id', 'producedAt']) {
    const malformedEvent = structuredClone(completeStoredEvent);
    delete malformedEvent[missingField];
    const malformedState = loadProducerHistoryState(memoryStorage({
      [V2_STORAGE_KEY]: JSON.stringify({
        version: 2,
        events: [malformedEvent]
      })
    }));

    assert.deepEqual(malformedState.events, []);
    assert.equal(malformedState.safeToWrite, false);
    assert.match(malformedState.warning, /invalid.*no recoverable legacy history/i);
  }

  const futureVersionState = loadProducerHistoryState(memoryStorage({
    [V2_STORAGE_KEY]: JSON.stringify({
      version: 3,
      events: []
    })
  }));

  assert.deepEqual(futureVersionState.events, []);
  assert.equal(futureVersionState.safeToWrite, false);
});

test('rejects malformed messaging-system, QoS, and retain fields in v2 storage', () => {
  const mqttEvent = normalizeProducerEvent({
    ...completeMqttEvent(1),
    slot: 'A'
  });
  const malformedEvents = [
    { ...mqttEvent, messagingSystem: 'amqp' },
    { ...mqttEvent, messagingSystem: 'MQTT' },
    { ...mqttEvent, qos: 3 },
    { ...mqttEvent, qos: '1' },
    { ...mqttEvent, retain: 'true' }
  ];

  malformedEvents.forEach((event) => {
    const state = loadProducerHistoryState(memoryStorage({
      [V2_STORAGE_KEY]: JSON.stringify({
        version: 2,
        events: [event]
      })
    }));

    assert.deepEqual(state.events, []);
    assert.equal(state.safeToWrite, false);
    assert.match(state.warning, /invalid.*no recoverable legacy history/i);
  });
});

test('can load legacy slots without writing until a locked caller persists them', () => {
  const storage = memoryStorage({
    [V1_STORAGE_KEY]: JSON.stringify({
      version: 1,
      events: [completeEvent(1)]
    })
  });

  const state = loadProducerHistoryState(storage, {
    persistMigration: false
  });

  assert.equal(state.safeToWrite, true);
  assert.equal(state.needsMigration, true);
  assert.equal(storage.values.has(V2_STORAGE_KEY), false);
  assert.deepEqual(
    producerSlotsFor(state.events, BROKERS_A, 'orders')
      .map(({ event }) => event?.id || null),
    ['event-1', null, null]
  );
});

test('warns when malformed legacy records are skipped and blocks an all-invalid migration', () => {
  const mixedStorage = memoryStorage({
    [V1_STORAGE_KEY]: JSON.stringify({
      version: 1,
      events: [
        completeEvent(1),
        {
          brokers: BROKERS_A,
          topic: '  '
        }
      ]
    })
  });
  const mixedState = loadProducerHistoryState(mixedStorage);

  assert.equal(mixedState.safeToWrite, true);
  assert.match(mixedState.warning, /1 invalid legacy producer event was skipped/i);
  assert.deepEqual(
    producerSlotsFor(mixedState.events, BROKERS_A, 'orders')
      .map(({ event }) => event?.id || null),
    ['event-1', null, null]
  );

  const invalidStorage = memoryStorage({
    [V1_STORAGE_KEY]: JSON.stringify({
      version: 1,
      events: [
        null,
        {
          topic: ''
        }
      ]
    })
  });
  const invalidState = loadProducerHistoryState(invalidStorage);

  assert.deepEqual(invalidState.events, []);
  assert.equal(invalidState.safeToWrite, false);
  assert.match(invalidState.warning, /legacy producer history is invalid/i);
  assert.equal(invalidStorage.values.has(V2_STORAGE_KEY), false);
});

test('treats a valid empty v2 payload as authoritative over legacy history', () => {
  const emptyV2 = JSON.stringify({
    version: 2,
    events: []
  });
  const storage = memoryStorage({
    [V2_STORAGE_KEY]: emptyV2,
    [V1_STORAGE_KEY]: JSON.stringify({
      version: 1,
      events: [completeEvent(1)]
    })
  });

  const state = loadProducerHistoryState(storage);

  assert.deepEqual(state.events, []);
  assert.equal(state.safeToWrite, true);
  assert.equal(state.warning, '');
  assert.equal(storage.values.get(V2_STORAGE_KEY), emptyV2);
});

test('returns empty history for corrupt or unavailable storage', () => {
  assert.deepEqual(loadProducerHistory(null), []);
  assert.deepEqual(loadProducerHistory(memoryStorage({
    [V2_STORAGE_KEY]: '{not-json'
  })), []);
  assert.deepEqual(loadProducerHistory(memoryStorage({
    [V2_STORAGE_KEY]: JSON.stringify({
      version: 2,
      events: 'not-an-array'
    })
  })), []);
  assert.deepEqual(loadProducerHistory({
    getItem() {
      throw new Error('storage unavailable');
    }
  }), []);
});

test('reports unavailable storage and write failures without throwing', () => {
  const history = fillScope();

  assert.equal(storeProducerHistory(history, null), false);
  assert.equal(storeProducerHistory(history, {
    setItem() {
      throw new Error('quota exceeded');
    }
  }), false);
});
