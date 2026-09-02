import assert from 'node:assert/strict';
import test from 'node:test';

import {
  MAX_SESSION_ARCHIVE_LIMIT,
  MESSAGING_CONFIG,
  MESSAGING_SYSTEM,
  MESSAGING_SYSTEMS,
  SESSION_ARCHIVE_LIMIT,
  activeConnection,
  appendSessionArchive,
  clampQos,
  filterAndSortTopicData,
  formatTopicDataBody,
  messagingConfig,
  messagingQuery,
  normalizeMessagingSystem,
  normalizeTopicDataMessage
} from '../public/messaging-core.js';

test('exposes immutable Kafka and MQTT protocol configuration', () => {
  assert.deepEqual(MESSAGING_SYSTEM, {
    KAFKA: 'kafka',
    MQTT: 'mqtt'
  });
  assert.deepEqual(MESSAGING_SYSTEMS, ['kafka', 'mqtt']);
  assert.equal(Object.isFrozen(MESSAGING_SYSTEM), true);
  assert.equal(Object.isFrozen(MESSAGING_SYSTEMS), true);
  assert.equal(Object.isFrozen(MESSAGING_CONFIG), true);
  assert.equal(Object.isFrozen(MESSAGING_CONFIG.kafka.capabilities), true);

  assert.equal(MESSAGING_CONFIG.kafka.connectionQueryKey, 'brokers');
  assert.equal(MESSAGING_CONFIG.kafka.capabilities.topicAdministration, true);
  assert.equal(MESSAGING_CONFIG.kafka.capabilities.partitions, true);
  assert.equal(MESSAGING_CONFIG.kafka.capabilities.qos, false);
  assert.equal(MESSAGING_CONFIG.mqtt.connectionQueryKey, 'broker');
  assert.equal(MESSAGING_CONFIG.mqtt.capabilities.topicAdministration, false);
  assert.equal(MESSAGING_CONFIG.mqtt.capabilities.partitions, false);
  assert.equal(MESSAGING_CONFIG.mqtt.capabilities.headers, true);
  assert.equal(MESSAGING_CONFIG.mqtt.capabilities.userProperties, true);
  assert.equal(MESSAGING_CONFIG.mqtt.capabilities.qos, true);
  assert.equal(MESSAGING_CONFIG.mqtt.capabilities.brokerHistory, false);
});

test('normalizes messaging systems and defaults safely to Kafka', () => {
  assert.equal(normalizeMessagingSystem(), 'kafka');
  assert.equal(normalizeMessagingSystem(' KAFKA '), 'kafka');
  assert.equal(normalizeMessagingSystem('MqTt'), 'mqtt');
  assert.equal(normalizeMessagingSystem('amqp'), 'kafka');
  assert.equal(normalizeMessagingSystem('amqp', 'mqtt'), 'mqtt');
  assert.equal(normalizeMessagingSystem('amqp', 'also-unknown'), 'kafka');
  assert.strictEqual(messagingConfig('MQTT'), MESSAGING_CONFIG.mqtt);
  assert.strictEqual(messagingConfig('unknown'), MESSAGING_CONFIG.kafka);
});

test('resolves active connections from canonical and compatible state keys', () => {
  const connections = {
    kafka: ' kafka-a:9092,kafka-b:9092 ',
    mqtt: ' mqtt://broker.example:1883 '
  };

  assert.equal(activeConnection('kafka', connections), 'kafka-a:9092,kafka-b:9092');
  assert.equal(activeConnection('mqtt', connections), 'mqtt://broker.example:1883');
  assert.equal(activeConnection('kafka', { brokers: 'legacy:9092' }), 'legacy:9092');
  assert.equal(activeConnection('mqtt', { mqttBrokerUrl: 'mqtts://secure.example' }), 'mqtts://secure.example');
  assert.equal(activeConnection('kafka', {}), 'localhost:9092');
  assert.equal(activeConnection('mqtt', {}), 'mqtt://localhost:1883');
  assert.equal(activeConnection('mqtt', 'mqtt://direct.example'), 'mqtt://direct.example');
});

test('builds protocol-aware query parameters without empty extras', () => {
  const kafka = messagingQuery('kafka', { kafka: 'one:9092,two:9092' }, {
    topic: 'orders',
    fromBeginning: true,
    ignored: '',
    none: null,
    partitions: [0, 2]
  });
  const mqtt = messagingQuery('mqtt', { mqtt: 'mqtt://broker:1883' }, {
    topic: 'devices/one'
  });

  assert.equal(kafka.get('system'), 'kafka');
  assert.equal(kafka.get('brokers'), 'one:9092,two:9092');
  assert.equal(kafka.get('topic'), 'orders');
  assert.equal(kafka.get('fromBeginning'), 'true');
  assert.equal(kafka.get('partitions'), '0,2');
  assert.equal(kafka.has('ignored'), false);
  assert.equal(kafka.has('none'), false);
  assert.equal(mqtt.get('system'), 'mqtt');
  assert.equal(mqtt.get('broker'), 'mqtt://broker:1883');
  assert.equal(mqtt.get('topic'), 'devices/one');
  assert.equal(mqtt.has('brokers'), false);
});

test('clamps MQTT QoS to the supported integer range', () => {
  assert.equal(clampQos(-2), 0);
  assert.equal(clampQos(0), 0);
  assert.equal(clampQos('1'), 1);
  assert.equal(clampQos(1.9), 1);
  assert.equal(clampQos(20), 2);
  assert.equal(clampQos('invalid'), 0);
  assert.equal(clampQos('invalid', 2), 2);
  assert.equal(clampQos('invalid', 20), 2);
});

test('formats structured bodies while preserving JSON scalar payloads exactly', () => {
  assert.deepEqual(formatTopicDataBody(''), { empty: true, text: '' });
  assert.deepEqual(formatTopicDataBody(null), { empty: true, text: '' });
  assert.deepEqual(formatTopicDataBody('{"ok":true}'), {
    empty: false,
    text: '{\n  "ok": true\n}'
  });
  assert.deepEqual(formatTopicDataBody('[1,2]'), {
    empty: false,
    text: '[\n  1,\n  2\n]'
  });
  assert.deepEqual(formatTopicDataBody('null'), { empty: false, text: 'null' });
  assert.deepEqual(formatTopicDataBody('"hello"'), { empty: false, text: '"hello"' });
  assert.deepEqual(formatTopicDataBody('false'), { empty: false, text: 'false' });
  assert.deepEqual(formatTopicDataBody('0'), { empty: false, text: '0' });
  assert.deepEqual(formatTopicDataBody(' plain text '), { empty: false, text: ' plain text ' });
});

test('normalizes Kafka topic data into a common message shape', () => {
  const message = normalizeTopicDataMessage({
    topic: ' orders ',
    partition: '2',
    offset: 42,
    timestamp: '1785861000123',
    key: 101,
    value: '{"status":"created"}',
    headers: {
      ' content-type ': 'application/json',
      attempt: 2,
      '': 'ignored'
    },
    size: '24'
  }, 'kafka');

  assert.deepEqual(message, {
    id: 'kafka:orders:2:42',
    system: 'kafka',
    topic: 'orders',
    timestamp: 1785861000123,
    key: '101',
    value: '{"status":"created"}',
    headers: {
      'content-type': 'application/json',
      attempt: '2'
    },
    partition: 2,
    offset: '42',
    qos: null,
    retain: false,
    packetId: null,
    size: 24,
    properties: {}
  });
});

test('normalizes MQTT topic data and MQTT 5 user properties', () => {
  const message = normalizeTopicDataMessage({
    topic: ' devices/thermostat ',
    payload: '{"temperature":21.5}',
    receivedAt: '2026-08-05T10:30:00.000Z',
    packet: {
      qos: 9,
      retain: true,
      messageId: 77,
      length: 32,
      properties: {
        contentType: 'application/json',
        userProperties: {
          source: 'sensor-one'
        }
      }
    }
  }, { system: 'mqtt', now: 1 });

  assert.deepEqual(message, {
    id: `mqtt:devices/thermostat:77:${Date.parse('2026-08-05T10:30:00.000Z')}`,
    system: 'mqtt',
    topic: 'devices/thermostat',
    timestamp: Date.parse('2026-08-05T10:30:00.000Z'),
    key: '',
    value: '{"temperature":21.5}',
    headers: {
      source: 'sensor-one'
    },
    partition: null,
    offset: '',
    qos: 2,
    retain: true,
    packetId: '77',
    size: 32,
    properties: {
      contentType: 'application/json',
      userProperties: {
        source: 'sensor-one'
      }
    }
  });
});

test('normalizes the server MQTT message and publish-result fields', () => {
  const message = normalizeTopicDataMessage({
    topic: 'devices/one',
    value: 'online',
    publishedAt: '2026-08-05T11:00:00.000Z',
    qos: 1,
    retain: false,
    messageId: 55,
    userProperties: {
      source: 'console'
    }
  }, 'mqtt');

  assert.equal(message.timestamp, Date.parse('2026-08-05T11:00:00.000Z'));
  assert.equal(message.id, `mqtt:devices/one:55:${message.timestamp}`);
  assert.deepEqual(message.headers, { source: 'console' });
  assert.equal(message.qos, 1);
  assert.equal(message.packetId, '55');
});

test('filters normalized topic data and sorts newest or oldest first', () => {
  const messages = [
    { system: 'kafka', topic: 'orders', timestamp: 100, offset: '1', value: 'created' },
    { system: 'mqtt', topic: 'orders', timestamp: 300, value: 'mqtt update', qos: 1 },
    { system: 'kafka', topic: 'payments', timestamp: 400, offset: '1', value: 'paid' },
    { system: 'kafka', topic: 'orders', timestamp: 200, offset: '2', value: 'shipped' },
    { system: 'kafka', topic: 'orders', timestamp: 200, offset: '3', value: 'delivered' }
  ];

  const newest = filterAndSortTopicData(messages, {
    system: 'kafka',
    topic: 'orders',
    sort: 'newest'
  });
  const oldestFiltered = filterAndSortTopicData(messages, {
    system: 'kafka',
    topic: 'orders',
    query: 'ship',
    sort: 'oldest'
  });

  assert.deepEqual(newest.map(({ offset }) => offset), ['3', '2', '1']);
  assert.deepEqual(oldestFiltered.map(({ offset }) => offset), ['2']);
  assert.equal(newest.every(({ system, topic }) => system === 'kafka' && topic === 'orders'), true);
});

test('maintains an immutable bounded session archive', () => {
  const original = [
    { system: 'mqtt', topic: 'sensors', timestamp: 1, value: 'one' }
  ];
  const archived = appendSessionArchive(original, [
    { system: 'mqtt', topic: 'sensors', timestamp: 2, value: 'two' },
    { system: 'mqtt', topic: 'sensors', timestamp: 3, value: 'three' },
    { system: 'mqtt', topic: 'sensors', timestamp: 4, value: 'four' }
  ], { limit: 3 });

  assert.equal(SESSION_ARCHIVE_LIMIT, 500);
  assert.equal(MAX_SESSION_ARCHIVE_LIMIT, 5000);
  assert.equal(original.length, 1);
  assert.deepEqual(archived.map(({ value }) => value), ['two', 'three', 'four']);
  assert.notStrictEqual(archived, original);
  assert.equal(archived.every(({ system }) => system === 'mqtt'), true);
});

test('archive normalization applies a system and deterministic timestamp to additions', () => {
  const archived = appendSessionArchive([], {
    topic: 'devices/one',
    message: 'online'
  }, {
    system: 'mqtt',
    now: 1234,
    limit: 0
  });

  assert.equal(archived.length, 1);
  assert.equal(archived[0].system, 'mqtt');
  assert.equal(archived[0].timestamp, 1234);
  assert.equal(archived[0].value, 'online');
});
