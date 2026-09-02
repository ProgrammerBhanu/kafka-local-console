import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import test from 'node:test';

import {
  checkMqttConnection,
  normalizeMqttHeaders,
  normalizeMqttPacket,
  normalizeMqttQos,
  openMqttSubscription,
  publishMqtt,
  validateMqttPublishTopic,
  validateMqttSubscribeTopic,
  validateMqttUrl
} from '../server/mqtt-support.js';

class FakeMqttClient extends EventEmitter {
  constructor(overrides = {}) {
    super();
    this.connected = overrides.connected ?? true;
    this.options = { clientId: 'test-client' };
    this.endCalls = 0;
    this.publishCalls = [];
    this.subscribeCalls = [];
    this.publishError = overrides.publishError;
  }

  async endAsync() {
    this.endCalls += 1;
  }

  async publishAsync(topic, payload, options) {
    this.publishCalls.push({ topic, payload, options });
    if (this.publishError) {
      throw this.publishError;
    }

    return { messageId: 42 };
  }

  async subscribeAsync(topic, options) {
    this.subscribeCalls.push({ topic, options });
    return [{ topic, qos: options.qos }];
  }
}

function nextTurn() {
  return new Promise((resolve) => setImmediate(resolve));
}

test('validates and normalizes supported MQTT broker URLs', () => {
  assert.equal(validateMqttUrl(' mqtt://localhost:1883 '), 'mqtt://localhost:1883');
  assert.equal(validateMqttUrl('mqtts://broker.example:8883'), 'mqtts://broker.example:8883');
  assert.equal(validateMqttUrl('ws://localhost:9001/mqtt'), 'ws://localhost:9001/mqtt');
  assert.equal(validateMqttUrl('wss://broker.example/mqtt'), 'wss://broker.example/mqtt');

  assert.throws(() => validateMqttUrl(''), /required/);
  assert.throws(() => validateMqttUrl('localhost:1883'), /must use mqtt/);
  assert.throws(() => validateMqttUrl('http://localhost:1883'), /must use mqtt/);
  assert.throws(() => validateMqttUrl('mqtt:///missing-host'), /include a host/);
});

test('publish topics reject MQTT wildcards', () => {
  assert.equal(validateMqttPublishTopic('orders/created'), 'orders/created');
  assert.throws(() => validateMqttPublishTopic(''), /required/);
  assert.throws(() => validateMqttPublishTopic('orders/+'), /cannot contain/);
  assert.throws(() => validateMqttPublishTopic('orders/#'), /cannot contain/);
  assert.throws(() => validateMqttPublishTopic('orders/\0created'), /null character/);
});

test('subscription topics accept only well-formed MQTT wildcards', () => {
  assert.equal(validateMqttSubscribeTopic('orders/+'), 'orders/+');
  assert.equal(validateMqttSubscribeTopic('orders/#'), 'orders/#');
  assert.equal(validateMqttSubscribeTopic('#'), '#');

  assert.throws(() => validateMqttSubscribeTopic(''), /required/);
  assert.throws(() => validateMqttSubscribeTopic('orders/item+'), /entire topic level/);
  assert.throws(() => validateMqttSubscribeTopic('orders/#/created'), /final topic level/);
  assert.throws(() => validateMqttSubscribeTopic('orders/item#'), /final topic level/);
});

test('QoS normalization clamps values to the MQTT range', () => {
  assert.equal(normalizeMqttQos(-3), 0);
  assert.equal(normalizeMqttQos(0), 0);
  assert.equal(normalizeMqttQos('1'), 1);
  assert.equal(normalizeMqttQos(1.9), 1);
  assert.equal(normalizeMqttQos(99), 2);
  assert.equal(normalizeMqttQos('invalid', 2), 2);
});

test('headers and incoming packets normalize to MQTT 5 user properties', () => {
  assert.deepEqual(normalizeMqttHeaders({
    ' trace-id ': 123,
    attempts: [1, null, '3'],
    empty: null,
    '': 'ignored'
  }), {
    'trace-id': '123',
    attempts: ['1', '', '3'],
    empty: ''
  });

  const message = normalizeMqttPacket('orders/created', Buffer.from('hello'), {
    qos: 1,
    retain: true,
    dup: true,
    messageId: 19,
    properties: {
      userProperties: { source: 'test' }
    }
  });

  assert.deepEqual({ ...message, receivedAt: '<timestamp>' }, {
    topic: 'orders/created',
    value: 'hello',
    size: 5,
    receivedAt: '<timestamp>',
    qos: 1,
    retain: true,
    dup: true,
    messageId: 19,
    userProperties: { source: 'test' }
  });
});

test('connection checks force one-shot clients and always close them', async () => {
  const client = new FakeMqttClient();
  let connection;
  const result = await checkMqttConnection({
    url: 'mqtt://user:secret@localhost:1883',
    clientOptions: { reconnectPeriod: 9_999 }
  }, {
    connectAsync: async (url, options, allowRetries) => {
      connection = { url, options, allowRetries };
      return client;
    }
  });

  assert.equal(connection.options.protocolVersion, 5);
  assert.equal(connection.options.reconnectPeriod, 0);
  assert.equal(connection.allowRetries, false);
  assert.equal(result.url, 'mqtt://localhost:1883');
  assert.equal(result.clientId, 'test-client');
  assert.equal(client.endCalls, 1);
});

test('publishing maps headers to MQTT 5 properties and closes on success or failure', async () => {
  const client = new FakeMqttClient();
  const result = await publishMqtt({
    url: 'mqtt://localhost:1883',
    topic: 'orders/created',
    value: 'payload',
    qos: 9,
    retain: true,
    headers: { source: 'console' }
  }, {
    connectAsync: async () => client
  });

  assert.equal(result.qos, 2);
  assert.equal(result.messageId, 42);
  assert.equal(client.endCalls, 1);
  assert.deepEqual(client.publishCalls[0], {
    topic: 'orders/created',
    payload: Buffer.from('payload'),
    options: {
      qos: 2,
      retain: true,
      properties: {
        userProperties: { source: 'console' }
      }
    }
  });

  const failedClient = new FakeMqttClient({ publishError: new Error('publish failed') });
  await assert.rejects(
    publishMqtt({
      url: 'mqtt://localhost:1883',
      topic: 'orders/created',
      value: 'payload'
    }, {
      connectAsync: async () => failedClient
    }),
    /publish failed/
  );
  assert.equal(failedClient.endCalls, 1);
});

test('subscriptions report readiness and normalized messages and close idempotently', async () => {
  const client = new FakeMqttClient();
  const ready = [];
  const messages = [];
  const errors = [];
  let connectionOptions;
  const subscription = await openMqttSubscription({
    url: 'mqtt://localhost:1883',
    topic: 'orders/#',
    qos: 1,
    onReady: (event) => ready.push(event),
    onMessage: (event) => messages.push(event),
    onError: (error) => errors.push(error)
  }, {
    connect: (_url, options) => {
      connectionOptions = options;
      return client;
    }
  });

  client.emit('connect', { sessionPresent: false });
  await nextTurn();
  client.emit('message', 'orders/created', Buffer.from('{"id":1}'), {
    qos: 1,
    retain: false,
    dup: false,
    messageId: 7,
    properties: { userProperties: { trace: 'abc' } }
  });
  client.emit('error', new Error('temporary'));

  assert.equal(connectionOptions.protocolVersion, 5);
  assert.equal(connectionOptions.resubscribe, false);
  assert.deepEqual(client.subscribeCalls, [{
    topic: 'orders/#',
    options: { qos: 1 }
  }]);
  assert.equal(ready.length, 1);
  assert.equal(ready[0].topic, 'orders/#');
  assert.equal(messages.length, 1);
  assert.equal(messages[0].topic, 'orders/created');
  assert.equal(messages[0].userProperties.trace, 'abc');
  assert.match(errors[0].message, /temporary/);

  await subscription.close();
  await subscription.close();
  assert.equal(client.endCalls, 1);
  assert.equal(client.listenerCount('connect'), 0);
  assert.equal(client.listenerCount('message'), 0);
  assert.equal(client.listenerCount('error'), 0);
});

test('persistent MQTT subscriptions require an ID and request session expiry', async () => {
  await assert.rejects(
    openMqttSubscription({
      url: 'mqtt://localhost:1883',
      topic: 'orders/#',
      clean: false
    }, {
      connect: () => new FakeMqttClient()
    }),
    /client ID is required/i
  );

  const client = new FakeMqttClient();
  let connectionOptions;
  const subscription = await openMqttSubscription({
    url: 'mqtt://localhost:1883',
    topic: 'orders/#',
    clientId: 'orders-console',
    clean: false,
    sessionExpiryInterval: 120
  }, {
    connect: (_url, options) => {
      connectionOptions = options;
      return client;
    }
  });

  assert.equal(connectionOptions.clean, false);
  assert.equal(connectionOptions.clientId, 'orders-console');
  assert.equal(connectionOptions.properties.sessionExpiryInterval, 120);
  await subscription.close();
});
