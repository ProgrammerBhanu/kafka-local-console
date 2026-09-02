import { connect as mqttConnect, connectAsync as mqttConnectAsync } from 'mqtt';

const MQTT_PROTOCOLS = new Set(['mqtt:', 'mqtts:', 'ws:', 'wss:']);
const MAX_MQTT_TOPIC_BYTES = 65_535;

function mqttError(message) {
  return new Error(message);
}

function validateTopicValue(value) {
  if (typeof value !== 'string' || value.length === 0) {
    throw mqttError('MQTT topic is required.');
  }

  if (value.includes('\0')) {
    throw mqttError('MQTT topic cannot contain a null character.');
  }

  if (Buffer.byteLength(value, 'utf8') > MAX_MQTT_TOPIC_BYTES) {
    throw mqttError('MQTT topic cannot exceed 65,535 UTF-8 bytes.');
  }

  return value;
}

function redactMqttUrl(value) {
  const parsed = new URL(value);
  parsed.username = '';
  parsed.password = '';
  return parsed.toString();
}

function normalizedConnectionOptions(config, { oneShot }) {
  const suppliedOptions = config.clientOptions && typeof config.clientOptions === 'object'
    ? config.clientOptions
    : {};
  const options = {
    ...suppliedOptions,
    protocolVersion: 5,
    reconnectPeriod: oneShot
      ? 0
      : Math.max(0, Math.min(60_000, Math.trunc(Number(config.reconnectPeriod ?? suppliedOptions.reconnectPeriod ?? 1_000) || 0)))
  };

  for (const key of ['username', 'password', 'clientId', 'keepalive', 'connectTimeout']) {
    if (config[key] != null) {
      options[key] = config[key];
    }
  }

  if (config.clean != null) {
    options.clean = Boolean(config.clean);
  }

  if (!oneShot) {
    options.resubscribe = false;
    if (options.clean === false) {
      const requestedExpiry = Number(
        config.sessionExpiryInterval
        ?? suppliedOptions.properties?.sessionExpiryInterval
        ?? 86_400
      );
      const sessionExpiryInterval = Number.isFinite(requestedExpiry)
        ? Math.max(1, Math.min(4_294_967_295, Math.trunc(requestedExpiry)))
        : 86_400;
      options.properties = {
        ...(suppliedOptions.properties || {}),
        sessionExpiryInterval
      };
    }
  }

  return options;
}

async function endClient(client) {
  if (!client) {
    return;
  }

  if (typeof client.endAsync === 'function') {
    await client.endAsync();
    return;
  }

  await new Promise((resolve, reject) => {
    try {
      client.end(false, {}, resolve);
    } catch (error) {
      reject(error);
    }
  });
}

async function publishWithClient(client, topic, payload, options) {
  if (typeof client.publishAsync === 'function') {
    return client.publishAsync(topic, payload, options);
  }

  return new Promise((resolve, reject) => {
    client.publish(topic, payload, options, (error, packet) => {
      if (error) {
        reject(error);
        return;
      }

      resolve(packet);
    });
  });
}

async function subscribeWithClient(client, topic, options) {
  if (typeof client.subscribeAsync === 'function') {
    return client.subscribeAsync(topic, options);
  }

  return new Promise((resolve, reject) => {
    client.subscribe(topic, options, (error, grants) => {
      if (error) {
        reject(error);
        return;
      }

      resolve(grants || []);
    });
  });
}

function safeCallback(callback, value, onCallbackError) {
  if (typeof callback !== 'function') {
    return;
  }

  try {
    const result = callback(value);
    if (result && typeof result.catch === 'function') {
      result.catch(onCallbackError);
    }
  } catch (error) {
    onCallbackError(error);
  }
}

export function validateMqttUrl(value) {
  if (typeof value !== 'string' || !value.trim()) {
    throw mqttError('MQTT broker URL is required.');
  }

  let parsed;
  try {
    parsed = new URL(value.trim());
  } catch {
    throw mqttError('MQTT broker URL is invalid.');
  }

  if (!MQTT_PROTOCOLS.has(parsed.protocol)) {
    throw mqttError('MQTT broker URL must use mqtt, mqtts, ws, or wss.');
  }

  if (!parsed.hostname) {
    throw mqttError('MQTT broker URL must include a host.');
  }

  return parsed.toString();
}

export function validateMqttPublishTopic(value) {
  const topic = validateTopicValue(value);

  if (topic.includes('+') || topic.includes('#')) {
    throw mqttError('MQTT publish topic cannot contain + or # wildcards.');
  }

  return topic;
}

export function validateMqttSubscribeTopic(value) {
  const topic = validateTopicValue(value);
  const levels = topic.split('/');

  levels.forEach((level, index) => {
    if (level.includes('+') && level !== '+') {
      throw mqttError('MQTT + wildcard must occupy an entire topic level.');
    }

    if (level.includes('#') && (level !== '#' || index !== levels.length - 1)) {
      throw mqttError('MQTT # wildcard must occupy the final topic level.');
    }
  });

  return topic;
}

export function normalizeMqttQos(value, fallback = 0) {
  const fallbackNumber = Number.isFinite(Number(fallback)) ? Number(fallback) : 0;
  const number = Number.isFinite(Number(value)) ? Number(value) : fallbackNumber;
  return Math.max(0, Math.min(2, Math.trunc(number)));
}

export function normalizeMqttHeaders(headers) {
  if (!headers || typeof headers !== 'object' || Array.isArray(headers)) {
    return {};
  }

  return Object.fromEntries(
    Object.entries(headers)
      .filter(([key]) => typeof key === 'string' && key.trim())
      .map(([key, value]) => [
        key.trim(),
        Array.isArray(value)
          ? value.map((item) => item == null ? '' : String(item))
          : value == null ? '' : String(value)
      ])
  );
}

export function normalizeMqttPacket(topic, payload, packet = {}) {
  const bytes = Buffer.isBuffer(payload) ? payload : Buffer.from(payload ?? '');
  const userProperties = normalizeMqttHeaders(packet.properties?.userProperties);
  const messageId = Number(packet.messageId);

  return {
    topic: String(topic ?? ''),
    value: bytes.toString('utf8'),
    size: bytes.length,
    receivedAt: new Date().toISOString(),
    qos: normalizeMqttQos(packet.qos),
    retain: Boolean(packet.retain),
    dup: Boolean(packet.dup),
    messageId: Number.isSafeInteger(messageId) && messageId > 0 ? messageId : null,
    userProperties
  };
}

export async function checkMqttConnection(config = {}, dependencies = {}) {
  const url = validateMqttUrl(config.url);
  const connectAsync = dependencies.connectAsync || mqttConnectAsync;
  let client;
  let operationError;

  try {
    client = await connectAsync(url, normalizedConnectionOptions(config, { oneShot: true }), false);
    if (!client?.connected) {
      throw mqttError('MQTT broker connection closed before it became ready.');
    }

    return {
      ok: true,
      connected: true,
      url: redactMqttUrl(url),
      clientId: client.options?.clientId || config.clientId || '',
      protocolVersion: 5
    };
  } catch (error) {
    operationError = error;
    throw error;
  } finally {
    try {
      await endClient(client);
    } catch (error) {
      if (!operationError) {
        throw error;
      }
    }
  }
}

export async function publishMqtt(config = {}, dependencies = {}) {
  const url = validateMqttUrl(config.url);
  const topic = validateMqttPublishTopic(config.topic);
  const qos = normalizeMqttQos(config.qos);
  const retain = config.retain === true || config.retain === 'true';
  const userProperties = normalizeMqttHeaders(config.headers);
  const payload = Buffer.isBuffer(config.value)
    ? config.value
    : Buffer.from(config.value == null ? '' : String(config.value));
  const connectAsync = dependencies.connectAsync || mqttConnectAsync;
  let client;
  let operationError;

  try {
    client = await connectAsync(url, normalizedConnectionOptions(config, { oneShot: true }), false);
    if (!client?.connected) {
      throw mqttError('MQTT broker connection closed before it became ready.');
    }

    const packet = await publishWithClient(client, topic, payload, {
      qos,
      retain,
      properties: Object.keys(userProperties).length ? { userProperties } : undefined
    });
    const messageId = Number(packet?.messageId);

    return {
      ok: true,
      topic,
      qos,
      retain,
      size: payload.length,
      publishedAt: new Date().toISOString(),
      messageId: Number.isSafeInteger(messageId) && messageId > 0 ? messageId : null,
      userProperties
    };
  } catch (error) {
    operationError = error;
    throw error;
  } finally {
    try {
      await endClient(client);
    } catch (error) {
      if (!operationError) {
        throw error;
      }
    }
  }
}

export async function openMqttSubscription(config = {}, dependencies = {}) {
  const url = validateMqttUrl(config.url);
  const topic = validateMqttSubscribeTopic(config.topic);
  const qos = normalizeMqttQos(config.qos);
  if (config.clean === false && !String(config.clientId || '').trim()) {
    throw mqttError('MQTT client ID is required when Clean start is disabled.');
  }
  const connect = dependencies.connect || mqttConnect;
  const client = connect(url, normalizedConnectionOptions(config, { oneShot: false }));
  let closed = false;
  let closePromise;

  const reportError = (error) => {
    if (closed || typeof config.onError !== 'function') {
      return;
    }

    try {
      config.onError(error);
    } catch {
      // An observer error must not crash the MQTT client event loop.
    }
  };

  const handleConnect = async (connack = {}) => {
    try {
      const grants = await subscribeWithClient(client, topic, { qos });
      if (closed) {
        return;
      }

      safeCallback(config.onReady, {
        ok: true,
        topic,
        qos,
        clientId: client.options?.clientId || config.clientId || '',
        sessionPresent: Boolean(connack.sessionPresent),
        grants: (grants || []).map((grant) => ({
          topic: grant.topic,
          qos: normalizeMqttQos(grant.qos, qos)
        }))
      }, reportError);
    } catch (error) {
      reportError(error);
    }
  };

  const handleMessage = (eventTopic, payload, packet) => {
    safeCallback(
      config.onMessage,
      normalizeMqttPacket(eventTopic, payload, packet),
      reportError
    );
  };

  const handleError = (error) => {
    reportError(error);
  };

  client.on('connect', handleConnect);
  client.on('message', handleMessage);
  client.on('error', handleError);

  return {
    topic,
    qos,
    url: redactMqttUrl(url),
    async close() {
      if (!closePromise) {
        closed = true;
        client.off('connect', handleConnect);
        client.off('message', handleMessage);
        client.off('error', handleError);
        closePromise = endClient(client);
      }

      await closePromise;
    }
  };
}
