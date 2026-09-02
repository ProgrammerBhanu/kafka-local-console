export const MESSAGING_SYSTEM = Object.freeze({
  KAFKA: 'kafka',
  MQTT: 'mqtt'
});

export const MESSAGING_SYSTEMS = Object.freeze([
  MESSAGING_SYSTEM.KAFKA,
  MESSAGING_SYSTEM.MQTT
]);

const kafkaCapabilities = Object.freeze({
  topicAdministration: true,
  topicDiscovery: true,
  partitions: true,
  replicas: true,
  keys: true,
  headers: true,
  acknowledgements: true,
  qos: false,
  retain: false,
  brokerHistory: true
});

const mqttCapabilities = Object.freeze({
  topicAdministration: false,
  topicDiscovery: false,
  partitions: false,
  replicas: false,
  keys: false,
  headers: true,
  userProperties: true,
  acknowledgements: false,
  qos: true,
  retain: true,
  brokerHistory: false
});

export const MESSAGING_CONFIG = Object.freeze({
  [MESSAGING_SYSTEM.KAFKA]: Object.freeze({
    id: MESSAGING_SYSTEM.KAFKA,
    label: 'Kafka',
    defaultConnection: 'localhost:9092',
    connectionLabel: 'Kafka brokers',
    connectionPlaceholder: 'localhost:9092',
    connectionQueryKey: 'brokers',
    capabilities: kafkaCapabilities
  }),
  [MESSAGING_SYSTEM.MQTT]: Object.freeze({
    id: MESSAGING_SYSTEM.MQTT,
    label: 'MQTT',
    defaultConnection: 'mqtt://localhost:1883',
    connectionLabel: 'MQTT broker URL',
    connectionPlaceholder: 'mqtt://localhost:1883',
    connectionQueryKey: 'broker',
    capabilities: mqttCapabilities
  })
});

export const SESSION_ARCHIVE_LIMIT = 500;
export const MAX_SESSION_ARCHIVE_LIMIT = 5000;

function plainObject(value) {
  return value && typeof value === 'object' && !Array.isArray(value)
    ? value
    : {};
}

function text(value) {
  return value == null ? '' : String(value);
}

function normalizedConnectionCandidate(connections, system) {
  if (typeof connections === 'string') {
    return connections;
  }

  const values = plainObject(connections);
  if (values[system] != null) {
    return values[system];
  }

  if (system === MESSAGING_SYSTEM.MQTT) {
    return values.mqttBrokerUrl ?? values.mqttBroker ?? values.broker;
  }

  return values.kafkaBrokers ?? values.brokers;
}

function normalizeHeaders(value) {
  return Object.fromEntries(
    Object.entries(plainObject(value))
      .filter(([key]) => key.trim())
      .map(([key, headerValue]) => [key.trim(), text(headerValue)])
  );
}

function normalizeTimestamp(value, fallback) {
  if (value != null && value !== '') {
    const numeric = Number(value);
    if (Number.isFinite(numeric) && numeric >= 0) {
      return numeric;
    }

    const parsed = Date.parse(String(value));
    if (!Number.isNaN(parsed)) {
      return parsed;
    }
  }

  const fallbackNumber = Number(fallback);
  return Number.isFinite(fallbackNumber) && fallbackNumber >= 0
    ? fallbackNumber
    : Date.now();
}

function normalizePartition(value) {
  if (value === '' || value == null) {
    return null;
  }

  const partition = Number(value);
  return Number.isInteger(partition) && partition >= 0 ? partition : null;
}

function normalizeSize(value, body) {
  const size = Number(value);
  if (Number.isFinite(size) && size >= 0) {
    return Math.trunc(size);
  }

  return typeof TextEncoder === 'function'
    ? new TextEncoder().encode(body).byteLength
    : body.length;
}

function normalizedLimit(value) {
  const number = Number(value);
  if (!Number.isFinite(number)) {
    return SESSION_ARCHIVE_LIMIT;
  }

  return Math.min(
    MAX_SESSION_ARCHIVE_LIMIT,
    Math.max(1, Math.trunc(number))
  );
}

export function normalizeMessagingSystem(value, fallback = MESSAGING_SYSTEM.KAFKA) {
  const normalized = text(value).trim().toLowerCase();
  if (MESSAGING_SYSTEMS.includes(normalized)) {
    return normalized;
  }

  const normalizedFallback = text(fallback).trim().toLowerCase();
  return MESSAGING_SYSTEMS.includes(normalizedFallback)
    ? normalizedFallback
    : MESSAGING_SYSTEM.KAFKA;
}

export function messagingConfig(system) {
  return MESSAGING_CONFIG[normalizeMessagingSystem(system)];
}

export function activeConnection(system, connections = {}) {
  const normalizedSystem = normalizeMessagingSystem(system);
  const candidate = text(
    normalizedConnectionCandidate(connections, normalizedSystem)
  ).trim();

  return candidate || MESSAGING_CONFIG[normalizedSystem].defaultConnection;
}

export function messagingQuery(system, connections = {}, extra = {}) {
  const normalizedSystem = normalizeMessagingSystem(system);
  const config = MESSAGING_CONFIG[normalizedSystem];
  const params = new URLSearchParams({
    system: normalizedSystem,
    [config.connectionQueryKey]: activeConnection(normalizedSystem, connections)
  });

  Object.entries(plainObject(extra)).forEach(([key, value]) => {
    if (value == null || value === '') {
      return;
    }

    if (Array.isArray(value)) {
      params.set(key, value.join(','));
      return;
    }

    params.set(key, String(value));
  });

  return params;
}

export function clampQos(value, fallback = 0) {
  const fallbackNumber = Number(fallback);
  const safeFallback = Number.isFinite(fallbackNumber)
    ? Math.min(2, Math.max(0, Math.trunc(fallbackNumber)))
    : 0;
  const number = Number(value);

  if (!Number.isFinite(number)) {
    return safeFallback;
  }

  return Math.min(2, Math.max(0, Math.trunc(number)));
}

/**
 * Format a topic-data body without changing scalar payloads. Objects and
 * arrays are expanded for readability; JSON strings, numbers, booleans, and
 * the literal `null` stay byte-for-byte faithful to the received text.
 */
export function formatTopicDataBody(value) {
  if (value == null || value === '') {
    return {
      empty: true,
      text: ''
    };
  }

  if (typeof value !== 'string') {
    return {
      empty: false,
      text: value && typeof value === 'object'
        ? JSON.stringify(value, null, 2)
        : String(value)
    };
  }

  try {
    const parsed = JSON.parse(value);
    if (parsed !== null && typeof parsed === 'object') {
      return {
        empty: false,
        text: JSON.stringify(parsed, null, 2)
      };
    }
  } catch {
    // Non-JSON payloads are intentionally displayed exactly as received.
  }

  return {
    empty: false,
    text: value
  };
}

export function normalizeTopicDataMessage(message, options = {}) {
  const source = plainObject(message);
  const settings = typeof options === 'string'
    ? { system: options }
    : plainObject(options);
  const system = normalizeMessagingSystem(settings.system ?? source.system);
  const topic = text(source.topic).trim();
  const value = text(source.value ?? source.payload ?? source.message);
  const timestamp = normalizeTimestamp(
    source.timestamp ?? source.receivedAt ?? source.publishedAt,
    settings.now
  );
  const kafka = system === MESSAGING_SYSTEM.KAFKA;
  const partition = kafka ? normalizePartition(source.partition) : null;
  const offset = kafka && source.offset != null ? text(source.offset) : '';
  const mqttProperties = plainObject(source.properties ?? source.packet?.properties);
  const headers = normalizeHeaders(
    kafka
      ? source.headers
      : (source.headers ?? source.userProperties ?? mqttProperties.userProperties)
  );
  const qos = kafka ? null : clampQos(source.qos ?? source.packet?.qos);
  const retain = kafka ? false : Boolean(source.retain ?? source.packet?.retain);
  const packetId = kafka
    ? ''
    : text(source.packetId ?? source.messageId ?? source.packet?.messageId);
  const id = text(source.id).trim() || (kafka
    ? `${system}:${topic}:${partition ?? ''}:${offset}`
    : `${system}:${topic}:${packetId}:${timestamp}`);

  return {
    id,
    system,
    topic,
    timestamp,
    key: kafka ? text(source.key) : '',
    value,
    headers,
    partition,
    offset,
    qos,
    retain,
    packetId: kafka ? null : (packetId || null),
    size: normalizeSize(source.size ?? source.packet?.length, value),
    properties: kafka ? {} : mqttProperties
  };
}

export function filterAndSortTopicData(messages, options = {}) {
  const settings = plainObject(options);
  const requestedSystem = text(settings.system).trim()
    ? normalizeMessagingSystem(settings.system)
    : '';
  const requestedTopic = text(settings.topic).trim();
  const query = text(settings.query ?? settings.filter).trim().toLowerCase();
  const oldestFirst = text(settings.sort).trim().toLowerCase() === 'oldest';

  return (Array.isArray(messages) ? messages : [])
    .map((message, index) => ({
      index,
      message: normalizeTopicDataMessage(message, {
        system: message?.system,
        now: 0
      })
    }))
    .filter(({ message }) => !requestedSystem || message.system === requestedSystem)
    .filter(({ message }) => !requestedTopic || message.topic === requestedTopic)
    .filter(({ message }) => !query || JSON.stringify(message).toLowerCase().includes(query))
    .sort((left, right) => {
      const timestampDifference = left.message.timestamp - right.message.timestamp;
      const indexDifference = left.index - right.index;
      const difference = timestampDifference || indexDifference;
      return oldestFirst ? difference : -difference;
    })
    .map(({ message }) => message);
}

export function appendSessionArchive(archive, additions, options = {}) {
  const settings = typeof options === 'number'
    ? { limit: options }
    : plainObject(options);
  const incoming = Array.isArray(additions) ? additions : [additions];
  const current = Array.isArray(archive) ? archive : [];
  const normalized = [...current, ...incoming]
    .filter((message) => message != null)
    .map((message) => normalizeTopicDataMessage(message, {
      system: message?.system ?? settings.system,
      now: settings.now
    }));

  return normalized.slice(-normalizedLimit(settings.limit));
}
