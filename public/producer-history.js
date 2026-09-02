export const PRODUCER_EVENT_SLOTS = Object.freeze(['A', 'B', 'C']);

const STORAGE_KEY = 'kafka-local-console.producer-events.v2';
const LEGACY_STORAGE_KEY = 'kafka-local-console.producer-history.v1';
const STORAGE_VERSION = 2;
const DEFAULT_MESSAGING_SYSTEM = 'kafka';
const MESSAGING_SYSTEMS = Object.freeze(['kafka', 'mqtt']);

export function isProducerHistoryStorageKey(key) {
  return key == null || key === STORAGE_KEY || key === LEGACY_STORAGE_KEY;
}

function defaultStorage() {
  try {
    return globalThis.localStorage || null;
  } catch {
    return null;
  }
}

function cloneJson(value) {
  if (value === undefined) {
    return undefined;
  }

  try {
    return JSON.parse(JSON.stringify(value));
  } catch {
    return null;
  }
}

function eventId() {
  try {
    return globalThis.crypto?.randomUUID?.() || `${Date.now()}-${Math.random().toString(16).slice(2)}`;
  } catch {
    return `${Date.now()}-${Math.random().toString(16).slice(2)}`;
  }
}

function normalizeBrokers(value) {
  return [...new Set(
    (Array.isArray(value) ? value : String(value || '').split(','))
      .flatMap((item) => String(item).split(','))
      .map((item) => item.trim())
      .filter(Boolean)
  )]
    .sort((left, right) => left.localeCompare(right))
    .join(',');
}

function normalizeHeaders(headers) {
  if (!headers || typeof headers !== 'object' || Array.isArray(headers)) {
    return {};
  }

  return Object.fromEntries(
    Object.entries(headers)
      .filter(([key]) => String(key).trim())
      .map(([key, value]) => [String(key).trim(), value == null ? '' : String(value)])
  );
}

function normalizeMessagingSystem(value) {
  const normalized = String(value ?? DEFAULT_MESSAGING_SYSTEM)
    .trim()
    .toLowerCase();
  if (!MESSAGING_SYSTEMS.includes(normalized)) {
    throw new TypeError('Producer event messaging system must be Kafka or MQTT.');
  }

  return normalized;
}

function normalizeMqttQos(value, messagingSystem) {
  if (messagingSystem !== 'mqtt') {
    return null;
  }

  const qos = value == null || value === '' ? 0 : Number(value);
  if (!Number.isInteger(qos) || qos < 0 || qos > 2) {
    throw new TypeError('MQTT producer event QoS must be 0, 1, or 2.');
  }

  return qos;
}

function normalizeMqttRetain(value, messagingSystem) {
  if (messagingSystem !== 'mqtt' || value == null) {
    return false;
  }
  if (typeof value !== 'boolean') {
    throw new TypeError('MQTT producer event retain flag must be a boolean.');
  }

  return value;
}

function normalizeSlot(slot) {
  const normalized = String(slot || '').toUpperCase();
  if (!PRODUCER_EVENT_SLOTS.includes(normalized)) {
    throw new TypeError('Producer event slot must be A, B, or C.');
  }

  return normalized;
}

function normalizeEventFields(event) {
  if (!event || typeof event !== 'object') {
    throw new TypeError('Producer event must be an object.');
  }

  const topic = typeof event.topic === 'string' ? event.topic.trim() : '';
  if (!topic) {
    throw new TypeError('Producer event topic is required.');
  }

  const messagingSystem = normalizeMessagingSystem(
    event.messagingSystem ?? event.system
  );
  const acks = Number(event.acks ?? -1);
  const result = cloneJson(event.result);

  return {
    id: String(event.id || eventId()),
    producedAt: String(event.producedAt || new Date().toISOString()),
    messagingSystem,
    brokers: normalizeBrokers(event.brokers ?? event.broker),
    topic,
    key: event.key == null ? '' : String(event.key),
    partition: event.partition == null ? '' : String(event.partition),
    headers: normalizeHeaders(event.headers),
    acks: Number.isFinite(acks) ? acks : -1,
    value: event.value == null ? '' : String(event.value),
    valueFormat: event.valueFormat === 'string' ? 'string' : 'json',
    qos: normalizeMqttQos(event.qos, messagingSystem),
    retain: normalizeMqttRetain(event.retain, messagingSystem),
    result: result === undefined ? null : result
  };
}

export function normalizeProducerEvent(event) {
  return {
    slot: normalizeSlot(event?.slot),
    ...normalizeEventFields(event)
  };
}

function eventScope(brokers, topic, messagingSystem = DEFAULT_MESSAGING_SYSTEM) {
  return JSON.stringify([
    normalizeMessagingSystem(messagingSystem),
    normalizeBrokers(brokers),
    String(topic || '').trim()
  ]);
}

function eventSlotKey(event) {
  return JSON.stringify([
    eventScope(event.brokers, event.topic, event.messagingSystem),
    event.slot
  ]);
}

function normalizedHistory(history) {
  if (!Array.isArray(history)) {
    return [];
  }

  const seenSlots = new Set();

  return history.flatMap((event) => {
    try {
      const normalized = normalizeProducerEvent(event);
      const key = eventSlotKey(normalized);
      if (seenSlots.has(key)) {
        return [];
      }

      seenSlots.add(key);
      return [normalized];
    } catch {
      return [];
    }
  });
}

function legacyTimestamp(event) {
  const timestamp = Date.parse(event.producedAt);
  return Number.isNaN(timestamp) ? Number.MAX_SAFE_INTEGER : timestamp;
}

function migrateLegacyHistory(history) {
  if (!Array.isArray(history)) {
    return {
      events: [],
      invalidCount: 0
    };
  }

  const groups = new Map();
  let invalidCount = 0;

  history.forEach((event, index) => {
    try {
      if (
        typeof event?.producedAt !== 'string'
        || Number.isNaN(Date.parse(event.producedAt))
      ) {
        throw new TypeError('Legacy producer event timestamp is invalid.');
      }

      const normalized = normalizeEventFields(event);
      if (!event.id) {
        normalized.id = `legacy-${index}-${normalized.producedAt}`;
      }
      assertCurrentEvent({
        ...normalized,
        slot: 'A'
      });
      const scope = eventScope(
        normalized.brokers,
        normalized.topic,
        normalized.messagingSystem
      );
      const entries = groups.get(scope) || [];
      entries.push({
        event: normalized,
        index,
        timestamp: legacyTimestamp(normalized)
      });
      groups.set(scope, entries);
    } catch {
      invalidCount += 1;
    }
  });

  return {
    events: [...groups.values()].flatMap((entries) => entries
      .sort((left, right) => {
        if (left.timestamp !== right.timestamp) {
          return left.timestamp - right.timestamp;
        }

        return right.index - left.index;
      })
      .slice(0, PRODUCER_EVENT_SLOTS.length)
      .map((entry, index) => normalizeProducerEvent({
        ...entry.event,
        slot: PRODUCER_EVENT_SLOTS[index]
      }))),
    invalidCount
  };
}

export function producerSlotsFor(
  history,
  brokers,
  topic,
  messagingSystem = DEFAULT_MESSAGING_SYSTEM
) {
  const scope = eventScope(brokers, topic, messagingSystem);
  const events = normalizedHistory(history)
    .filter((event) => eventScope(
      event.brokers,
      event.topic,
      event.messagingSystem
    ) === scope);

  return PRODUCER_EVENT_SLOTS.map((slot) => ({
    slot,
    event: events.find((event) => event.slot === slot) || null
  }));
}

export function nextAvailableProducerSlot(
  history,
  brokers,
  topic,
  messagingSystem = DEFAULT_MESSAGING_SYSTEM
) {
  return producerSlotsFor(history, brokers, topic, messagingSystem)
    .find(({ event }) => !event)?.slot || null;
}

export function upsertProducerEventSlot(history, event, slot) {
  const normalized = normalizeProducerEvent({
    ...event,
    slot
  });
  const current = normalizedHistory(history);
  const targetKey = eventSlotKey(normalized);
  const targetIndex = current.findIndex((item) => eventSlotKey(item) === targetKey);

  if (targetIndex === -1) {
    return [...current, normalized];
  }

  return current.map((item, index) => index === targetIndex ? normalized : item);
}

export function clearProducerEventsFor(
  history,
  brokers,
  topic,
  messagingSystem = DEFAULT_MESSAGING_SYSTEM
) {
  const scope = eventScope(brokers, topic, messagingSystem);
  return normalizedHistory(history)
    .filter((event) => eventScope(
      event.brokers,
      event.topic,
      event.messagingSystem
    ) !== scope);
}

function parseStoredEvents(raw) {
  const payload = JSON.parse(raw);
  const events = Array.isArray(payload) ? payload : payload?.events;
  if (!Array.isArray(events)) {
    throw new TypeError('Stored producer events must be an array.');
  }

  return events;
}

function isPlainObject(value) {
  return Boolean(value)
    && typeof value === 'object'
    && !Array.isArray(value);
}

function assertCurrentEvent(event) {
  if (!isPlainObject(event)) {
    throw new TypeError('Stored producer slot must be an object.');
  }

  if (!PRODUCER_EVENT_SLOTS.includes(event.slot)) {
    throw new TypeError('Stored producer slot identity is invalid.');
  }
  if (typeof event.id !== 'string' || !event.id) {
    throw new TypeError('Stored producer slot id is invalid.');
  }
  if (
    typeof event.producedAt !== 'string'
    || !event.producedAt
    || Number.isNaN(Date.parse(event.producedAt))
  ) {
    throw new TypeError('Stored producer slot timestamp is invalid.');
  }
  const messagingSystem = normalizeMessagingSystem(
    event.messagingSystem ?? event.system
  );
  if (
    Object.hasOwn(event, 'messagingSystem')
    && event.messagingSystem !== messagingSystem
  ) {
    throw new TypeError('Stored producer slot messaging system is invalid.');
  }
  if (
    Object.hasOwn(event, 'system')
    && normalizeMessagingSystem(event.system) !== messagingSystem
  ) {
    throw new TypeError('Stored producer slot messaging system aliases conflict.');
  }
  if (
    typeof event.brokers !== 'string'
    || !event.brokers
    || normalizeBrokers(event.brokers) !== event.brokers
  ) {
    throw new TypeError('Stored producer slot brokers are invalid.');
  }
  if (typeof event.topic !== 'string' || !event.topic || event.topic.trim() !== event.topic) {
    throw new TypeError('Stored producer slot topic is invalid.');
  }
  if (typeof event.key !== 'string' || typeof event.partition !== 'string') {
    throw new TypeError('Stored producer slot key or partition is invalid.');
  }
  if (
    !isPlainObject(event.headers)
    || Object.entries(event.headers).some(([key, value]) => (
      !key
      || key.trim() !== key
      || typeof value !== 'string'
    ))
  ) {
    throw new TypeError('Stored producer slot headers are invalid.');
  }
  if (typeof event.acks !== 'number' || !Number.isFinite(event.acks)) {
    throw new TypeError('Stored producer slot acknowledgements are invalid.');
  }
  if (typeof event.value !== 'string' || !['json', 'string'].includes(event.valueFormat)) {
    throw new TypeError('Stored producer slot body or format is invalid.');
  }
  if (
    Object.hasOwn(event, 'qos')
    && event.qos !== normalizeMqttQos(event.qos, messagingSystem)
  ) {
    throw new TypeError('Stored MQTT producer slot QoS is invalid.');
  }
  if (
    Object.hasOwn(event, 'retain')
    && event.retain !== normalizeMqttRetain(event.retain, messagingSystem)
  ) {
    throw new TypeError('Stored MQTT producer slot retain flag is invalid.');
  }
  if (!Object.hasOwn(event, 'result')) {
    throw new TypeError('Stored producer slot delivery result is missing.');
  }
}

function parseCurrentHistory(raw) {
  const payload = JSON.parse(raw);
  if (!isPlainObject(payload) || payload.version !== STORAGE_VERSION || !Array.isArray(payload.events)) {
    throw new TypeError('Stored producer slot payload version or shape is invalid.');
  }

  const storedEvents = payload.events;
  storedEvents.forEach(assertCurrentEvent);
  const events = normalizedHistory(storedEvents);
  if (events.length !== storedEvents.length) {
    throw new TypeError('Stored producer slots contain malformed or duplicate events.');
  }

  return events;
}

export function loadProducerHistoryState(
  storage = defaultStorage(),
  { persistMigration = true } = {}
) {
  if (!storage) {
    return {
      events: [],
      needsMigration: false,
      safeToWrite: false,
      warning: 'Browser storage is unavailable. Producer slot changes will last only until this page is reloaded.'
    };
  }

  try {
    const current = storage.getItem(STORAGE_KEY);
    if (current) {
      try {
        return {
          events: parseCurrentHistory(current),
          needsMigration: false,
          safeToWrite: true,
          warning: ''
        };
      } catch {
        // A valid legacy payload can recover a corrupt or incompatible v2 value.
      }
    }

    const legacy = storage.getItem(LEGACY_STORAGE_KEY);
    if (!legacy) {
      if (current) {
        return {
          events: [],
          needsMigration: false,
          safeToWrite: false,
          warning: 'Saved producer slots are invalid and no recoverable legacy history was found.'
        };
      }

      return {
        events: [],
        needsMigration: false,
        safeToWrite: true,
        warning: ''
      };
    }

    const legacyEvents = parseStoredEvents(legacy);
    const migration = migrateLegacyHistory(legacyEvents);
    if (legacyEvents.length && !migration.events.length) {
      return {
        events: [],
        needsMigration: false,
        safeToWrite: false,
        warning: 'Legacy producer history is invalid and could not be migrated safely.'
      };
    }

    const persisted = persistMigration
      ? storeProducerHistory(migration.events, storage)
      : false;
    const migrationWarning = migration.invalidCount
      ? `${migration.invalidCount} invalid legacy producer ${migration.invalidCount === 1 ? 'event was' : 'events were'} skipped during migration.`
      : '';
    const persistenceWarning = persistMigration && !persisted
      ? 'Legacy producer events were loaded for this page but could not be migrated in browser storage.'
      : '';
    return {
      events: migration.events,
      needsMigration: !persisted,
      safeToWrite: true,
      warning: [migrationWarning, persistenceWarning].filter(Boolean).join(' ')
    };
  } catch {
    return {
      events: [],
      needsMigration: false,
      safeToWrite: false,
      warning: 'Saved producer slots could not be read from browser storage.'
    };
  }
}

export function loadProducerHistory(storage = defaultStorage()) {
  return loadProducerHistoryState(storage).events;
}

export function storeProducerHistory(history, storage = defaultStorage()) {
  if (!storage) {
    return false;
  }

  try {
    storage.setItem(STORAGE_KEY, JSON.stringify({
      version: STORAGE_VERSION,
      events: normalizedHistory(history)
    }));
    return true;
  } catch {
    return false;
  }
}
