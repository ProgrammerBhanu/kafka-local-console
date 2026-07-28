import {
  PRODUCER_EVENT_SLOTS,
  clearProducerEventsFor,
  isProducerHistoryStorageKey,
  loadProducerHistoryState,
  nextAvailableProducerSlot,
  normalizeProducerEvent,
  producerSlotsFor,
  storeProducerHistory,
  upsertProducerEventSlot
} from './producer-history.js';

const PRODUCER_HISTORY_LOCK = 'kafka-local-console.producer-events.v2';

function readProducerHistoryState() {
  return loadProducerHistoryState(undefined, {
    persistMigration: false
  });
}

const initialProducerHistory = readProducerHistoryState();

const state = {
  brokers: 'localhost:9092',
  topics: [],
  selectedTopic: '',
  producerHistory: initialProducerHistory.events,
  pendingProducerEvents: [],
  producerSlotNotice: '',
  producerStorageNotice: initialProducerHistory.warning,
  selectedProducerSlot: null,
  messages: [],
  selectedMessageId: null,
  consumer: null
};

const els = {
  activityLog: document.querySelector('#activityLog'),
  addHeader: document.querySelector('#addHeader'),
  acks: document.querySelector('#acks'),
  autoScroll: document.querySelector('#autoScroll'),
  brokers: document.querySelector('#brokers'),
  checkOffsets: document.querySelector('#checkOffsets'),
  clearActivity: document.querySelector('#clearActivity'),
  clearMessages: document.querySelector('#clearMessages'),
  clearProducerHistory: document.querySelector('#clearProducerHistory'),
  connectionBadge: document.querySelector('#connectionBadge'),
  connectionForm: document.querySelector('#connectionForm'),
  consumerTopic: document.querySelector('#consumerTopic'),
  createTopicForm: document.querySelector('#createTopicForm'),
  deleteTopic: document.querySelector('#deleteTopic'),
  fromBeginning: document.querySelector('#fromBeginning'),
  groupId: document.querySelector('#groupId'),
  headerRows: document.querySelector('#headerRows'),
  messageDetail: document.querySelector('#messageDetail'),
  messageFilter: document.querySelector('#messageFilter'),
  messageKey: document.querySelector('#messageKey'),
  messageStream: document.querySelector('#messageStream'),
  messageValue: document.querySelector('#messageValue'),
  newPartitions: document.querySelector('#newPartitions'),
  newProducerEvent: document.querySelector('#newProducerEvent'),
  newReplication: document.querySelector('#newReplication'),
  newTopic: document.querySelector('#newTopic'),
  partition: document.querySelector('#partition'),
  produceResult: document.querySelector('#produceResult'),
  producerForm: document.querySelector('#producerForm'),
  producerHistory: document.querySelector('#producerHistory'),
  producerHistoryStatus: document.querySelector('#producerHistoryStatus'),
  producerTopic: document.querySelector('#producerTopic'),
  refreshTopics: document.querySelector('#refreshTopics'),
  startConsumer: document.querySelector('#startConsumer'),
  stopConsumer: document.querySelector('#stopConsumer'),
  topicList: document.querySelector('#topicList'),
  topicOffsets: document.querySelector('#topicOffsets')
};

function nowLabel() {
  return new Date().toLocaleTimeString([], {
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit'
  });
}

function escapeHtml(value) {
  return String(value ?? '')
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&#039;');
}

function logActivity(text, tone = '') {
  const item = document.createElement('div');
  item.className = 'activity-item';
  item.innerHTML = `
    <span class="activity-time">${nowLabel()}</span>
    <span class="activity-text ${tone}">${escapeHtml(text)}</span>
  `;
  els.activityLog.prepend(item);
}

function setBadge(text, tone) {
  els.connectionBadge.textContent = text;
  els.connectionBadge.className = `status-badge ${tone}`;
}

function setResult(payload) {
  els.produceResult.textContent = typeof payload === 'string' ? payload : JSON.stringify(payload, null, 2);
}

async function api(path, options = {}) {
  const response = await fetch(path, {
    ...options,
    headers: {
      'Content-Type': 'application/json',
      ...(options.headers || {})
    }
  });
  const payload = await response.json();

  if (!response.ok || payload.ok === false) {
    throw new Error(payload.error || `Request failed with ${response.status}`);
  }

  return payload;
}

function brokerQuery() {
  return new URLSearchParams({ brokers: state.brokers }).toString();
}

function collectHeaders() {
  const headers = {};

  els.headerRows.querySelectorAll('.header-row').forEach((row) => {
    const key = row.querySelector('[data-header-key]')?.value.trim();
    const value = row.querySelector('[data-header-value]')?.value ?? '';

    if (key) {
      headers[key] = value;
    }
  });

  return headers;
}

function selectedFormat() {
  return document.querySelector('input[name="valueFormat"]:checked')?.value || 'json';
}

function currentMessageValue() {
  const raw = els.messageValue.value;

  if (selectedFormat() !== 'json') {
    return raw;
  }

  return JSON.stringify(JSON.parse(raw));
}

function prettyValue(value) {
  try {
    return JSON.stringify(JSON.parse(value), null, 2);
  } catch {
    return value;
  }
}

function messagePreview(value) {
  const pretty = prettyValue(value).replace(/\s+/g, ' ').trim();
  return pretty || '(empty)';
}

function producerSlotsForTopic(topic = els.producerTopic.value.trim()) {
  if (!topic) {
    return [];
  }

  return producerSlotsFor(state.producerHistory, state.brokers, topic);
}

function producerEventDetails(event) {
  return JSON.stringify({
    slot: event.slot,
    producedAt: event.producedAt,
    brokers: event.brokers,
    topic: event.topic,
    key: event.key,
    partition: event.partition || 'auto',
    headers: event.headers,
    body: event.value,
    valueFormat: event.valueFormat,
    acks: event.acks,
    deliveryResult: event.result
  }, null, 2);
}

function formatDateTime(timestamp) {
  const date = new Date(timestamp);
  if (Number.isNaN(date.getTime())) {
    return timestamp;
  }

  return date.toLocaleString([], {
    dateStyle: 'medium',
    timeStyle: 'medium'
  });
}

function renderProducerHistory() {
  const topic = els.producerTopic.value.trim();
  const slots = topic
    ? producerSlotsForTopic(topic)
    : PRODUCER_EVENT_SLOTS.map((slot) => ({ slot, event: null }));
  const populatedSlots = slots.filter(({ event }) => event);
  const notice = [state.producerStorageNotice, state.producerSlotNotice]
    .filter(Boolean)
    .join(' ');
  els.clearProducerHistory.disabled = !populatedSlots.length;
  els.newProducerEvent.disabled = !state.selectedProducerSlot;
  els.producerHistoryStatus.textContent = notice;
  els.producerHistoryStatus.hidden = !notice;

  const nextAvailableSlot = topic
    ? nextAvailableProducerSlot(state.producerHistory, state.brokers, topic)
    : null;

  els.producerHistory.innerHTML = slots.map(({ slot, event }) => {
    const selected = state.selectedProducerSlot === slot;
    if (!event) {
      let badge = '<span class="producer-slot-badge empty">Empty</span>';
      let emptyCopy = 'This slot becomes available after the earlier empty slots are filled.';

      if (!topic) {
        emptyCopy = 'Connect and select a topic to activate this slot.';
      } else if (state.selectedProducerSlot) {
        emptyCopy = 'Choose New / untracked before publishing if you want to fill an empty slot.';
      } else if (slot === nextAvailableSlot) {
        badge = '<span class="producer-slot-badge next">Next publish</span>';
        emptyCopy = 'The next successful unselected publish will save complete event details here.';
      }

      return `
        <article class="producer-history-card empty-slot" aria-label="Empty producer event slot ${slot}">
          <div class="producer-history-card-header">
            <strong>Slot ${slot}</strong>
            ${badge}
          </div>
          <p class="producer-slot-empty-copy">${emptyCopy}</p>
        </article>
      `;
    }

    return `
    <article class="producer-history-card ${selected ? 'selected' : ''}" aria-label="Saved producer event slot ${slot}">
      <div class="producer-history-card-header">
        <strong>Slot ${slot}</strong>
        ${selected ? '<span class="producer-slot-badge selected">Selected</span>' : ''}
        <time datetime="${escapeHtml(event.producedAt)}">${escapeHtml(formatDateTime(event.producedAt))}</time>
      </div>
      <dl class="producer-history-summary">
        <div>
          <dt>Topic</dt>
          <dd>${escapeHtml(event.topic)}</dd>
        </div>
        <div>
          <dt>Key</dt>
          <dd>${escapeHtml(event.key || '(no key)')}</dd>
        </div>
        <div>
          <dt>Partition</dt>
          <dd>${escapeHtml(event.partition || 'auto')}</dd>
        </div>
        <div>
          <dt>Headers</dt>
          <dd>${Object.keys(event.headers).length}</dd>
        </div>
      </dl>
      <p class="producer-history-preview">${escapeHtml(messagePreview(event.value))}</p>
      <details class="producer-history-details">
        <summary>View complete details for slot ${slot}</summary>
        <pre>${escapeHtml(producerEventDetails(event))}</pre>
      </details>
      <button class="secondary" type="button" data-load-producer-slot="${slot}">${selected ? `Reload slot ${slot}` : `Load slot ${slot} into producer`}</button>
    </article>
  `;
  }).join('');
}

function replaceHeaderRows(headers) {
  els.headerRows.innerHTML = '';
  const entries = Object.entries(headers || {});

  if (!entries.length) {
    addHeaderRow();
    return;
  }

  entries.forEach(([key, value]) => addHeaderRow(key, value));
}

function producerEventIdentity(event) {
  return JSON.stringify([event.brokers, event.topic, event.slot]);
}

function producerEventTime(event) {
  const timestamp = Date.parse(event.producedAt);
  return Number.isNaN(timestamp) ? 0 : timestamp;
}

function reconcilePendingProducerEvents(history) {
  let events = history;
  const pendingEvents = [];
  let conflictCount = 0;

  state.pendingProducerEvents.forEach((pendingEvent) => {
    const identity = producerEventIdentity(pendingEvent);
    const storedEvent = events.find((event) => producerEventIdentity(event) === identity);

    if (storedEvent?.id === pendingEvent.id) {
      return;
    }

    if (!storedEvent || producerEventTime(pendingEvent) > producerEventTime(storedEvent)) {
      events = upsertProducerEventSlot(events, pendingEvent, pendingEvent.slot);
      pendingEvents.push(pendingEvent);
      return;
    }

    conflictCount += 1;
  });

  return {
    events,
    pendingEvents,
    conflictCount
  };
}

function producerStorageWarning(baseWarning = '', conflictCount = 0) {
  const warnings = [baseWarning];

  if (conflictCount) {
    warnings.push(
      `${conflictCount} unsaved slot ${conflictCount === 1 ? 'change was' : 'changes were'} replaced by a newer saved revision from another tab.`
    );
  }

  if (state.pendingProducerEvents.length) {
    warnings.push(
      `${state.pendingProducerEvents.length} slot ${state.pendingProducerEvents.length === 1 ? 'change is' : 'changes are'} available only on this page until browser storage recovers.`
    );
  }

  return warnings.filter(Boolean).join(' ');
}

function migrationPersistenceWarning(latest, persisted) {
  return [
    latest.warning,
    latest.needsMigration && !persisted
      ? 'Legacy producer events could not be migrated in browser storage.'
      : ''
  ].filter(Boolean).join(' ');
}

function selectedProducerEvent(history = state.producerHistory) {
  if (!state.selectedProducerSlot) {
    return null;
  }

  return producerSlotsFor(
    history,
    state.brokers,
    els.producerTopic.value.trim()
  ).find(({ slot }) => slot === state.selectedProducerSlot)?.event || null;
}

async function withProducerHistoryLock(action) {
  const locks = globalThis.navigator?.locks;
  if (!locks?.request) {
    return action();
  }

  let actionStarted = false;
  try {
    return await locks.request(
      PRODUCER_HISTORY_LOCK,
      { mode: 'exclusive' },
      () => {
        actionStarted = true;
        return action();
      }
    );
  } catch (error) {
    if (actionStarted) {
      throw error;
    }

    return action();
  }
}

function restoreProducerEvent(slot) {
  const savedEvent = producerSlotsForTopic()
    .find((entry) => entry.slot === slot)?.event;
  if (!savedEvent) {
    logActivity(`Producer event slot ${slot} is empty or no longer available.`, 'bad');
    renderProducerHistory();
    return;
  }

  syncTopicInputs(savedEvent.topic);
  state.selectedProducerSlot = slot;
  state.producerSlotNotice = '';
  els.messageKey.value = savedEvent.key;
  els.partition.value = savedEvent.partition;
  els.acks.value = String(savedEvent.acks);
  els.messageValue.value = savedEvent.valueFormat === 'json'
    ? prettyValue(savedEvent.value)
    : savedEvent.value;

  const format = document.querySelector(`input[name="valueFormat"][value="${savedEvent.valueFormat}"]`);
  if (format) {
    format.checked = true;
  }

  replaceHeaderRows(savedEvent.headers);
  renderProducerHistory();
  setResult(`Loaded slot ${slot} from ${formatDateTime(savedEvent.producedAt)}.`);
  logActivity(`Loaded producer slot ${slot} for ${savedEvent.topic}.`, 'good');
}

async function saveProducerEvent(
  event,
  selectedSlot = null,
  selectedEventId = null
) {
  return withProducerHistoryLock(() => {
    const latest = readProducerHistoryState();
    const showingEventScope = state.brokers === event.brokers
      && els.producerTopic.value.trim() === event.topic;
    const reconciliation = latest.safeToWrite
      ? reconcilePendingProducerEvents(latest.events)
      : {
          events: state.producerHistory,
          pendingEvents: state.pendingProducerEvents,
          conflictCount: 0
        };
    state.pendingProducerEvents = reconciliation.pendingEvents;

    const baseHistory = reconciliation.events;

    if (selectedSlot) {
      const currentSelectedEvent = producerSlotsFor(
        baseHistory,
        event.brokers,
        event.topic
      ).find(({ slot }) => slot === selectedSlot)?.event;

      if (!currentSelectedEvent || currentSelectedEvent.id !== selectedEventId) {
        let persistedReconciliation = false;
        if (
          latest.safeToWrite
          && (state.pendingProducerEvents.length || latest.needsMigration)
        ) {
          persistedReconciliation = storeProducerHistory(baseHistory);
          if (persistedReconciliation) {
            state.pendingProducerEvents = [];
          }
        }

        state.producerHistory = baseHistory;
        state.producerStorageNotice = producerStorageWarning(
          migrationPersistenceWarning(latest, persistedReconciliation),
          reconciliation.conflictCount
        );
        if (showingEventScope) {
          state.selectedProducerSlot = null;
          state.producerSlotNotice = `Event published, but slot ${selectedSlot} changed in another tab and was not overwritten. Load the slot again before updating it.`;
        }
        renderProducerHistory();
        logActivity(`Event published, but changed slot ${selectedSlot} was not overwritten.`, 'warn');
        return false;
      }
    }

    const slot = selectedSlot
      || nextAvailableProducerSlot(baseHistory, event.brokers, event.topic);

    if (!slot) {
      let persistedReconciliation = false;
      if (
        latest.safeToWrite
        && (state.pendingProducerEvents.length || latest.needsMigration)
      ) {
        persistedReconciliation = storeProducerHistory(baseHistory);
        if (persistedReconciliation) {
          state.pendingProducerEvents = [];
        }
      }

      state.producerHistory = baseHistory;
      state.producerStorageNotice = producerStorageWarning(
        migrationPersistenceWarning(latest, persistedReconciliation),
        reconciliation.conflictCount
      );
      if (showingEventScope) {
        state.producerSlotNotice = 'Event published. Slots A, B, and C are full, so saved details were not changed. Select a slot to update it.';
      }
      renderProducerHistory();

      if (latest.safeToWrite && state.pendingProducerEvents.length) {
        logActivity('Event produced, but pending producer slot changes still could not be persisted.', 'warn');
      }

      return null;
    }

    const savedEvent = normalizeProducerEvent({
      ...event,
      slot
    });
    const nextHistory = upsertProducerEventSlot(baseHistory, savedEvent, slot);

    if (!latest.safeToWrite) {
      state.producerHistory = nextHistory;
      state.pendingProducerEvents = upsertProducerEventSlot(
        state.pendingProducerEvents,
        savedEvent,
        slot
      );
      state.producerStorageNotice = producerStorageWarning(
        latest.warning,
        reconciliation.conflictCount
      );
      if (showingEventScope) {
        state.producerSlotNotice = '';
      }
      renderProducerHistory();
      logActivity(`Event produced, but slot ${slot} could not be reconciled with browser storage.`, 'warn');
      return slot;
    }

    const persisted = storeProducerHistory(nextHistory);
    state.producerHistory = nextHistory;
    state.pendingProducerEvents = persisted
      ? []
      : upsertProducerEventSlot(state.pendingProducerEvents, savedEvent, slot);
    state.producerStorageNotice = producerStorageWarning(
      persisted ? latest.warning : 'Browser storage is unavailable.',
      reconciliation.conflictCount
    );
    if (showingEventScope) {
      state.producerSlotNotice = '';
    }
    renderProducerHistory();

    if (!persisted) {
      logActivity(`Event produced, but slot ${slot} could not be persisted in browser storage.`, 'warn');
    }

    return slot;
  });
}

async function clearSelectedProducerHistory() {
  const topic = els.producerTopic.value.trim();
  const brokers = state.brokers;
  const populatedSlots = producerSlotsForTopic(topic).filter(({ event }) => event);
  if (!populatedSlots.length) {
    return;
  }

  if (!window.confirm(`Clear all saved producer slots for "${topic}"?`)) {
    return;
  }

  await withProducerHistoryLock(() => {
    const latest = readProducerHistoryState();
    if (!latest.safeToWrite) {
      state.producerStorageNotice = producerStorageWarning(latest.warning);
      renderProducerHistory();
      logActivity(`Could not reconcile saved producer slots before clearing ${topic}.`, 'bad');
      return;
    }

    const reconciliation = reconcilePendingProducerEvents(latest.events);
    state.pendingProducerEvents = reconciliation.pendingEvents;
    const nextHistory = clearProducerEventsFor(reconciliation.events, brokers, topic);
    const persisted = storeProducerHistory(nextHistory);

    if (!persisted) {
      state.producerHistory = reconciliation.events;
      state.producerStorageNotice = producerStorageWarning(
        'Browser storage is unavailable, so the producer slots could not be cleared.',
        reconciliation.conflictCount
      );
      renderProducerHistory();
      logActivity(`Could not clear saved producer slots for ${topic}.`, 'bad');
      return;
    }

    state.producerHistory = nextHistory;
    state.pendingProducerEvents = [];
    if (state.brokers === brokers && els.producerTopic.value.trim() === topic) {
      state.selectedProducerSlot = null;
      state.producerSlotNotice = '';
    }
    state.producerStorageNotice = producerStorageWarning(
      latest.warning,
      reconciliation.conflictCount
    );
    renderProducerHistory();
    logActivity(`Cleared producer slots A, B, and C for ${topic}.`, 'warn');
  });
}

async function syncProducerHistoryFromStorage(event) {
  try {
    if (event.storageArea && event.storageArea !== window.localStorage) {
      return;
    }
  } catch {
    return;
  }

  if (!isProducerHistoryStorageKey(event.key)) {
    return;
  }

  await withProducerHistoryLock(() => {
    const selectedSlot = state.selectedProducerSlot;
    const previouslySelectedEvent = selectedProducerEvent();
    const latest = readProducerHistoryState();
    if (latest.safeToWrite) {
      const reconciliation = reconcilePendingProducerEvents(latest.events);
      state.pendingProducerEvents = reconciliation.pendingEvents;

      let persistedReconciliation = false;
      if (state.pendingProducerEvents.length || latest.needsMigration) {
        persistedReconciliation = storeProducerHistory(reconciliation.events);
        if (persistedReconciliation) {
          state.pendingProducerEvents = [];
        }
      }

      state.producerHistory = reconciliation.events;
      state.producerStorageNotice = producerStorageWarning(
        migrationPersistenceWarning(latest, persistedReconciliation),
        reconciliation.conflictCount
      );
      state.producerSlotNotice = '';

      const nextSelectedEvent = selectedProducerEvent(reconciliation.events);
      if (
        selectedSlot
        && (
          !previouslySelectedEvent
          || !nextSelectedEvent
          || previouslySelectedEvent.id !== nextSelectedEvent.id
        )
      ) {
        state.selectedProducerSlot = null;
        state.producerSlotNotice = `Saved slot ${selectedSlot} changed in another tab. Its selection was cleared; your producer form was left unchanged.`;
        logActivity(`Producer slot ${selectedSlot} changed in another tab; selection cleared.`, 'warn');
      }
    } else {
      state.producerStorageNotice = producerStorageWarning(latest.warning);
    }
    renderProducerHistory();
  });
}

function startNewProducerEvent() {
  const previousSlot = state.selectedProducerSlot;
  state.selectedProducerSlot = null;
  state.producerSlotNotice = '';
  renderProducerHistory();

  if (previousSlot) {
    setResult(`Slot ${previousSlot} deselected. The next successful publish will use the first empty slot, if available.`);
    logActivity(`Deselected producer slot ${previousSlot}.`, 'good');
  }
}

function syncTopicInputs(topic) {
  if (state.selectedTopic !== topic) {
    state.selectedProducerSlot = null;
    state.producerSlotNotice = '';
  }

  state.selectedTopic = topic;
  if ([...els.producerTopic.options].some((option) => option.value === topic)) {
    els.producerTopic.value = topic;
  }
  if ([...els.consumerTopic.options].some((option) => option.value === topic)) {
    els.consumerTopic.value = topic;
  }
  els.deleteTopic.disabled = !topic;

  document.querySelectorAll('.topic-row').forEach((row) => {
    row.classList.toggle('active', row.dataset.topic === topic);
  });

  renderProducerHistory();
}

function renderTopicOptions() {
  const options = state.topics.length
    ? state.topics.map((topic) => `<option value="${escapeHtml(topic.name)}">${escapeHtml(topic.name)}</option>`).join('')
    : '<option value="">No topics available</option>';

  els.producerTopic.innerHTML = options;
  els.consumerTopic.innerHTML = options;
}

function renderTopics() {
  renderTopicOptions();

  if (!state.topics.length) {
    els.topicList.innerHTML = '<div class="empty-state">No topics</div>';
    state.selectedTopic = '';
    state.selectedProducerSlot = null;
    state.producerSlotNotice = '';
    els.deleteTopic.disabled = true;
    renderProducerHistory();
    return;
  }

  els.topicList.innerHTML = state.topics.map((topic) => `
    <button class="topic-row ${topic.name === state.selectedTopic ? 'active' : ''}" type="button" data-topic="${escapeHtml(topic.name)}">
      <span class="topic-name">${escapeHtml(topic.name)}</span>
      <span class="topic-meta">${topic.partitions}p / ${topic.replicas || 1}r</span>
    </button>
  `).join('');

  document.querySelectorAll('.topic-row').forEach((button) => {
    button.addEventListener('click', () => syncTopicInputs(button.dataset.topic));
  });
}

async function refreshTopics() {
  const payload = await api(`/api/topics?${brokerQuery()}`);
  state.topics = payload.topics;
  renderTopics();

  if (state.topics.length) {
    const topic = state.topics.some((item) => item.name === state.selectedTopic)
      ? state.selectedTopic
      : state.topics[0].name;
    syncTopicInputs(topic);
  }

  logActivity(`Loaded ${state.topics.length} topics from ${state.brokers}.`, 'good');
}

async function connect(event) {
  event?.preventDefault();
  const brokers = els.brokers.value.trim() || 'localhost:9092';
  if (state.brokers !== brokers) {
    state.selectedProducerSlot = null;
    state.producerSlotNotice = '';
  }
  state.brokers = brokers;
  renderProducerHistory();
  setBadge('Connecting', 'warn');

  try {
    const payload = await api(`/api/health?${brokerQuery()}`);
    setBadge(`${payload.brokerCount} broker connected`, 'good');
    logActivity(`Connected to ${payload.brokers.join(', ')}.`, 'good');
    await refreshTopics();
  } catch (error) {
    setBadge('Connection failed', 'bad');
    logActivity(error.message, 'bad');
  }
}

async function createTopic(event) {
  event.preventDefault();

  try {
    const topic = els.newTopic.value.trim();
    const payload = await api('/api/topics', {
      method: 'POST',
      body: JSON.stringify({
        brokers: state.brokers,
        topic,
        partitions: Number(els.newPartitions.value || 1),
        replicationFactor: Number(els.newReplication.value || 1)
      })
    });

    logActivity(payload.created ? `Created topic ${topic}.` : `Topic ${topic} already exists.`, 'good');
    els.newTopic.value = '';
    await refreshTopics();
    syncTopicInputs(topic);
  } catch (error) {
    logActivity(error.message, 'bad');
  }
}

async function deleteSelectedTopic() {
  const topic = state.selectedTopic || els.producerTopic.value || els.consumerTopic.value;

  if (!topic) {
    logActivity('Select a topic to delete.', 'bad');
    return;
  }

  const confirmed = window.confirm(`Delete topic "${topic}"? This removes the topic and its retained messages.`);
  if (!confirmed) {
    return;
  }

  try {
    if (state.consumer && els.consumerTopic.value === topic) {
      stopConsumer(false);
    }

    await api('/api/topics', {
      method: 'DELETE',
      body: JSON.stringify({
        brokers: state.brokers,
        topic
      })
    });

    clearMessages();
    state.selectedTopic = '';
    state.selectedProducerSlot = null;
    state.producerSlotNotice = '';
    els.producerTopic.value = '';
    els.consumerTopic.value = '';
    els.topicOffsets.textContent = '';
    renderProducerHistory();
    logActivity(`Deleted topic ${topic}.`, 'warn');
    await refreshTopics();
  } catch (error) {
    logActivity(error.message, 'bad');
  }
}

async function produce(event) {
  event.preventDefault();

  try {
    const topic = els.producerTopic.value.trim();
    const value = currentMessageValue();
    const selectedEntry = state.selectedProducerSlot
      ? producerSlotsForTopic(topic)
        .find(({ slot, event }) => slot === state.selectedProducerSlot && event)
      : null;
    const selectedSlot = selectedEntry?.slot || null;
    const selectedEventId = selectedEntry?.event.id || null;
    if (!selectedSlot) {
      state.selectedProducerSlot = null;
    }

    const producerEvent = {
      producedAt: new Date().toISOString(),
      brokers: state.brokers,
      topic,
      key: els.messageKey.value,
      partition: els.partition.value,
      headers: collectHeaders(),
      acks: Number(els.acks.value),
      value,
      valueFormat: selectedFormat()
    };
    const payload = await api('/api/produce', {
      method: 'POST',
      body: JSON.stringify({
        brokers: producerEvent.brokers,
        topic: producerEvent.topic,
        key: producerEvent.key,
        partition: producerEvent.partition,
        headers: producerEvent.headers,
        acks: producerEvent.acks,
        value: producerEvent.value
      })
    });

    const slot = await saveProducerEvent({
      ...producerEvent,
      result: payload.result
    }, selectedSlot, selectedEventId);

    if (slot) {
      logActivity(
        selectedSlot
          ? `Produced message and updated slot ${slot} for ${topic}.`
          : `Produced message and saved it in slot ${slot} for ${topic}.`,
        'good'
      );
    } else if (slot === null) {
      logActivity(`Produced message to ${topic} without changing saved producer slots.`, 'good');
    }

    setResult(payload);
  } catch (error) {
    setResult(error.message);
    logActivity(error.message, 'bad');
  }
}

function headerRowTemplate(key = '', value = '') {
  return `
    <div class="header-row">
      <input data-header-key autocomplete="off" placeholder="key" value="${escapeHtml(key)}" aria-label="Header key">
      <input data-header-value autocomplete="off" placeholder="value" value="${escapeHtml(value)}" aria-label="Header value">
      <button class="icon-button danger-ghost" type="button" data-remove-header aria-label="Remove header">x</button>
    </div>
  `;
}

function addHeaderRow(key = '', value = '') {
  els.headerRows.insertAdjacentHTML('beforeend', headerRowTemplate(key, value));
  syncHeaderRemoveButtons();
}

function syncHeaderRemoveButtons() {
  const rows = els.headerRows.querySelectorAll('.header-row');
  rows.forEach((row) => {
    const button = row.querySelector('[data-remove-header]');
    button.disabled = rows.length === 1;
  });
}

function messageId(message) {
  return `${message.topic}:${message.partition}:${message.offset}`;
}

function renderMessages() {
  const filter = els.messageFilter.value.trim().toLowerCase();
  const messages = filter
    ? state.messages.filter((message) => JSON.stringify(message).toLowerCase().includes(filter))
    : state.messages;

  if (!messages.length) {
    els.messageStream.innerHTML = '<div class="empty-state">No messages</div>';
    return;
  }

  els.messageStream.innerHTML = messages.map((message) => {
    const id = messageId(message);
    return `
      <button class="message-row ${id === state.selectedMessageId ? 'active' : ''}" type="button" data-id="${escapeHtml(id)}">
        <span class="message-offset">#${escapeHtml(message.offset)}</span>
        <span class="message-key">${escapeHtml(message.key || '(no key)')}</span>
        <span class="message-value">${escapeHtml(messagePreview(message.value))}</span>
        <span class="message-time">${escapeHtml(formatTime(message.timestamp))}</span>
      </button>
    `;
  }).join('');

  document.querySelectorAll('.message-row').forEach((row) => {
    row.addEventListener('click', () => selectMessage(row.dataset.id));
  });

  if (els.autoScroll.checked) {
    els.messageStream.scrollTop = els.messageStream.scrollHeight;
  }
}

function selectMessage(id) {
  const message = state.messages.find((item) => messageId(item) === id);
  state.selectedMessageId = id;
  els.messageDetail.textContent = JSON.stringify({
    ...message,
    value: prettyValue(message?.value || '')
  }, null, 2);
  renderMessages();
}

function formatTime(timestamp) {
  const date = timestamp ? new Date(Number(timestamp)) : new Date();
  if (Number.isNaN(date.getTime())) {
    return '';
  }

  return date.toLocaleTimeString([], {
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit'
  });
}

function replayGroupId(baseGroupId) {
  const cleanBase = baseGroupId.trim() || 'kafka-local-console';
  return `${cleanBase.replace(/-replay-\d+$/, '')}-replay-${Date.now()}`;
}

async function checkConsumerTopic() {
  const topic = els.consumerTopic.value.trim();
  if (!topic) {
    logActivity('Consumer topic is required.', 'bad');
    return;
  }

  try {
    const params = new URLSearchParams({
      brokers: state.brokers,
      topic
    });
    const payload = await api(`/api/topic-offsets?${params.toString()}`);
    const partitions = payload.partitions
      .map((partition) => `p${partition.partition}: ${partition.low}-${partition.high}`)
      .join(', ');

    els.topicOffsets.textContent = `${payload.topic}: ${payload.totalMessages} retained messages (${partitions})`;
    logActivity(`Topic ${payload.topic} has ${payload.totalMessages} retained messages.`, 'good');
  } catch (error) {
    els.topicOffsets.textContent = error.message;
    logActivity(error.message, 'bad');
  }
}

function startConsumer() {
  const topic = els.consumerTopic.value.trim();
  if (!topic) {
    logActivity('Consumer topic is required.', 'bad');
    return;
  }

  stopConsumer();
  syncTopicInputs(topic);

  const groupId = els.fromBeginning.checked
    ? replayGroupId(els.groupId.value)
    : (els.groupId.value.trim() || `kafka-local-console-${Date.now()}`);

  els.groupId.value = groupId;

  const params = new URLSearchParams({
    brokers: state.brokers,
    topic,
    groupId,
    fromBeginning: els.fromBeginning.checked ? 'true' : 'false'
  });

  state.consumer = new EventSource(`/api/consume?${params.toString()}`);
  els.startConsumer.disabled = true;
  els.stopConsumer.disabled = false;

  state.consumer.addEventListener('ready', (event) => {
    const payload = JSON.parse(event.data);
    logActivity(`Consumer started for ${payload.topic} as ${payload.groupId}.`, 'good');
  });

  state.consumer.addEventListener('message', (event) => {
    const message = JSON.parse(event.data);
    state.messages.push(message);
    state.messages = state.messages.slice(-500);
    state.selectedMessageId = messageId(message);
    els.messageDetail.textContent = JSON.stringify({
      ...message,
      value: prettyValue(message.value)
    }, null, 2);
    renderMessages();
  });

  state.consumer.addEventListener('error', (event) => {
    if (event.data) {
      const payload = JSON.parse(event.data);
      logActivity(payload.error || 'Consumer error.', 'bad');
    }
    stopConsumer(false);
  });

  state.consumer.onerror = () => {
    logActivity('Consumer stream closed.', 'warn');
    stopConsumer(false);
  };
}

function stopConsumer(announce = true) {
  if (state.consumer) {
    state.consumer.close();
    state.consumer = null;
  }

  els.startConsumer.disabled = false;
  els.stopConsumer.disabled = true;

  if (announce) {
    logActivity('Consumer stopped.', 'warn');
  }
}

function switchTab(tabName) {
  document.querySelectorAll('.tab').forEach((tab) => {
    tab.classList.toggle('active', tab.dataset.tab === tabName);
  });

  document.querySelectorAll('.tab-panel').forEach((panel) => {
    panel.classList.toggle('active', panel.id === `${tabName}Panel`);
  });
}

function clearMessages() {
  state.messages = [];
  state.selectedMessageId = null;
  els.messageDetail.textContent = '{}';
  renderMessages();
}

function bindEvents() {
  window.addEventListener('storage', (event) => {
    syncProducerHistoryFromStorage(event).catch((error) => {
      logActivity(`Could not synchronize producer slots: ${error.message}`, 'warn');
    });
  });
  els.connectionForm.addEventListener('submit', connect);
  els.createTopicForm.addEventListener('submit', createTopic);
  els.deleteTopic.addEventListener('click', deleteSelectedTopic);
  els.producerForm.addEventListener('submit', produce);
  els.producerTopic.addEventListener('change', () => syncTopicInputs(els.producerTopic.value));
  els.newProducerEvent.addEventListener('click', startNewProducerEvent);
  els.clearProducerHistory.addEventListener('click', () => {
    clearSelectedProducerHistory().catch((error) => {
      logActivity(error.message, 'bad');
    });
  });
  els.producerHistory.addEventListener('click', (event) => {
    const button = event.target.closest('[data-load-producer-slot]');
    if (button) {
      restoreProducerEvent(button.dataset.loadProducerSlot);
    }
  });
  els.consumerTopic.addEventListener('change', () => syncTopicInputs(els.consumerTopic.value));
  els.refreshTopics.addEventListener('click', () => refreshTopics().catch((error) => logActivity(error.message, 'bad')));
  els.startConsumer.addEventListener('click', startConsumer);
  els.stopConsumer.addEventListener('click', () => stopConsumer());
  els.checkOffsets.addEventListener('click', checkConsumerTopic);
  els.addHeader.addEventListener('click', () => addHeaderRow());
  els.headerRows.addEventListener('click', (event) => {
    const button = event.target.closest('[data-remove-header]');
    if (!button) {
      return;
    }

    button.closest('.header-row')?.remove();
    syncHeaderRemoveButtons();
  });
  els.clearMessages.addEventListener('click', clearMessages);
  els.clearActivity.addEventListener('click', () => { els.activityLog.innerHTML = ''; });
  els.messageFilter.addEventListener('input', renderMessages);

  document.querySelectorAll('.tab').forEach((tab) => {
    tab.addEventListener('click', () => switchTab(tab.dataset.tab));
  });

  document.querySelectorAll('input[name="valueFormat"]').forEach((input) => {
    input.addEventListener('change', () => {
      if (selectedFormat() === 'json') {
        try {
          els.messageValue.value = prettyValue(els.messageValue.value);
        } catch {
          return;
        }
      }
    });
  });
}

function boot() {
  els.groupId.value = `kafka-local-console-${Date.now()}`;
  addHeaderRow('source', 'local-console');
  addHeaderRow('content-type', 'application/json');
  renderTopics();
  renderMessages();
  renderProducerHistory();
  bindEvents();
  if (initialProducerHistory.needsMigration) {
    syncProducerHistoryFromStorage({
      key: null,
      storageArea: null
    }).catch((error) => {
      logActivity(`Could not migrate legacy producer events: ${error.message}`, 'warn');
    });
  }
  logActivity('App ready.');
}

boot();
