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
import {
  MESSAGING_SYSTEM,
  activeConnection,
  clampQos,
  filterAndSortTopicData,
  formatTopicDataBody,
  messagingConfig,
  normalizeTopicDataMessage
} from './messaging-core.js';
import {
  DEFAULT_LAYOUT_STATE,
  LAYOUT_PANE_BOUNDS,
  LAYOUT_STORAGE_KEY,
  clampPaneWidth,
  parseLayoutState,
  serializeLayoutState
} from './layout-state.js';

const PRODUCER_HISTORY_LOCK = 'kafka-local-console.producer-events.v2';
const MQTT_RECENT_TOPICS_KEY = 'messaging-local-console.mqtt-recent-topics.v1';

function readProducerHistoryState() {
  return loadProducerHistoryState(undefined, {
    persistMigration: false
  });
}

const initialProducerHistory = readProducerHistoryState();

function loadRecentMqttTopics() {
  try {
    const topics = JSON.parse(localStorage.getItem(MQTT_RECENT_TOPICS_KEY) || '[]');
    return Array.isArray(topics)
      ? topics.map(String).map((topic) => topic.trim()).filter(Boolean).slice(0, 20)
      : [];
  } catch {
    return [];
  }
}

function loadLayoutState() {
  try {
    return parseLayoutState(localStorage.getItem(LAYOUT_STORAGE_KEY));
  } catch {
    return { ...DEFAULT_LAYOUT_STATE };
  }
}

const state = {
  messagingSystem: MESSAGING_SYSTEM.KAFKA,
  connections: {
    kafka: 'localhost:9092',
    mqtt: 'mqtt://localhost:1883'
  },
  connectionStatus: {
    kafka: null,
    mqtt: null
  },
  brokers: 'localhost:9092',
  topics: [],
  mqttTopics: loadRecentMqttTopics(),
  selectedTopic: '',
  producerHistory: initialProducerHistory.events,
  pendingProducerEvents: [],
  producerSlotNotice: '',
  producerStorageNotice: initialProducerHistory.warning,
  selectedProducerSlot: null,
  messages: [],
  selectedMessageId: null,
  consumer: null,
  dataMessages: [],
  selectedDataMessageId: null,
  dataMeta: null,
  dataRequestedLimit: 50,
  dataLoadSequence: 0,
  layout: loadLayoutState(),
  railCollapsed: false,
  publishFeedbackSequence: 0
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
  connectionEndpointHint: document.querySelector('#connectionEndpointHint'),
  connectionEndpointLabel: document.querySelector('#connectionEndpointLabel'),
  connectionForm: document.querySelector('#connectionForm'),
  connectButton: document.querySelector('#connectButton'),
  consumerDetailPanel: document.querySelector('#consumerDetailPanel'),
  consumerDetailResizer: document.querySelector('#consumerDetailResizer'),
  consumerTopic: document.querySelector('#consumerTopic'),
  createTopicForm: document.querySelector('#createTopicForm'),
  dataDetailHint: document.querySelector('#dataDetailHint'),
  dataDetailPanel: document.querySelector('#dataDetailPanel'),
  dataDetailResizer: document.querySelector('#dataDetailResizer'),
  dataHeaderCount: document.querySelector('#dataHeaderCount'),
  dataHeadersHeading: document.querySelector('#dataHeadersHeading'),
  deleteTopic: document.querySelector('#deleteTopic'),
  dataKafkaTopic: document.querySelector('#dataKafkaTopic'),
  dataLimit: document.querySelector('#dataLimit'),
  dataLoadedCount: document.querySelector('#dataLoadedCount'),
  dataMessageBody: document.querySelector('#dataMessageBody'),
  dataMessageContent: document.querySelector('#dataMessageContent'),
  dataMessageDetail: document.querySelector('#dataMessageDetail'),
  dataMessageEmpty: document.querySelector('#dataMessageEmpty'),
  dataMessageHeaders: document.querySelector('#dataMessageHeaders'),
  dataMessageMetadata: document.querySelector('#dataMessageMetadata'),
  dataMqttTopic: document.querySelector('#dataMqttTopic'),
  dataPartition: document.querySelector('#dataPartition'),
  dataRows: document.querySelector('#dataRows'),
  dataSearch: document.querySelector('#dataSearch'),
  dataSort: document.querySelector('#dataSort'),
  dataStatus: document.querySelector('#dataStatus'),
  fromBeginning: document.querySelector('#fromBeginning'),
  groupId: document.querySelector('#groupId'),
  headerRows: document.querySelector('#headerRows'),
  headersHeading: document.querySelector('#headersHeading'),
  messageDetail: document.querySelector('#messageDetail'),
  messageFilter: document.querySelector('#messageFilter'),
  messageKey: document.querySelector('#messageKey'),
  messageStream: document.querySelector('#messageStream'),
  messageValue: document.querySelector('#messageValue'),
  messagingSystemKafka: document.querySelector('#messagingSystemKafka'),
  messagingSystemMqtt: document.querySelector('#messagingSystemMqtt'),
  mqttCleanSession: document.querySelector('#mqttCleanSession'),
  mqttClientId: document.querySelector('#mqttClientId'),
  mqttConsumerQos: document.querySelector('#mqttConsumerQos'),
  mqttConsumerTopic: document.querySelector('#mqttConsumerTopic'),
  mqttProducerTopic: document.querySelector('#mqttProducerTopic'),
  mqttQos: document.querySelector('#mqttQos'),
  mqttRecentTopics: document.querySelector('#mqttRecentTopics'),
  mqttRetain: document.querySelector('#mqttRetain'),
  mqttTopicSuggestions: document.querySelector('#mqttTopicSuggestions'),
  newPartitions: document.querySelector('#newPartitions'),
  newProducerEvent: document.querySelector('#newProducerEvent'),
  newReplication: document.querySelector('#newReplication'),
  newTopic: document.querySelector('#newTopic'),
  partition: document.querySelector('#partition'),
  publishButton: document.querySelector('#publishButton'),
  publishButtonLabel: document.querySelector('#publishButtonLabel'),
  publishFeedback: document.querySelector('#publishFeedback'),
  produceResult: document.querySelector('#produceResult'),
  producerForm: document.querySelector('#producerForm'),
  producerHeading: document.querySelector('#producerHeading'),
  producerHistory: document.querySelector('#producerHistory'),
  producerHistoryDescription: document.querySelector('#producerHistoryDescription'),
  producerHistoryStatus: document.querySelector('#producerHistoryStatus'),
  producerTopic: document.querySelector('#producerTopic'),
  railResizer: document.querySelector('#railResizer'),
  refreshData: document.querySelector('#refreshData'),
  refreshTopics: document.querySelector('#refreshTopics'),
  startConsumer: document.querySelector('#startConsumer'),
  stopConsumer: document.querySelector('#stopConsumer'),
  toggleConsumerDetail: document.querySelector('#toggleConsumerDetail'),
  toggleDataDetail: document.querySelector('#toggleDataDetail'),
  toggleRail: document.querySelector('#toggleRail'),
  loadMoreData: document.querySelector('#loadMoreData'),
  topicList: document.querySelector('#topicList'),
  topicOffsets: document.querySelector('#topicOffsets'),
  workspace: document.querySelector('#workspace')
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

function basePublishLabel() {
  return isKafka() ? 'Produce' : 'Publish';
}

function resetPublishFeedback() {
  state.publishFeedbackSequence += 1;
  els.publishButton.disabled = false;
  els.publishButton.removeAttribute('aria-busy');
  els.publishButton.classList.remove('is-publishing', 'is-success', 'is-error');
  els.publishButtonLabel.textContent = basePublishLabel();
  els.publishFeedback.textContent = '';
}

function beginPublishFeedback() {
  const sequence = ++state.publishFeedbackSequence;
  els.publishButton.disabled = true;
  els.publishButton.setAttribute('aria-busy', 'true');
  els.publishButton.classList.remove('is-success', 'is-error');
  els.publishButton.classList.add('is-publishing');
  els.publishButtonLabel.textContent = isKafka() ? 'Producing…' : 'Publishing…';
  els.publishFeedback.textContent = 'Sending event…';
  return sequence;
}

function finishPublishFeedback(sequence, succeeded) {
  if (sequence !== state.publishFeedbackSequence) {
    return;
  }

  els.publishButton.disabled = false;
  els.publishButton.removeAttribute('aria-busy');
  els.publishButton.classList.remove('is-publishing');
  els.publishButton.classList.add(succeeded ? 'is-success' : 'is-error');
  els.publishButtonLabel.textContent = succeeded
    ? (isKafka() ? 'Produced ✓' : 'Published ✓')
    : 'Failed — retry';
  els.publishFeedback.textContent = succeeded
    ? 'Event sent successfully.'
    : 'Event was not sent. Review the result below.';

  setTimeout(() => {
    if (sequence === state.publishFeedbackSequence) {
      resetPublishFeedback();
    }
  }, succeeded ? 1600 : 2400);
}

function persistLayoutState() {
  try {
    localStorage.setItem(LAYOUT_STORAGE_KEY, serializeLayoutState(state.layout));
  } catch {
    // Layout preferences are optional and must never block messaging actions.
  }
}

function renderLayoutState() {
  const collapsed = state.layout.rightPaneCollapsed;
  const sidebarWidth = effectivePaneWidth('sidebar');
  els.workspace.style.setProperty('--sidebar-width', `${sidebarWidth}px`);
  els.workspace.classList.toggle('rail-collapsed', state.railCollapsed);
  const rightPaneWidth = effectivePaneWidth('rightPane');
  els.workspace.style.setProperty('--right-pane-width', `${rightPaneWidth}px`);
  els.toggleRail.textContent = state.railCollapsed ? 'Show sidebar' : 'Hide sidebar';
  els.toggleRail.setAttribute('aria-expanded', String(!state.railCollapsed));
  els.railResizer.setAttribute('aria-valuenow', String(sidebarWidth));
  els.railResizer.setAttribute('aria-valuemax', String(paneBoundsForViewport('sidebar').max));

  [els.consumerDetailPanel, els.dataDetailPanel].forEach((panel) => {
    panel.hidden = collapsed;
  });
  [els.consumerDetailResizer, els.dataDetailResizer].forEach((resizer) => {
    resizer.hidden = collapsed;
    resizer.setAttribute('aria-valuenow', String(rightPaneWidth));
    resizer.setAttribute('aria-valuemax', String(paneBoundsForViewport('rightPane').max));
  });
  [els.toggleConsumerDetail, els.toggleDataDetail].forEach((button) => {
    button.textContent = collapsed ? 'Show details' : 'Hide details';
    button.setAttribute('aria-expanded', String(!collapsed));
  });
  document.querySelector('.consumer-grid')?.classList.toggle('detail-collapsed', collapsed);
  document.querySelector('.data-view-grid')?.classList.toggle('detail-collapsed', collapsed);
}

function paneBoundsForViewport(kind) {
  const configured = kind === 'sidebar'
    ? LAYOUT_PANE_BOUNDS.sidebar
    : LAYOUT_PANE_BOUNDS.rightPane;
  const workspaceStyles = getComputedStyle(els.workspace);
  const workspaceInnerWidth = Math.max(
    0,
    els.workspace.clientWidth
      - Number.parseFloat(workspaceStyles.paddingLeft || 0)
      - Number.parseFloat(workspaceStyles.paddingRight || 0)
  );

  if (kind === 'sidebar') {
    const reservedWorkbenchWidth = 720;
    const gridChromeWidth = 24;
    return {
      ...configured,
      max: Math.max(
        configured.min,
        Math.min(configured.max, workspaceInnerWidth - reservedWorkbenchWidth - gridChromeWidth)
      )
    };
  }

  const workbenchWidth = document.querySelector('.workbench')?.clientWidth || workspaceInnerWidth;
  const reservedPrimaryPaneWidth = 420;
  const gridChromeWidth = 8;
  return {
    ...configured,
    max: Math.max(
      configured.min,
      Math.min(configured.max, workbenchWidth - reservedPrimaryPaneWidth - gridChromeWidth)
    )
  };
}

function effectivePaneWidth(kind) {
  const field = kind === 'sidebar' ? 'sidebarWidth' : 'rightPaneWidth';
  return clampPaneWidth(state.layout[field], paneBoundsForViewport(kind));
}

function setRightPaneCollapsed(collapsed, { persist = true } = {}) {
  state.layout = {
    ...state.layout,
    rightPaneCollapsed: Boolean(collapsed)
  };
  renderLayoutState();
  if (persist) {
    persistLayoutState();
  }
}

function resizePane(kind, width, { persist = false } = {}) {
  const bounds = paneBoundsForViewport(kind);
  const field = kind === 'sidebar' ? 'sidebarWidth' : 'rightPaneWidth';
  state.layout = {
    ...state.layout,
    [field]: clampPaneWidth(width, bounds)
  };
  renderLayoutState();
  if (persist) {
    persistLayoutState();
  }
}

function bindPaneResizer(resizer, kind) {
  resizer.addEventListener('pointerdown', (event) => {
    if (event.button !== 0) {
      return;
    }

    event.preventDefault();
    const startX = event.clientX;
    const startWidth = effectivePaneWidth(kind);
    resizer.classList.add('dragging');
    document.body.classList.add('resizing-pane');
    resizer.setPointerCapture?.(event.pointerId);

    const move = (moveEvent) => {
      const delta = moveEvent.clientX - startX;
      resizePane(kind, startWidth + (kind === 'sidebar' ? delta : -delta));
    };
    const finish = (finishEvent) => {
      if (resizer.hasPointerCapture?.(finishEvent.pointerId)) {
        resizer.releasePointerCapture(finishEvent.pointerId);
      }
      resizer.classList.remove('dragging');
      document.body.classList.remove('resizing-pane');
      window.removeEventListener('pointermove', move);
      window.removeEventListener('pointerup', finish);
      window.removeEventListener('pointercancel', finish);
      persistLayoutState();
    };

    window.addEventListener('pointermove', move);
    window.addEventListener('pointerup', finish);
    window.addEventListener('pointercancel', finish);
  });

  resizer.addEventListener('keydown', (event) => {
    const bounds = paneBoundsForViewport(kind);
    const step = event.shiftKey ? 64 : 16;
    let width = effectivePaneWidth(kind);
    if (event.key === 'Home') {
      width = bounds.min;
    } else if (event.key === 'End') {
      width = bounds.max;
    } else if (event.key === 'ArrowLeft') {
      width += kind === 'sidebar' ? -step : step;
    } else if (event.key === 'ArrowRight') {
      width += kind === 'sidebar' ? step : -step;
    } else {
      return;
    }

    event.preventDefault();
    resizePane(kind, width, { persist: true });
  });

  resizer.addEventListener('dblclick', () => {
    resizePane(kind, paneBoundsForViewport(kind).fallback, { persist: true });
  });
}

function resetTopicData(status = 'Connect and select or enter a topic to browse its events.') {
  state.dataLoadSequence += 1;
  state.dataMessages = [];
  state.selectedDataMessageId = null;
  state.dataMeta = null;
  state.dataRequestedLimit = Number(els.dataLimit.value || 50);
  renderTopicDataDetail(null);
  els.dataStatus.textContent = status;
  els.refreshData.disabled = false;
  renderTopicData();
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
    if (
      response.status === 404
      && (
        path.startsWith('/api/mqtt/')
        || path.startsWith('/api/kafka/topic-data')
      )
    ) {
      throw new Error('This app server is out of date. Restart npm start to load the MQTT and Topic Data APIs.');
    }
    throw new Error(payload.error || `Request failed with ${response.status}`);
  }

  return payload;
}

function isKafka() {
  return state.messagingSystem === MESSAGING_SYSTEM.KAFKA;
}

function currentConnection() {
  return activeConnection(state.messagingSystem, state.connections);
}

function currentProducerTopic() {
  return isKafka()
    ? els.producerTopic.value.trim()
    : els.mqttProducerTopic.value.trim();
}

function currentConsumerTopic() {
  return isKafka()
    ? els.consumerTopic.value.trim()
    : els.mqttConsumerTopic.value.trim();
}

function currentDataTopic() {
  return isKafka()
    ? els.dataKafkaTopic.value.trim()
    : els.dataMqttTopic.value.trim();
}

function persistRecentMqttTopics() {
  try {
    localStorage.setItem(MQTT_RECENT_TOPICS_KEY, JSON.stringify(state.mqttTopics));
  } catch {
    // Recent topics are only a convenience; broker operations must keep working.
  }
}

function renderRecentMqttTopics() {
  els.mqttTopicSuggestions.innerHTML = state.mqttTopics
    .map((topic) => `<option value="${escapeHtml(topic)}"></option>`)
    .join('');

  if (!state.mqttTopics.length) {
    els.mqttRecentTopics.innerHTML = '<div class="empty-state compact-empty-state">No recent MQTT topics</div>';
    return;
  }

  els.mqttRecentTopics.innerHTML = state.mqttTopics.map((topic) => `
    <button class="topic-row" type="button" data-mqtt-recent-topic="${escapeHtml(topic)}">
      <span class="topic-name">${escapeHtml(topic)}</span>
      <span class="topic-meta">Use</span>
    </button>
  `).join('');
}

function rememberMqttTopic(topic) {
  const normalized = String(topic || '').trim();
  if (!normalized || normalized.includes('+') || normalized.includes('#')) {
    return;
  }

  state.mqttTopics = [
    normalized,
    ...state.mqttTopics.filter((item) => item !== normalized)
  ].slice(0, 20);
  persistRecentMqttTopics();
  renderRecentMqttTopics();
}

function syncMqttTopicInputs(topic, options = {}) {
  const normalized = String(topic || '').trim();
  const settings = {
    producer: true,
    consumer: true,
    data: true,
    remember: true,
    preserveData: false,
    ...options
  };
  const producerTopicChanged = settings.producer
    && els.mqttProducerTopic.value.trim() !== normalized;

  const dataTopicChanged = settings.data && (
    els.dataMqttTopic.value.trim() !== normalized
    || (state.dataMeta && state.dataMeta.topic !== normalized)
  );
  if (dataTopicChanged && !settings.preserveData) {
    resetTopicData();
  }

  if (settings.producer) {
    els.mqttProducerTopic.value = normalized;
  }
  if (settings.consumer) {
    els.mqttConsumerTopic.value = normalized;
  }
  if (settings.data) {
    els.dataMqttTopic.value = normalized;
  }
  if (settings.remember) {
    rememberMqttTopic(normalized);
  }
  if (producerTopicChanged) {
    state.selectedProducerSlot = null;
    state.producerSlotNotice = '';
    renderProducerHistory();
  }
}

function updateProtocolVisibility() {
  document.querySelectorAll('[data-kafka-only]').forEach((element) => {
    element.hidden = !isKafka();
  });
  document.querySelectorAll('[data-mqtt-only]').forEach((element) => {
    element.hidden = isKafka();
  });

  els.producerTopic.disabled = !isKafka();
  els.mqttProducerTopic.disabled = isKafka();
  els.mqttProducerTopic.required = !isKafka();
  els.messageKey.disabled = !isKafka();
  els.partition.disabled = !isKafka();
  els.acks.disabled = !isKafka();
  els.mqttQos.disabled = isKafka();
  els.mqttRetain.disabled = isKafka();
  els.dataKafkaTopic.disabled = !isKafka();
  els.dataMqttTopic.disabled = isKafka();
  els.dataPartition.disabled = !isKafka();
}

function renderMessagingSystem() {
  const config = messagingConfig(state.messagingSystem);
  const status = state.connectionStatus[state.messagingSystem];

  els.messagingSystemKafka.checked = isKafka();
  els.messagingSystemMqtt.checked = !isKafka();
  els.connectionEndpointLabel.textContent = config.connectionLabel;
  els.connectionEndpointLabel.htmlFor = 'brokers';
  els.brokers.value = currentConnection();
  els.brokers.placeholder = config.connectionPlaceholder;
  els.brokers.name = config.connectionQueryKey;
  els.connectionEndpointHint.textContent = isKafka()
    ? 'Enter one or more broker addresses separated by commas.'
    : 'Use mqtt://, mqtts://, ws://, or wss://. Topics are created on publish.';
  els.publishButtonLabel.textContent = isKafka() ? 'Produce' : 'Publish';
  els.producerHeading.textContent = isKafka() ? 'Produce Event' : 'Publish Event';
  els.headersHeading.textContent = isKafka() ? 'Headers' : 'MQTT 5 User Properties';
  els.headerRows.setAttribute('aria-label', isKafka() ? 'Kafka headers' : 'MQTT 5 user properties');
  els.producerHistoryDescription.textContent = isKafka()
    ? 'The first three successful Kafka publishes fill A, B, and C. Select a populated slot to update only that event.'
    : 'The first three successful MQTT publishes fill A, B, and C. Select a populated slot to update only that event.';
  els.connectButton.textContent = `Connect ${config.label}`;
  updateProtocolVisibility();
  renderRecentMqttTopics();
  setBadge(
    status?.text || 'Disconnected',
    status?.tone || 'neutral'
  );
}

function selectMessagingSystem(system) {
  const nextSystem = system === MESSAGING_SYSTEM.MQTT
    ? MESSAGING_SYSTEM.MQTT
    : MESSAGING_SYSTEM.KAFKA;
  if (nextSystem === state.messagingSystem) {
    return;
  }

  state.connections[state.messagingSystem] = els.brokers.value.trim()
    || messagingConfig(state.messagingSystem).defaultConnection;
  stopConsumer(false);
  clearMessages();
  state.messagingSystem = nextSystem;
  state.selectedProducerSlot = null;
  state.producerSlotNotice = '';
  resetTopicData();
  resetPublishFeedback();
  els.produceResult.textContent = '';
  renderMessagingSystem();
  renderProducerHistory();
  logActivity(`Switched to ${messagingConfig(nextSystem).label}.`, 'good');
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

function currentProducerConnection() {
  return isKafka() ? state.brokers : state.connections.mqtt;
}

function producerSlotsForTopic(topic = currentProducerTopic()) {
  if (!topic) {
    return [];
  }

  return producerSlotsFor(
    state.producerHistory,
    currentProducerConnection(),
    topic,
    state.messagingSystem
  );
}

function producerEventDetails(event) {
  return JSON.stringify({
    slot: event.slot,
    producedAt: event.producedAt,
    messagingSystem: event.messagingSystem,
    connection: event.brokers,
    topic: event.topic,
    ...(event.messagingSystem === MESSAGING_SYSTEM.KAFKA
      ? {
          key: event.key,
          partition: event.partition || 'auto',
          acks: event.acks
        }
      : {
          qos: event.qos,
          retain: event.retain
        }),
    headers: event.headers,
    body: event.value,
    valueFormat: event.valueFormat,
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
  const topic = currentProducerTopic();
  const connection = currentProducerConnection();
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
    ? nextAvailableProducerSlot(
        state.producerHistory,
        connection,
        topic,
        state.messagingSystem
      )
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
        ${event.messagingSystem === MESSAGING_SYSTEM.KAFKA ? `
          <div>
            <dt>Key</dt>
            <dd>${escapeHtml(event.key || '(no key)')}</dd>
          </div>
          <div>
            <dt>Partition</dt>
            <dd>${escapeHtml(event.partition || 'auto')}</dd>
          </div>
        ` : `
          <div>
            <dt>QoS</dt>
            <dd>${escapeHtml(event.qos)}</dd>
          </div>
          <div>
            <dt>Retain</dt>
            <dd>${event.retain ? 'Yes' : 'No'}</dd>
          </div>
        `}
        <div>
          <dt>${event.messagingSystem === MESSAGING_SYSTEM.MQTT ? 'Properties' : 'Headers'}</dt>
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
  return JSON.stringify([
    event.messagingSystem,
    event.brokers,
    event.topic,
    event.slot
  ]);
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
    currentProducerConnection(),
    currentProducerTopic(),
    state.messagingSystem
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

  if (savedEvent.messagingSystem === MESSAGING_SYSTEM.KAFKA) {
    syncTopicInputs(savedEvent.topic);
    els.messageKey.value = savedEvent.key;
    els.partition.value = savedEvent.partition;
    els.acks.value = String(savedEvent.acks);
  } else {
    syncMqttTopicInputs(savedEvent.topic);
    els.mqttQos.value = String(savedEvent.qos);
    els.mqttRetain.checked = savedEvent.retain;
  }
  state.selectedProducerSlot = slot;
  state.producerSlotNotice = '';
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
    const showingEventScope = state.messagingSystem === event.messagingSystem
      && currentProducerConnection() === event.brokers
      && currentProducerTopic() === event.topic;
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
        event.topic,
        event.messagingSystem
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
      || nextAvailableProducerSlot(
        baseHistory,
        event.brokers,
        event.topic,
        event.messagingSystem
      );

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
  const topic = currentProducerTopic();
  const brokers = currentProducerConnection();
  const messagingSystem = state.messagingSystem;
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
    const nextHistory = clearProducerEventsFor(
      reconciliation.events,
      brokers,
      topic,
      messagingSystem
    );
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
    if (
      state.messagingSystem === messagingSystem
      && currentProducerConnection() === brokers
      && currentProducerTopic() === topic
    ) {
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

function syncTopicInputs(topic, options = {}) {
  const topicChanged = state.selectedTopic !== topic;
  if (topicChanged && !options.preserveData) {
    resetTopicData();
  }

  if (topicChanged) {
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
  if ([...els.dataKafkaTopic.options].some((option) => option.value === topic)) {
    els.dataKafkaTopic.value = topic;
  }
  els.deleteTopic.disabled = !topic;

  els.topicList.querySelectorAll('.topic-row').forEach((row) => {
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
  els.dataKafkaTopic.innerHTML = options;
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

  els.topicList.querySelectorAll('.topic-row').forEach((button) => {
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
  const system = state.messagingSystem;
  const connection = els.brokers.value.trim()
    || messagingConfig(system).defaultConnection;
  if (state.connections[system] !== connection) {
    resetTopicData();
    state.selectedProducerSlot = null;
    state.producerSlotNotice = '';
  }
  state.connections[system] = connection;
  setBadge('Connecting', 'warn');

  try {
    if (system === MESSAGING_SYSTEM.MQTT) {
      const params = new URLSearchParams({ broker: connection });
      const payload = await api(`/api/mqtt/health?${params.toString()}`);
      const text = 'MQTT broker connected';
      state.connectionStatus.mqtt = { text, tone: 'good' };
      setBadge(text, 'good');
      renderProducerHistory();
      logActivity(`Connected to MQTT at ${payload.broker}.`, 'good');
      return;
    }

    const brokers = connection;
    if (state.brokers !== brokers) {
      state.selectedProducerSlot = null;
      state.producerSlotNotice = '';
    }
    state.brokers = brokers;
    renderProducerHistory();
    const payload = await api(`/api/health?${brokerQuery()}`);
    const text = `${payload.brokerCount} broker connected`;
    state.connectionStatus.kafka = { text, tone: 'good' };
    setBadge(text, 'good');
    els.newReplication.max = String(payload.brokerCount);
    els.newReplication.placeholder = `Suggested: ${Math.min(3, payload.brokerCount)}`;
    document.querySelector('#newReplicationHint').textContent = `Use up to ${payload.brokerCount}; 1 is recommended for this connected cluster.`;
    logActivity(`Connected to ${payload.brokers.join(', ')}.`, 'good');
    await refreshTopics();
  } catch (error) {
    state.connectionStatus[system] = { text: 'Connection failed', tone: 'bad' };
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

async function publishMqttEvent(producerEvent) {
  if (!producerEvent.topic) {
    throw new Error('MQTT publish topic is required.');
  }

  const payload = await api('/api/mqtt/publish', {
    method: 'POST',
    body: JSON.stringify({
      broker: producerEvent.brokers,
      topic: producerEvent.topic,
      value: producerEvent.value,
      qos: producerEvent.qos,
      retain: producerEvent.retain,
      headers: producerEvent.headers
    })
  });

  rememberMqttTopic(producerEvent.topic);
  return payload;
}

async function produce(event) {
  event.preventDefault();
  const feedbackSequence = beginPublishFeedback();
  let succeeded = false;

  try {
    const value = currentMessageValue();
    const topic = currentProducerTopic();
    const selectedEntry = state.selectedProducerSlot
      ? producerSlotsForTopic(topic)
        .find(({ slot, event }) => slot === state.selectedProducerSlot && event)
      : null;
    const selectedSlot = selectedEntry?.slot || null;
    const selectedEventId = selectedEntry?.event.id || null;
    if (!selectedSlot) {
      state.selectedProducerSlot = null;
    }

    const headers = {
      ...collectHeaders(),
      ...(!isKafka()
        ? {
            'content-type': selectedFormat() === 'json'
              ? 'application/json'
              : 'text/plain'
          }
        : {})
    };
    const producerEvent = {
      producedAt: new Date().toISOString(),
      messagingSystem: state.messagingSystem,
      brokers: currentProducerConnection(),
      topic,
      key: isKafka() ? els.messageKey.value : '',
      partition: isKafka() ? els.partition.value : '',
      headers,
      acks: isKafka() ? Number(els.acks.value) : -1,
      value,
      valueFormat: selectedFormat(),
      qos: isKafka() ? null : clampQos(els.mqttQos.value),
      retain: isKafka() ? false : els.mqttRetain.checked
    };
    const kafkaPublish = producerEvent.messagingSystem === MESSAGING_SYSTEM.KAFKA;
    const payload = kafkaPublish
      ? await api('/api/produce', {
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
        })
      : await publishMqttEvent(producerEvent);

    const slot = await saveProducerEvent({
      ...producerEvent,
      result: kafkaPublish ? payload.result : payload
    }, selectedSlot, selectedEventId);

    if (slot) {
      const action = kafkaPublish ? 'Produced' : 'Published';
      logActivity(
        selectedSlot
          ? `${action} message and updated slot ${slot} for ${topic}.`
          : `${action} message and saved it in slot ${slot} for ${topic}.`,
        'good'
      );
    } else if (slot === null) {
      logActivity(`${kafkaPublish ? 'Produced' : 'Published'} message to ${topic} without changing saved producer slots.`, 'good');
    }

    setResult(payload);
    succeeded = true;
  } catch (error) {
    setResult(error.message);
    logActivity(error.message, 'bad');
  } finally {
    finishPublishFeedback(feedbackSequence, succeeded);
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
  if (message.system === MESSAGING_SYSTEM.MQTT) {
    return message.id
      || `mqtt:${message.topic}:${message.messageId ?? message.offset ?? ''}:${message.timestamp ?? ''}`;
  }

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
    const mqtt = message.system === MESSAGING_SYSTEM.MQTT;
    return `
      <button class="message-row ${id === state.selectedMessageId ? 'active' : ''}" type="button" data-id="${escapeHtml(id)}">
        <span class="message-offset">${mqtt ? `QoS ${escapeHtml(message.qos)}` : `#${escapeHtml(message.offset)}`}</span>
        <span class="message-key">${mqtt ? (message.retain ? 'retained' : 'live') : escapeHtml(message.key || '(no key)')}</span>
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
  if (!isKafka()) {
    logActivity('MQTT does not expose Kafka-style offsets.', 'warn');
    return;
  }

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
  const topic = currentConsumerTopic();
  if (!topic) {
    logActivity('Consumer topic is required.', 'bad');
    return;
  }

  if (
    !isKafka()
    && !els.mqttCleanSession.checked
    && !els.mqttClientId.value.trim()
  ) {
    logActivity('A stable MQTT client ID is required when Clean start is disabled.', 'bad');
    return;
  }

  stopConsumer(false);
  let sourceUrl;
  if (isKafka()) {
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
    sourceUrl = `/api/consume?${params.toString()}`;
  } else {
    syncMqttTopicInputs(topic, {
      producer: false,
      data: false
    });
    const params = new URLSearchParams({
      broker: state.connections.mqtt,
      topic,
      qos: String(clampQos(els.mqttConsumerQos.value)),
      clean: els.mqttCleanSession.checked ? 'true' : 'false'
    });
    const clientId = els.mqttClientId.value.trim();
    if (clientId) {
      params.set('clientId', clientId);
    }
    sourceUrl = `/api/mqtt/consume?${params.toString()}`;
  }

  state.consumer = new EventSource(sourceUrl);
  els.startConsumer.disabled = true;
  els.stopConsumer.disabled = false;

  state.consumer.addEventListener('ready', (event) => {
    const payload = JSON.parse(event.data);
    logActivity(
      payload.system === MESSAGING_SYSTEM.MQTT
        ? `MQTT subscription started for ${payload.topic} at QoS ${payload.qos}.`
        : `Consumer started for ${payload.topic} as ${payload.groupId}.`,
      'good'
    );
  });

  state.consumer.addEventListener('message', (event) => {
    const rawMessage = JSON.parse(event.data);
    const message = rawMessage.system === MESSAGING_SYSTEM.MQTT
      ? {
          ...rawMessage,
          ...normalizeTopicDataMessage(rawMessage, MESSAGING_SYSTEM.MQTT)
        }
      : rawMessage;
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
  const hadConsumer = Boolean(state.consumer);
  if (state.consumer) {
    state.consumer.close();
    state.consumer = null;
  }

  els.startConsumer.disabled = false;
  els.stopConsumer.disabled = true;

  if (announce && hadConsumer) {
    logActivity('Consumer stopped.', 'warn');
  }
}

function dataMessageId(message) {
  return message.id || `${message.system}:${message.topic}:${message.partition ?? ''}:${message.offset || message.timestamp}`;
}

function renderDataPartitions(partitions = []) {
  const selected = els.dataPartition.value;
  els.dataPartition.innerHTML = [
    '<option value="">All partitions</option>',
    ...partitions.map((partition) => (
      `<option value="${escapeHtml(partition.partition)}">Partition ${escapeHtml(partition.partition)}</option>`
    ))
  ].join('');

  if ([...els.dataPartition.options].some((option) => option.value === selected)) {
    els.dataPartition.value = selected;
  }
}

function visibleTopicData() {
  const topic = currentDataTopic();
  const partition = els.dataPartition.value;
  return filterAndSortTopicData(state.dataMessages, {
    system: state.messagingSystem,
    topic,
    query: els.dataSearch.value,
    sort: els.dataSort.value
  }).filter((message) => (
    !isKafka()
    || partition === ''
    || String(message.partition) === partition
  ));
}

function renderTopicDataDetail(message, { hasMessages = Boolean(state.dataMessages.length) } = {}) {
  if (!message) {
    els.dataMessageEmpty.hidden = false;
    els.dataMessageContent.hidden = true;
    els.dataMessageMetadata.innerHTML = '';
    els.dataMessageHeaders.innerHTML = '';
    els.dataMessageBody.textContent = '';
    els.dataHeaderCount.textContent = '0';
    els.dataMessageEmpty.textContent = hasMessages
      ? 'Select an event to view its metadata, headers, and body.'
      : 'No events loaded.';
    els.dataDetailHint.textContent = hasMessages ? 'Select an event' : 'No events loaded';
    return;
  }

  const kafka = message.system === MESSAGING_SYSTEM.KAFKA;
  const timestamp = new Date(message.timestamp);
  const metadata = [
    ['System', kafka ? 'Kafka' : 'MQTT'],
    ['Topic', message.topic],
    ['Timestamp', Number.isNaN(timestamp.getTime()) ? message.timestamp : timestamp.toISOString()],
    ...(kafka
      ? [
          ['Key', message.key || '—'],
          ['Partition', message.partition],
          ['Offset', message.offset]
        ]
      : [
          ['QoS', message.qos],
          ['Retained', message.retain ? 'Yes' : 'No'],
          ['Packet ID', message.packetId || message.messageId || '—']
        ]),
    ['Size', `${message.size ?? 0} bytes`]
  ];
  const headers = Object.entries(message.headers || {});
  const body = formatTopicDataBody(message.value);

  els.dataMessageMetadata.innerHTML = metadata.map(([label, value]) => `
    <dt>${escapeHtml(label)}</dt>
    <dd>${escapeHtml(value ?? '—')}</dd>
  `).join('');
  els.dataHeadersHeading.textContent = kafka ? 'Headers' : 'User properties';
  els.dataHeaderCount.textContent = String(headers.length);
  els.dataMessageHeaders.innerHTML = headers.length
    ? headers.map(([key, value]) => `
        <tr>
          <td>${escapeHtml(key)}</td>
          <td>${escapeHtml(value)}</td>
        </tr>
      `).join('')
    : `<tr><td class="data-header-empty" colspan="2">This event has no ${kafka ? 'headers' : 'user properties'}.</td></tr>`;
  els.dataMessageBody.textContent = body.empty
    ? 'This event has an empty body.'
    : body.text;
  els.dataDetailHint.textContent = kafka
    ? `Partition ${message.partition} · Offset ${message.offset}`
    : `QoS ${message.qos}${message.retain ? ' · retained' : ''}`;
  els.dataMessageEmpty.hidden = true;
  els.dataMessageContent.hidden = false;
}

function selectTopicDataMessage(id) {
  const message = state.dataMessages.find((item) => dataMessageId(item) === id);
  if (!message) {
    return;
  }

  state.selectedDataMessageId = id;
  if (state.layout.rightPaneCollapsed) {
    setRightPaneCollapsed(false);
  }
  els.dataRows.querySelectorAll('[data-data-message-id]').forEach((row) => {
    const selected = row.dataset.dataMessageId === id;
    row.classList.toggle('active', selected);
    row.querySelector('[data-select-data-message]')?.setAttribute('aria-current', String(selected));
    const button = row.querySelector('[data-select-data-message]');
    if (button) {
      button.tabIndex = selected ? 0 : -1;
    }
  });
  renderTopicDataDetail(message, { hasMessages: true });
}

function renderTopicData() {
  const messages = visibleTopicData();
  const kafka = isKafka();
  const selectedMessage = messages.find((message) => (
    dataMessageId(message) === state.selectedDataMessageId
  )) || null;
  state.selectedDataMessageId = selectedMessage
    ? dataMessageId(selectedMessage)
    : null;
  renderTopicDataDetail(selectedMessage, { hasMessages: messages.length > 0 });
  els.dataLoadedCount.textContent = messages.length === state.dataMessages.length
    ? `${state.dataMessages.length} loaded`
    : `${messages.length} shown · ${state.dataMessages.length} loaded`;

  if (!messages.length) {
    els.dataRows.innerHTML = `
      <tr class="data-empty-row">
        <td colspan="${kafka ? 6 : 3}">No topic data loaded</td>
      </tr>
    `;
  } else {
    els.dataRows.innerHTML = messages.map((message, index) => {
      const id = dataMessageId(message);
      const headerCount = Object.keys(message.headers || {}).length;
      const selected = id === state.selectedDataMessageId;
      const keyboardTarget = selected || (!state.selectedDataMessageId && index === 0);
      return `
        <tr class="${selected ? 'active' : ''}" data-data-message-id="${escapeHtml(id)}">
          <td><button class="data-event-select" type="button" data-select-data-message aria-controls="dataDetailPanel" aria-current="${selected}" tabindex="${keyboardTarget ? '0' : '-1'}">${escapeHtml(formatDateTime(message.timestamp))}</button></td>
          ${kafka ? `<td>${escapeHtml(message.partition)}</td>` : ''}
          ${kafka ? `<td><code>${escapeHtml(message.offset)}</code></td>` : ''}
          ${kafka ? `<td><code>${escapeHtml(message.key || '(no key)')}</code></td>` : ''}
          <td>${kafka ? headerCount : `QoS ${escapeHtml(message.qos)} · ${headerCount} props`}</td>
          <td><code>${escapeHtml(messagePreview(message.value))}</code></td>
        </tr>
      `;
    }).join('');
  }

  els.loadMoreData.disabled = !state.dataMeta?.truncated
    || state.dataRequestedLimit >= 1000;
}

async function loadTopicData({ loadMore = false } = {}) {
  const system = state.messagingSystem;
  const kafka = system === MESSAGING_SYSTEM.KAFKA;
  const connection = currentConnection();
  const topic = currentDataTopic();
  if (!topic) {
    els.dataStatus.textContent = 'Select or enter a topic to browse its events.';
    return;
  }

  const pageSize = Number(els.dataLimit.value || 50);
  state.dataRequestedLimit = loadMore
    ? Math.min(1000, state.dataRequestedLimit + pageSize)
    : pageSize;
  const requestedLimit = state.dataRequestedLimit;
  const requestId = ++state.dataLoadSequence;
  if (!loadMore) {
    state.dataMessages = [];
    state.selectedDataMessageId = null;
    state.dataMeta = null;
    renderTopicData();
  }
  els.refreshData.disabled = true;
  els.loadMoreData.disabled = true;
  els.dataStatus.textContent = kafka
    ? `Loading a Kafka snapshot for ${topic}...`
    : `Loading MQTT events captured for ${topic}...`;

  try {
    let payload;
    if (kafka) {
      const params = new URLSearchParams({
        brokers: connection,
        topic,
        limit: String(requestedLimit),
        sort: els.dataSort.value
      });
      if (els.dataPartition.value !== '') {
        params.set('partition', els.dataPartition.value);
      }
      payload = await api(`/api/kafka/topic-data?${params.toString()}`);
    } else {
      const params = new URLSearchParams({
        broker: connection,
        topic,
        limit: String(requestedLimit)
      });
      payload = await api(`/api/mqtt/topic-data?${params.toString()}`);
    }

    if (
      requestId !== state.dataLoadSequence
      || system !== state.messagingSystem
      || connection !== currentConnection()
      || topic !== currentDataTopic()
    ) {
      return;
    }

    if (kafka) {
      syncTopicInputs(topic, { preserveData: true });
      renderDataPartitions(payload.partitions);
    } else {
      syncMqttTopicInputs(topic, { preserveData: true });
      renderDataPartitions([]);
    }

    state.dataMessages = payload.messages.map((message) => normalizeTopicDataMessage(
      message,
      system
    ));
    state.dataMeta = payload;
    state.selectedDataMessageId = null;
    renderTopicData();

    if (kafka) {
      const qualifier = payload.timedOut ? ' Snapshot timed out before every partition completed.' : '';
      els.dataStatus.textContent = `Loaded ${state.dataMessages.length} of ${payload.totalMessages} retained Kafka events.${payload.truncated ? ' Increase page size or load more to inspect additional events.' : ''}${qualifier}`;
    } else {
      els.dataStatus.textContent = `Loaded ${state.dataMessages.length} MQTT events from the latest ${payload.archiveLimit || 1000} successful publishes kept by this console server.${payload.truncated ? ' Load more to inspect earlier captured events.' : ''}`;
    }
    logActivity(`Loaded topic data for ${topic} from ${messagingConfig(system).label}.`, 'good');
  } catch (error) {
    if (requestId !== state.dataLoadSequence) {
      return;
    }
    els.dataStatus.textContent = error.message;
    logActivity(error.message, 'bad');
  } finally {
    if (requestId === state.dataLoadSequence) {
      els.refreshData.disabled = false;
      renderTopicData();
    }
  }
}

function switchTab(tabName) {
  document.querySelectorAll('.tab').forEach((tab) => {
    tab.classList.toggle('active', tab.dataset.tab === tabName);
  });

  document.querySelectorAll('.tab-panel').forEach((panel) => {
    panel.classList.toggle('active', panel.id === `${tabName}Panel`);
  });

  if (tabName === 'data' && currentDataTopic()) {
    loadTopicData().catch((error) => {
      els.dataStatus.textContent = error.message;
      logActivity(error.message, 'bad');
    });
  }
}

function clearMessages() {
  state.messages = [];
  state.selectedMessageId = null;
  els.messageDetail.textContent = '{}';
  renderMessages();
}

function bindEvents() {
  const requestTopicData = (options) => {
    loadTopicData(options).catch((error) => {
      els.dataStatus.textContent = error.message;
      logActivity(error.message, 'bad');
    });
  };

  window.addEventListener('storage', (event) => {
    syncProducerHistoryFromStorage(event).catch((error) => {
      logActivity(`Could not synchronize producer slots: ${error.message}`, 'warn');
    });
    if (event.key === LAYOUT_STORAGE_KEY) {
      state.layout = parseLayoutState(event.newValue);
      renderLayoutState();
    }
  });
  els.toggleRail.addEventListener('click', () => {
    state.railCollapsed = !state.railCollapsed;
    renderLayoutState();
  });
  [els.toggleConsumerDetail, els.toggleDataDetail].forEach((button) => {
    button.addEventListener('click', () => {
      setRightPaneCollapsed(!state.layout.rightPaneCollapsed);
    });
  });
  bindPaneResizer(els.railResizer, 'sidebar');
  bindPaneResizer(els.consumerDetailResizer, 'rightPane');
  bindPaneResizer(els.dataDetailResizer, 'rightPane');
  els.connectionForm.addEventListener('submit', connect);
  document.querySelectorAll('input[name="messagingSystem"]').forEach((input) => {
    input.addEventListener('change', () => selectMessagingSystem(input.value));
  });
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
  els.dataKafkaTopic.addEventListener('change', () => {
    resetTopicData();
    syncTopicInputs(els.dataKafkaTopic.value, { preserveData: true });
  });
  els.mqttRecentTopics.addEventListener('click', (event) => {
    const button = event.target.closest('[data-mqtt-recent-topic]');
    if (button) {
      syncMqttTopicInputs(button.dataset.mqttRecentTopic);
    }
  });
  els.mqttProducerTopic.addEventListener('change', () => {
    state.selectedProducerSlot = null;
    state.producerSlotNotice = '';
    syncMqttTopicInputs(els.mqttProducerTopic.value, { consumer: false });
    renderProducerHistory();
  });
  els.mqttConsumerTopic.addEventListener('change', () => {
    syncMqttTopicInputs(els.mqttConsumerTopic.value, {
      producer: false,
      data: false
    });
  });
  els.dataMqttTopic.addEventListener('change', () => {
    resetTopicData();
    syncMqttTopicInputs(els.dataMqttTopic.value, {
      consumer: false,
      preserveData: true
    });
  });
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
  els.refreshData.addEventListener('click', () => requestTopicData());
  els.loadMoreData.addEventListener('click', () => requestTopicData({ loadMore: true }));
  els.dataSearch.addEventListener('input', renderTopicData);
  els.dataSort.addEventListener('change', () => requestTopicData());
  els.dataPartition.addEventListener('change', () => requestTopicData());
  els.dataLimit.addEventListener('change', () => requestTopicData());
  els.dataRows.addEventListener('click', (event) => {
    const row = event.target.closest('[data-data-message-id]');
    if (row) {
      selectTopicDataMessage(row.dataset.dataMessageId);
    }
  });
  els.dataRows.addEventListener('keydown', (event) => {
    const button = event.target.closest('[data-select-data-message]');
    if (!button || !['ArrowUp', 'ArrowDown', 'Home', 'End'].includes(event.key)) {
      return;
    }

    const buttons = [...els.dataRows.querySelectorAll('[data-select-data-message]')];
    const index = buttons.indexOf(button);
    const nextIndex = event.key === 'Home'
      ? 0
      : event.key === 'End'
        ? buttons.length - 1
        : Math.min(
            buttons.length - 1,
            Math.max(0, index + (event.key === 'ArrowDown' ? 1 : -1))
          );
    event.preventDefault();
    buttons.forEach((item, itemIndex) => {
      item.tabIndex = itemIndex === nextIndex ? 0 : -1;
    });
    buttons[nextIndex]?.focus();
  });

  window.addEventListener('resize', renderLayoutState);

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
  renderMessagingSystem();
  renderTopicData();
  renderLayoutState();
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
