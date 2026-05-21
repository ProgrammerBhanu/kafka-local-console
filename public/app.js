const state = {
  brokers: 'localhost:9092',
  topics: [],
  selectedTopic: '',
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
  newReplication: document.querySelector('#newReplication'),
  newTopic: document.querySelector('#newTopic'),
  partition: document.querySelector('#partition'),
  produceResult: document.querySelector('#produceResult'),
  producerForm: document.querySelector('#producerForm'),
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

function syncTopicInputs(topic) {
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
    els.deleteTopic.disabled = true;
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

  if (!state.topics.some((topic) => topic.name === state.selectedTopic) && state.topics[0]) {
    state.selectedTopic = state.topics[0].name;
  }

  renderTopics();
  if (state.selectedTopic) {
    syncTopicInputs(state.selectedTopic);
  }

  logActivity(`Loaded ${state.topics.length} topics from ${state.brokers}.`, 'good');
}

async function connect(event) {
  event?.preventDefault();
  state.brokers = els.brokers.value.trim() || 'localhost:9092';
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
    els.topicOffsets.textContent = '';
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
    const payload = await api('/api/produce', {
      method: 'POST',
      body: JSON.stringify({
        brokers: state.brokers,
        topic,
        key: els.messageKey.value,
        partition: els.partition.value,
        headers: collectHeaders(),
        acks: Number(els.acks.value),
        value
      })
    });

    syncTopicInputs(topic);
    setResult(payload);
    logActivity(`Produced message to ${topic}.`, 'good');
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
  els.connectionForm.addEventListener('submit', connect);
  els.createTopicForm.addEventListener('submit', createTopic);
  els.deleteTopic.addEventListener('click', deleteSelectedTopic);
  els.producerForm.addEventListener('submit', produce);
  els.producerTopic.addEventListener('change', () => syncTopicInputs(els.producerTopic.value));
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
  bindEvents();
  logActivity('App ready.');
}

boot();
