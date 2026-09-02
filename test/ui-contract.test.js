import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';

const publicUrl = new URL('../public/', import.meta.url);

function escapePattern(value) {
  return value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

function tagWithId(html, id) {
  const match = html.match(new RegExp(`<[^>]+\\bid="${escapePattern(id)}"[^>]*>`, 'i'));
  assert.ok(match, `Expected an element with id="${id}"`);
  return match[0];
}

function assertAttribute(tag, name, value) {
  const expected = value == null
    ? new RegExp(`\\s${escapePattern(name)}(?:\\s|=|>)`, 'i')
    : new RegExp(`\\s${escapePattern(name)}="${escapePattern(value)}"`, 'i');
  assert.match(tag, expected);
}

test('provides stable Kafka and MQTT protocol selector contracts', async () => {
  const [html, app] = await Promise.all([
    readFile(new URL('index.html', publicUrl), 'utf8'),
    readFile(new URL('app.js', publicUrl), 'utf8')
  ]);
  const kafka = tagWithId(html, 'messagingSystemKafka');
  const mqtt = tagWithId(html, 'messagingSystemMqtt');

  assertAttribute(kafka, 'type', 'radio');
  assertAttribute(kafka, 'name', 'messagingSystem');
  assertAttribute(kafka, 'value', 'kafka');
  assertAttribute(kafka, 'checked');
  assertAttribute(mqtt, 'type', 'radio');
  assertAttribute(mqtt, 'name', 'messagingSystem');
  assertAttribute(mqtt, 'value', 'mqtt');

  for (const id of [
    'brokers',
    'producerTopic',
    'mqttProducerTopic',
    'mqttQos',
    'mqttRetain',
    'consumerTopic',
    'mqttConsumerTopic',
    'mqttConsumerQos',
    'mqttCleanSession',
    'publishButtonLabel',
    'publishFeedback',
    'producerHistory'
  ]) {
    tagWithId(html, id);
  }

  assert.match(html, /data-kafka-only/);
  assert.match(html, /data-mqtt-only/);
  assert.match(html, /MQTT topics are created when a message is published/i);
  assert.match(html, /class="panel producer-history-panel"/);
  assert.doesNotMatch(html, /producer-history-panel[^>]*data-kafka-only/);
  assert.match(app, /messagingSystem:\s*state\.messagingSystem/);
  assert.match(app, /Published ✓/);
});

test('provides the complete Topic Data tab contract', async () => {
  const [html, app] = await Promise.all([
    readFile(new URL('index.html', publicUrl), 'utf8'),
    readFile(new URL('app.js', publicUrl), 'utf8')
  ]);
  const dataTab = tagWithId(html, 'dataTab');
  const dataPanel = tagWithId(html, 'dataPanel');

  assertAttribute(dataTab, 'data-tab', 'data');
  assertAttribute(dataPanel, 'class', 'tab-panel');

  for (const id of [
    'refreshData',
    'dataKafkaTopic',
    'dataMqttTopic',
    'dataPartition',
    'dataSort',
    'dataSearch',
    'dataLimit',
    'dataStatus',
    'dataLoadedCount',
    'dataTable',
    'dataRows',
    'loadMoreData',
    'dataMessageDetail',
    'dataMessageMetadata',
    'dataMessageHeaders',
    'dataMessageBody',
    'dataMessageEmpty',
    'dataMessageContent',
    'dataDetailHeading'
  ]) {
    tagWithId(html, id);
  }

  const dataDetailPanel = tagWithId(html, 'dataDetailPanel');
  const dataDetailHint = tagWithId(html, 'dataDetailHint');
  assertAttribute(dataDetailPanel, 'aria-labelledby', 'dataDetailHeading');
  assertAttribute(dataDetailHint, 'role', 'status');
  assertAttribute(dataDetailHint, 'aria-live', 'polite');

  assert.match(html, /Browse messages still retained by Kafka/i);
  assert.match(html, /latest 1,000 successful MQTT publishes/i);
  assert.match(html, /Event metadata/);
  assert.match(html, /<h3[^>]*>Headers<\/h3>/i);
  assert.match(html, /<h3[^>]*>Body<\/h3>/i);
  assert.match(
    app,
    /tabName === ['"]data['"] && currentDataTopic\(\)[\s\S]*?loadTopicData\(\)/,
    'Opening the Data tab should load its selected topic automatically'
  );
  assert.match(app, /Restart npm start to load the MQTT and Topic Data APIs/);
  assert.match(app, /formatTopicDataBody\(message\.value\)/);
  assert.match(app, /data-select-data-message/);
});

test('loads the browser entry point as a module and imports both core modules', async () => {
  const [html, app] = await Promise.all([
    readFile(new URL('index.html', publicUrl), 'utf8'),
    readFile(new URL('app.js', publicUrl), 'utf8')
  ]);
  const script = html.match(/<script\b[^>]*\bsrc="\/app\.js"[^>]*><\/script>/i)?.[0];

  assert.ok(script, 'Expected /app.js script entry point');
  assertAttribute(script, 'type', 'module');
  assert.match(app, /from ['"]\.\/producer-history\.js['"];?/);
  assert.match(app, /from ['"]\.\/messaging-core\.js['"];?/);
  assert.match(app, /from ['"]\.\/layout-state\.js['"];?/);
  assert.match(app, /normalizeTopicDataMessage/);
  assert.match(app, /filterAndSortTopicData/);
});

test('provides collapsible and keyboard-resizable layout controls', async () => {
  const html = await readFile(new URL('index.html', publicUrl), 'utf8');

  const railToggle = tagWithId(html, 'toggleRail');
  const railResizer = tagWithId(html, 'railResizer');
  const consumerToggle = tagWithId(html, 'toggleConsumerDetail');
  const dataToggle = tagWithId(html, 'toggleDataDetail');
  const dataResizer = tagWithId(html, 'dataDetailResizer');

  assertAttribute(railToggle, 'aria-controls', 'workspaceRail');
  assertAttribute(railToggle, 'aria-expanded', 'true');
  assertAttribute(railResizer, 'role', 'separator');
  assertAttribute(railResizer, 'aria-orientation', 'vertical');
  assertAttribute(railResizer, 'tabindex', '0');
  assertAttribute(consumerToggle, 'aria-controls', 'consumerDetailPanel');
  assertAttribute(dataToggle, 'aria-controls', 'dataDetailPanel');
  assertAttribute(dataResizer, 'role', 'separator');
  assertAttribute(dataResizer, 'tabindex', '0');
});

test('keeps visible partition and replication suggestions wired accessibly', async () => {
  const html = await readFile(new URL('index.html', publicUrl), 'utf8');
  const partitions = tagWithId(html, 'newPartitions');
  const replication = tagWithId(html, 'newReplication');
  const partitionHint = tagWithId(html, 'newPartitionsHint');
  const replicationHint = tagWithId(html, 'newReplicationHint');

  assertAttribute(partitions, 'type', 'number');
  assertAttribute(partitions, 'min', '1');
  assertAttribute(partitions, 'placeholder', 'Default: 1');
  assertAttribute(partitions, 'aria-describedby', 'newPartitionsHint');
  assertAttribute(replication, 'type', 'number');
  assertAttribute(replication, 'min', '1');
  assertAttribute(replication, 'placeholder', 'Default: 1');
  assertAttribute(replication, 'aria-describedby', 'newReplicationHint');

  assert.match(partitionHint, /^<p\b/i);
  assert.match(replicationHint, /^<p\b/i);
  assert.match(html, /Use 1 for a simple local topic or 3 to test parallel consumers\./i);
  assert.match(html, /Replication cannot exceed the number of connected Kafka brokers\./i);
});
