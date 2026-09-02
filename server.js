import http from 'node:http';
import { readFile } from 'node:fs/promises';
import { dirname, extname, join, normalize } from 'node:path';
import { fileURLToPath } from 'node:url';
import kafkaJs from 'kafkajs';
import { readKafkaTopicData } from './server/kafka-topic-data.js';
import {
  checkMqttConnection,
  openMqttSubscription,
  publishMqtt,
  validateMqttPublishTopic
} from './server/mqtt-support.js';

const __dirname = dirname(fileURLToPath(import.meta.url));
const publicDir = join(__dirname, 'public');
const port = Number(process.env.PORT || 4173);
const host = process.env.HOST || '127.0.0.1';
const defaultBrokers = parseBrokers(process.env.KAFKA_BROKERS || 'localhost:9092');
const defaultMqttBroker = process.env.MQTT_BROKER || 'mqtt://localhost:1883';
const { CompressionCodecs, CompressionTypes, Kafka, logLevel } = kafkaJs;
const MQTT_ARCHIVE_LIMIT = 1000;
const mqttPublishedEvents = [];
let mqttArchiveSequence = 0;

await registerCompressionCodecs();

const mimeTypes = {
  '.css': 'text/css; charset=utf-8',
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml'
};

function parseBrokers(value) {
  if (Array.isArray(value)) {
    return value.map(String).flatMap((item) => item.split(',')).map((item) => item.trim()).filter(Boolean);
  }

  return String(value || '')
    .split(',')
    .map((item) => item.trim())
    .filter(Boolean);
}

async function registerCompressionCodecs() {
  const savedFetch = globalThis.fetch;

  try {
    globalThis.fetch = undefined;
    const { default: LZ4Codec } = await import('kafkajs-lz4');
    CompressionCodecs[CompressionTypes.LZ4] = new LZ4Codec().codec;
  } finally {
    globalThis.fetch = savedFetch;
  }
}

function kafkaFor(brokers) {
  return new Kafka({
    clientId: 'kafka-local-console',
    brokers,
    connectionTimeout: 3000,
    requestTimeout: 10000,
    logLevel: logLevel.ERROR,
    retry: {
      initialRetryTime: 250,
      retries: 2
    }
  });
}

function json(res, statusCode, payload) {
  res.writeHead(statusCode, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify(payload));
}

function detectNetworkError(error) {
  const text = [
    error?.message,
    error?.code,
    error?.type,
    error?.name,
    error?.stack
  ].filter(Boolean).join('\n');

  return text.match(/\b(ECONNREFUSED|ENOTFOUND|ETIMEDOUT|ECONNRESET|EAI_AGAIN)\b/)?.[1] || '';
}

function safeMqttBroker(value) {
  try {
    const parsed = new URL(value || defaultMqttBroker);
    parsed.username = '';
    parsed.password = '';
    return parsed.toString();
  } catch {
    return 'configured MQTT broker';
  }
}

function errorPayload(error, context = {}) {
  const networkCode = detectNetworkError(error);

  if (networkCode) {
    if (context.system === 'mqtt' || error?.messagingSystem === 'mqtt') {
      const broker = safeMqttBroker(context.broker || error?.broker || defaultMqttBroker);
      return {
        ok: false,
        error: `MQTT broker is not reachable at ${broker} (${networkCode}). Start MQTT or update the broker URL.`
      };
    }

    const brokers = (context.brokers || error?.brokers || defaultBrokers).join(', ');
    return {
      ok: false,
      error: `Kafka broker is not reachable at ${brokers} (${networkCode}). Start Kafka or update the broker address.`
    };
  }

  const message = error?.message?.trim() || error?.code || error?.name || 'Unexpected server error';

  return {
    ok: false,
    error: message
  };
}

function resolveMqttBroker(params, body = {}) {
  return String(body.broker || body.url || params.get('broker') || defaultMqttBroker).trim();
}

function positiveInteger(value, name, fallback = 1) {
  const candidate = value === '' || value == null ? fallback : Number(value);
  if (!Number.isInteger(candidate) || candidate < 1) {
    throw new Error(`${name} must be a positive integer.`);
  }

  return candidate;
}

function topicDataLimit(value, fallback = 200) {
  const candidate = Number(value);
  if (!Number.isInteger(candidate) || candidate < 1) {
    return fallback;
  }

  return Math.min(candidate, 1000);
}

function rememberMqttPublishedEvent(broker, value, result) {
  mqttArchiveSequence += 1;
  mqttPublishedEvents.push({
    id: `mqtt-${mqttArchiveSequence}`,
    system: 'mqtt',
    broker: safeMqttBroker(broker),
    topic: result.topic,
    timestamp: Date.parse(result.publishedAt),
    value: value == null ? '' : String(value),
    headers: result.userProperties,
    qos: result.qos,
    retain: result.retain,
    messageId: result.messageId,
    size: result.size
  });

  if (mqttPublishedEvents.length > MQTT_ARCHIVE_LIMIT) {
    mqttPublishedEvents.splice(0, mqttPublishedEvents.length - MQTT_ARCHIVE_LIMIT);
  }
}

async function readJson(req) {
  const chunks = [];

  for await (const chunk of req) {
    chunks.push(chunk);
  }

  const raw = Buffer.concat(chunks).toString('utf8').trim();
  if (!raw) {
    return {};
  }

  return JSON.parse(raw);
}

function resolveBrokers(params, body = {}) {
  const value = body.brokers || params.get('brokers');
  const brokers = parseBrokers(value).length ? parseBrokers(value) : defaultBrokers;

  if (!brokers.length) {
    throw new Error('At least one Kafka broker is required.');
  }

  return brokers;
}

function assertTopic(topic) {
  if (!topic || typeof topic !== 'string' || !topic.trim()) {
    throw new Error('Topic is required.');
  }

  return topic.trim();
}

function normalizeHeaders(headers) {
  if (!headers || typeof headers !== 'object' || Array.isArray(headers)) {
    return undefined;
  }

  return Object.fromEntries(
    Object.entries(headers)
      .filter(([key]) => key && key.trim())
      .map(([key, value]) => [key.trim(), value == null ? '' : String(value)])
  );
}

async function withAdmin(brokers, action) {
  const admin = kafkaFor(brokers).admin();

  try {
    await admin.connect();
    return await action(admin);
  } catch (error) {
    error.brokers = brokers;
    throw error;
  } finally {
    await admin.disconnect().catch(() => {});
  }
}

async function health(req, res, params) {
  const brokers = resolveBrokers(params);
  const result = await withAdmin(brokers, async (admin) => {
    const [cluster, topics] = await Promise.all([
      admin.describeCluster(),
      admin.listTopics()
    ]);

    return {
      ok: true,
      brokers,
      clusterId: cluster.clusterId,
      controller: cluster.controller,
      brokerCount: cluster.brokers.length,
      topicCount: topics.filter((topic) => !topic.startsWith('__')).length
    };
  });

  json(res, 200, result);
}

async function topics(req, res, params) {
  const brokers = resolveBrokers(params);
  const includeInternal = params.get('includeInternal') === 'true';
  const result = await withAdmin(brokers, async (admin) => {
    const metadata = await admin.fetchTopicMetadata();
    const topicList = metadata.topics
      .filter((topic) => includeInternal || !topic.name.startsWith('__'))
      .sort((a, b) => a.name.localeCompare(b.name))
      .map((topic) => ({
        name: topic.name,
        partitions: topic.partitions.length,
        replicas: topic.partitions[0]?.replicas?.length || 0
      }));

    return {
      ok: true,
      brokers,
      topics: topicList
    };
  });

  json(res, 200, result);
}

async function topicOffsets(req, res, params) {
  const brokers = resolveBrokers(params);
  const topic = assertTopic(params.get('topic'));
  const result = await withAdmin(brokers, async (admin) => {
    const offsets = await admin.fetchTopicOffsets(topic);
    const partitions = offsets
      .sort((a, b) => Number(a.partition) - Number(b.partition))
      .map((offset) => {
        const low = BigInt(offset.low);
        const high = BigInt(offset.high);

        return {
          partition: offset.partition,
          low: offset.low,
          high: offset.high,
          messages: (high - low).toString()
        };
      });

    const totalMessages = partitions
      .reduce((total, partition) => total + BigInt(partition.messages), 0n)
      .toString();

    return {
      ok: true,
      topic,
      partitions,
      totalMessages
    };
  });

  json(res, 200, result);
}

async function kafkaTopicData(req, res, params) {
  const brokers = resolveBrokers(params);
  const topic = assertTopic(params.get('topic'));
  const controller = new AbortController();
  const abortRequest = () => controller.abort();
  const abortClosedResponse = () => {
    if (!res.writableEnded) {
      controller.abort();
    }
  };
  req.once('aborted', abortRequest);
  res.once('close', abortClosedResponse);
  let result;

  try {
    result = await readKafkaTopicData({
      kafka: kafkaFor(brokers),
      topic,
      limit: params.get('limit'),
      sort: params.get('sort'),
      partition: params.get('partition'),
      signal: controller.signal
    });
  } finally {
    req.off('aborted', abortRequest);
    res.off('close', abortClosedResponse);
  }

  if (controller.signal.aborted || res.destroyed) {
    return;
  }

  json(res, 200, {
    ok: true,
    system: 'kafka',
    brokers,
    topic,
    ...result
  });
}

async function createTopic(req, res, params) {
  const body = await readJson(req);
  const brokers = resolveBrokers(params, body);
  const topic = assertTopic(body.topic);
  const numPartitions = positiveInteger(body.partitions, 'Partitions');
  const replicationFactor = positiveInteger(body.replicationFactor, 'Replication factor');

  const result = await withAdmin(brokers, async (admin) => {
    const created = await admin.createTopics({
      waitForLeaders: true,
      topics: [{
        topic,
        numPartitions,
        replicationFactor
      }]
    });

    return {
      ok: true,
      created,
      topic,
      partitions: numPartitions,
      replicationFactor
    };
  });

  json(res, 200, result);
}

async function deleteTopic(req, res, params) {
  const body = await readJson(req);
  const brokers = resolveBrokers(params, body);
  const topic = assertTopic(body.topic || params.get('topic'));

  await withAdmin(brokers, async (admin) => {
    await admin.deleteTopics({
      topics: [topic],
      timeout: 30000
    });
  });

  json(res, 200, {
    ok: true,
    topic
  });
}

async function produce(req, res, params) {
  const body = await readJson(req);
  const brokers = resolveBrokers(params, body);
  const topic = assertTopic(body.topic);
  const producer = kafkaFor(brokers).producer({ allowAutoTopicCreation: true });
  const message = {
    key: body.key ? String(body.key) : null,
    value: body.value == null ? '' : String(body.value),
    headers: normalizeHeaders(body.headers)
  };

  if (body.partition !== '' && body.partition != null) {
    const partition = Number(body.partition);
    if (!Number.isInteger(partition) || partition < 0) {
      throw new Error('Partition must be a non-negative integer.');
    }
    message.partition = partition;
  }

  try {
    await producer.connect();
    const result = await producer.send({
      topic,
      acks: Number(body.acks ?? -1),
      messages: [message]
    });

    json(res, 200, {
      ok: true,
      topic,
      result
    });
  } catch (error) {
    error.brokers = brokers;
    throw error;
  } finally {
    await producer.disconnect().catch(() => {});
  }
}

function sse(res, event, payload) {
  res.write(`event: ${event}\n`);
  res.write(`data: ${JSON.stringify(payload)}\n\n`);
}

async function mqttHealth(req, res, params) {
  const broker = resolveMqttBroker(params);

  try {
    const result = await checkMqttConnection({
      url: broker,
      connectTimeout: 5000
    });
    json(res, 200, {
      ...result,
      system: 'mqtt',
      broker: result.url
    });
  } catch (error) {
    error.messagingSystem = 'mqtt';
    error.broker = broker;
    throw error;
  }
}

async function mqttPublish(req, res, params) {
  const body = await readJson(req);
  const broker = resolveMqttBroker(params, body);

  try {
    const result = await publishMqtt({
      url: broker,
      topic: body.topic,
      value: body.value,
      qos: body.qos,
      retain: body.retain,
      headers: body.headers,
      connectTimeout: 5000
    });
    rememberMqttPublishedEvent(broker, body.value, result);
    json(res, 200, {
      ...result,
      system: 'mqtt',
      broker: safeMqttBroker(broker)
    });
  } catch (error) {
    error.messagingSystem = 'mqtt';
    error.broker = broker;
    throw error;
  }
}

async function mqttTopicData(req, res, params) {
  const broker = safeMqttBroker(resolveMqttBroker(params));
  const topic = validateMqttPublishTopic(params.get('topic'));
  const limit = topicDataLimit(params.get('limit'));
  const messages = mqttPublishedEvents
    .filter((event) => event.broker === broker && event.topic === topic)
    .slice(-limit);
  const totalMessages = mqttPublishedEvents
    .filter((event) => event.broker === broker && event.topic === topic)
    .length;

  json(res, 200, {
    ok: true,
    system: 'mqtt',
    broker,
    topic,
    messages,
    totalMessages,
    truncated: totalMessages > messages.length,
    sessionOnly: true,
    archiveLimit: MQTT_ARCHIVE_LIMIT
  });
}

async function mqttConsume(req, res, params) {
  const broker = resolveMqttBroker(params);
  const topic = params.get('topic');
  let subscription;
  let closed = false;
  let closing;
  const close = async () => {
    if (closing) {
      return closing;
    }

    closed = true;
    clearInterval(keepAlive);
    closing = subscription?.close?.() || Promise.resolve();
    await closing.catch(() => {});
  };
  const keepAlive = setInterval(() => {
    if (!closed) {
      res.write(': ping\n\n');
    }
  }, 15000);
  keepAlive.unref();

  req.on('close', () => {
    close().catch(() => {});
  });

  res.writeHead(200, {
    'Content-Type': 'text/event-stream; charset=utf-8',
    'Cache-Control': 'no-cache, no-transform',
    Connection: 'keep-alive',
    'X-Accel-Buffering': 'no'
  });

  try {
    subscription = await openMqttSubscription({
      url: broker,
      topic,
      qos: params.get('qos'),
      clientId: params.get('clientId')?.trim() || undefined,
      clean: params.get('clean') !== 'false',
      sessionExpiryInterval: 86_400,
      connectTimeout: 5000,
      onReady(payload) {
        if (!closed) {
          sse(res, 'ready', {
            ...payload,
            system: 'mqtt',
            broker: safeMqttBroker(broker)
          });
        }
      },
      onMessage(message) {
        if (!closed) {
          sse(res, 'message', {
            ...message,
            system: 'mqtt',
            timestamp: Date.parse(message.receivedAt),
            headers: message.userProperties,
            partition: null,
            offset: message.messageId == null ? '' : String(message.messageId)
          });
        }
      },
      onError(error) {
        if (!closed) {
          sse(res, 'error', errorPayload(error, {
            system: 'mqtt',
            broker
          }));
          res.end();
          close().catch(() => {});
        }
      }
    });

    if (closed) {
      await subscription.close();
    }
  } catch (error) {
    error.messagingSystem = 'mqtt';
    error.broker = broker;
    if (!closed) {
      sse(res, 'error', errorPayload(error, {
        system: 'mqtt',
        broker
      }));
      res.end();
    }
    await close();
  }
}

function serializeHeaders(headers = {}) {
  return Object.fromEntries(
    Object.entries(headers).map(([key, value]) => [
      key,
      Buffer.isBuffer(value) ? value.toString('utf8') : String(value ?? '')
    ])
  );
}

async function consume(req, res, params) {
  const brokers = resolveBrokers(params);
  const topic = assertTopic(params.get('topic'));
  const groupId = params.get('groupId')?.trim() || `kafka-local-console-${Date.now()}`;
  const fromBeginning = params.get('fromBeginning') === 'true';
  const consumer = kafkaFor(brokers).consumer({
    groupId,
    allowAutoTopicCreation: false
  });

  let closed = false;
  const keepAlive = setInterval(() => {
    if (!closed) {
      res.write(': ping\n\n');
    }
  }, 15000);

  keepAlive.unref();

  req.on('close', () => {
    closed = true;
    clearInterval(keepAlive);
    consumer.disconnect().catch(() => {});
  });

  res.writeHead(200, {
    'Content-Type': 'text/event-stream; charset=utf-8',
    'Cache-Control': 'no-cache, no-transform',
    Connection: 'keep-alive',
    'X-Accel-Buffering': 'no'
  });

  try {
    await consumer.connect();
    await consumer.subscribe({ topic, fromBeginning });
    sse(res, 'ready', { ok: true, topic, groupId, fromBeginning });

    await consumer.run({
      eachMessage: async ({ topic: eventTopic, partition, message }) => {
        if (closed) {
          return;
        }

        sse(res, 'message', {
          topic: eventTopic,
          partition,
          offset: message.offset,
          timestamp: message.timestamp,
          key: message.key?.toString('utf8') || '',
          value: message.value?.toString('utf8') || '',
          headers: serializeHeaders(message.headers),
          size: message.size
        });
      }
    });
  } catch (error) {
    if (!closed) {
      sse(res, 'error', errorPayload(error, { brokers }));
      res.end();
    }
  } finally {
    clearInterval(keepAlive);
  }
}

async function staticFile(req, res, pathname) {
  const candidate = pathname === '/' ? '/index.html' : pathname;
  const decoded = decodeURIComponent(candidate);
  const normalized = normalize(decoded).replace(/^(\.\.[/\\])+/, '');
  const filePath = join(publicDir, normalized);

  if (!filePath.startsWith(publicDir)) {
    json(res, 403, { ok: false, error: 'Forbidden' });
    return;
  }

  try {
    const file = await readFile(filePath);
    const type = mimeTypes[extname(filePath)] || 'application/octet-stream';
    res.writeHead(200, { 'Content-Type': type });
    res.end(req.method === 'HEAD' ? undefined : file);
  } catch {
    json(res, 404, { ok: false, error: 'Not found' });
  }
}

async function router(req, res) {
  const url = new URL(req.url, `http://${req.headers.host}`);

  try {
    if (req.method === 'GET' && url.pathname === '/api/health') {
      await health(req, res, url.searchParams);
      return;
    }

    if (req.method === 'GET' && url.pathname === '/api/topics') {
      await topics(req, res, url.searchParams);
      return;
    }

    if (req.method === 'GET' && url.pathname === '/api/topic-offsets') {
      await topicOffsets(req, res, url.searchParams);
      return;
    }

    if (
      req.method === 'GET'
      && (url.pathname === '/api/kafka/topic-data' || url.pathname === '/api/topic-data')
    ) {
      await kafkaTopicData(req, res, url.searchParams);
      return;
    }

    if (req.method === 'POST' && url.pathname === '/api/topics') {
      await createTopic(req, res, url.searchParams);
      return;
    }

    if (req.method === 'DELETE' && url.pathname === '/api/topics') {
      await deleteTopic(req, res, url.searchParams);
      return;
    }

    if (req.method === 'POST' && url.pathname === '/api/produce') {
      await produce(req, res, url.searchParams);
      return;
    }

    if (req.method === 'GET' && url.pathname === '/api/consume') {
      await consume(req, res, url.searchParams);
      return;
    }

    if (req.method === 'GET' && url.pathname === '/api/mqtt/health') {
      await mqttHealth(req, res, url.searchParams);
      return;
    }

    if (req.method === 'POST' && url.pathname === '/api/mqtt/publish') {
      await mqttPublish(req, res, url.searchParams);
      return;
    }

    if (req.method === 'GET' && url.pathname === '/api/mqtt/consume') {
      await mqttConsume(req, res, url.searchParams);
      return;
    }

    if (req.method === 'GET' && url.pathname === '/api/mqtt/topic-data') {
      await mqttTopicData(req, res, url.searchParams);
      return;
    }

    if (req.method === 'GET' || req.method === 'HEAD') {
      await staticFile(req, res, url.pathname);
      return;
    }

    json(res, 405, { ok: false, error: 'Method not allowed' });
  } catch (error) {
    if (res.destroyed || res.writableEnded) {
      return;
    }
    json(res, 500, errorPayload(error, {
      brokers: defaultBrokers,
      system: error?.messagingSystem,
      broker: error?.broker
    }));
  }
}

const server = http.createServer(router);

server.listen(port, host, () => {
  console.log(`Local Messaging Console running at http://${host}:${port}`);
  console.log(`Default Kafka brokers: ${defaultBrokers.join(', ')}`);
  console.log(`Default MQTT broker: ${safeMqttBroker(defaultMqttBroker)}`);
});
