const DEFAULT_PAGE_SIZE = 200;
const MAX_PAGE_SIZE = 1000;

function clampLimit(value, fallback = DEFAULT_PAGE_SIZE) {
  const parsed = Number(value);
  if (!Number.isInteger(parsed) || parsed < 1) {
    return fallback;
  }

  return Math.min(parsed, MAX_PAGE_SIZE);
}

function serializeHeaders(headers = {}) {
  return Object.fromEntries(
    Object.entries(headers).map(([key, value]) => [
      key,
      Buffer.isBuffer(value) ? value.toString('utf8') : String(value ?? '')
    ])
  );
}

function offsetRange(offset) {
  const low = BigInt(offset.low);
  const high = BigInt(offset.high);

  return {
    partition: Number(offset.partition),
    low: offset.low,
    high: offset.high,
    messages: (high - low).toString()
  };
}

function requestedPartition(value) {
  if (value === '' || value == null) {
    return null;
  }

  const partition = Number(value);
  if (!Number.isInteger(partition) || partition < 0) {
    throw new Error('Partition must be a non-negative integer.');
  }

  return partition;
}

function abortError() {
  const error = new Error('Kafka topic-data request was cancelled.');
  error.name = 'AbortError';
  return error;
}

function serializeMessage(topic, partition, message) {
  return {
    topic,
    partition: Number(partition),
    offset: message.offset,
    timestamp: message.timestamp,
    key: message.key?.toString('utf8') || '',
    value: message.value == null ? null : message.value.toString('utf8'),
    headers: serializeHeaders(message.headers),
    size: message.size
  };
}

function compareMessages(left, right, newestFirst) {
  const timeDelta = Number(left.timestamp || 0) - Number(right.timestamp || 0);
  if (timeDelta) {
    return newestFirst ? -timeDelta : timeDelta;
  }
  if (left.partition !== right.partition) {
    return newestFirst
      ? right.partition - left.partition
      : left.partition - right.partition;
  }

  const leftOffset = BigInt(left.offset);
  const rightOffset = BigInt(right.offset);
  if (leftOffset === rightOffset) {
    return 0;
  }

  return newestFirst
    ? (leftOffset > rightOffset ? -1 : 1)
    : (leftOffset < rightOffset ? -1 : 1);
}

export function normalizeTopicDataLimit(value) {
  return clampLimit(value);
}

export async function readKafkaTopicData({
  kafka,
  topic,
  limit,
  sort = 'oldest',
  partition,
  timeoutMs = 12000,
  idleMs = 750,
  signal
}) {
  if (signal?.aborted) {
    throw abortError();
  }

  const pageSize = clampLimit(limit);
  const newestFirst = sort === 'newest';
  const selectedPartition = requestedPartition(partition);
  const admin = kafka.admin();
  let offsets;

  try {
    await admin.connect();
    offsets = (await admin.fetchTopicOffsets(topic))
      .sort((left, right) => Number(left.partition) - Number(right.partition))
      .map(offsetRange);
  } finally {
    await admin.disconnect().catch(() => {});
  }

  if (signal?.aborted) {
    throw abortError();
  }

  const selectedOffsets = selectedPartition == null
    ? offsets
    : offsets.filter(({ partition: current }) => current === selectedPartition);
  if (selectedPartition != null && !selectedOffsets.length) {
    throw new Error(`Partition ${selectedPartition} does not exist for topic ${topic}.`);
  }

  const totalMessages = selectedOffsets
    .reduce((total, current) => total + BigInt(current.messages), 0n);
  if (totalMessages === 0n) {
    return {
      messages: [],
      partitions: offsets,
      totalMessages: '0',
      truncated: false,
      timedOut: false
    };
  }

  const activeOffsets = selectedOffsets.filter(({ low, high }) => low !== high);
  const ranges = new Map(activeOffsets.map((current) => [current.partition, current]));
  const remainingPartitions = new Set(activeOffsets.map(({ partition: current }) => current));
  const partitionCounts = new Map(activeOffsets.map(({ partition: current }) => [current, 0]));
  const capturedMessages = [];
  const consumer = kafka.consumer({
    groupId: `kafka-local-console-data-${Date.now()}-${Math.random().toString(16).slice(2)}`,
    allowAutoTopicCreation: false
  });
  let timedOut = false;
  let finish;
  let rejectRead;
  let settled = false;
  let acceptingMessages = false;
  let idleTimer;
  let removeCrashListener;
  const completed = new Promise((resolve, reject) => {
    finish = resolve;
    rejectRead = reject;
  });
  const settle = (error) => {
    if (settled) {
      return;
    }

    settled = true;
    clearTimeout(idleTimer);
    if (error) {
      rejectRead(error);
    } else {
      finish();
    }
  };
  const resetIdleTimer = () => {
    clearTimeout(idleTimer);
    idleTimer = setTimeout(() => settle(), Math.max(50, idleMs));
    idleTimer.unref?.();
  };
  const hardTimeout = setTimeout(() => {
    timedOut = true;
    settle();
  }, Math.max(1, timeoutMs));
  hardTimeout.unref?.();
  const handleAbort = () => settle(abortError());
  signal?.addEventListener('abort', handleAbort, { once: true });

  try {
    await consumer.connect();
    await consumer.subscribe({ topic, fromBeginning: true });

    if (consumer.events?.CRASH && typeof consumer.on === 'function') {
      const remove = consumer.on(consumer.events.CRASH, (event) => {
        settle(event?.payload?.error || new Error('Kafka topic-data consumer crashed.'));
      });
      if (typeof remove === 'function') {
        removeCrashListener = remove;
      }
    }

    const runPromise = consumer.run({
      autoCommit: false,
      eachBatchAutoResolve: false,
      partitionsConsumedConcurrently: Math.min(8, Math.max(1, activeOffsets.length)),
      eachBatch: async ({ batch, resolveOffset, heartbeat, isRunning, isStale, pause }) => {
        const currentPartition = Number(batch.partition);
        const range = ranges.get(currentPartition);
        if (
          settled
          || !acceptingMessages
          || !range
          || !remainingPartitions.has(currentPartition)
          || (typeof isRunning === 'function' && !isRunning())
          || (typeof isStale === 'function' && isStale())
        ) {
          return;
        }

        let count = partitionCounts.get(currentPartition) || 0;
        const high = BigInt(range.high);
        let reachedSnapshotEnd = false;

        for (const message of batch.messages) {
          const offset = BigInt(message.offset);
          if (offset >= high) {
            reachedSnapshotEnd = true;
            break;
          }

          capturedMessages.push(serializeMessage(batch.topic, currentPartition, message));
          count += 1;
          resolveOffset?.(message.offset);
          if (offset + 1n >= high) {
            reachedSnapshotEnd = true;
          }
          if (count >= pageSize || reachedSnapshotEnd) {
            break;
          }
        }

        partitionCounts.set(currentPartition, count);
        if (count >= pageSize || reachedSnapshotEnd) {
          remainingPartitions.delete(currentPartition);
          pause?.();
        }

        await heartbeat?.();
        if (!remainingPartitions.size) {
          settle();
        } else {
          resetIdleTimer();
        }
      }
    });

    consumer.pause?.([{ topic }]);
    await runPromise;
    activeOffsets.forEach((current) => {
      const low = BigInt(current.low);
      const high = BigInt(current.high);
      const start = newestFirst
        ? (high - BigInt(pageSize) > low ? high - BigInt(pageSize) : low)
        : low;
      consumer.seek?.({
        topic,
        partition: current.partition,
        offset: start.toString()
      });
    });
    acceptingMessages = true;
    consumer.resume?.([{ topic }]);

    await completed;
  } finally {
    clearTimeout(hardTimeout);
    clearTimeout(idleTimer);
    signal?.removeEventListener('abort', handleAbort);
    removeCrashListener?.();
    await consumer.stop().catch(() => {});
    await consumer.disconnect().catch(() => {});
  }

  const messages = capturedMessages
    .sort((left, right) => compareMessages(left, right, newestFirst))
    .slice(0, pageSize);

  return {
    messages,
    partitions: offsets,
    totalMessages: totalMessages.toString(),
    truncated: totalMessages > BigInt(messages.length),
    timedOut
  };
}
