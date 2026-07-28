# Local Kafka Console

A small macOS-friendly Kafka console for local development. It connects to a Kafka broker, creates topics, produces events, and consumes messages live in the browser.

## Requirements

- Node.js 20 or newer
- Docker Desktop, if you want to run the included local Kafka broker

## Run

```bash
npm install
docker compose up -d kafka
npm start
```

Open `http://localhost:4173`.

The server binds to `127.0.0.1` by default. Set `HOST=0.0.0.0` only if you intentionally want another device on your network to reach it.

## Use Your Own Kafka Broker

```bash
KAFKA_BROKERS=localhost:9092 npm start
```

You can also change the broker field inside the app.

## Stop

Stop the app with `Ctrl+C`.

```bash
docker compose down
```

## What This Version Includes

- Broker health check
- Topic list and topic creation
- JSON or string event production
- Optional key, partition, headers, and acks
- Three browser-persisted producer event slots (A, B, and C) per broker and topic
- Slot-specific updates and one-click restoration of body, headers, topic, key, partition, format, and acks
- Live consumer stream with group ID and "from beginning"
- Message detail view and local activity log

## Notes

This is a local developer tool, not an enterprise Conduktor replacement. It does not yet include authentication, schema registry, ACLs, consumer group admin, or Kafka Connect management.
