# Local Messaging Console

A small macOS-friendly Kafka and MQTT console for local development. It can create Kafka topics, publish and consume events with either messaging system, and browse topic data in the browser.

## Requirements

- Node.js 20 or newer
- Docker Desktop, if you want to run the included local Kafka and MQTT brokers

## Run

```bash
npm install
docker compose up -d kafka mqtt
npm start
```

Open `http://localhost:4173`.

The server binds to `127.0.0.1` by default. Set `HOST=0.0.0.0` only if you intentionally want another device on your network to reach it.

Kafka defaults to `localhost:9092`; MQTT defaults to `mqtt://localhost:1883`. Use the messaging-system selector in the app to switch between them.

## Use Your Own Brokers

```bash
KAFKA_BROKERS=localhost:9092 npm start
```

```bash
MQTT_BROKER=mqtt://localhost:1883 npm start
```

Both defaults can be supplied together. You can also change the active endpoint inside the app. MQTT URLs may use `mqtt://`, `mqtts://`, `ws://`, or `wss://`.

## Stop

Stop the app with `Ctrl+C`.

```bash
docker compose down
```

## What This Version Includes

- Kafka and MQTT connection checks
- Messaging-system selector that preserves each endpoint while switching
- Kafka topic list, creation, deletion, and partition/replication suggestions
- JSON or string event production
- Kafka key, partition, headers, and acknowledgement controls
- Three browser-persisted producer event slots (A, B, and C) per messaging system, broker, and topic
- Slot-specific updates and one-click restoration of complete Kafka or MQTT publish settings
- MQTT QoS 0/1/2, retained publishes, MQTT 5 user properties, and wildcard subscriptions
- Live Kafka or MQTT consumer stream
- Data tab with topic search, ordering, partition filtering for Kafka, page-size controls, and separate metadata, headers, and body views
- Draggable sidebar/detail pane widths with collapsible left and right panels
- Message detail view and local activity log

## Notes

Kafka Data reads a bounded, non-committing snapshot of retained topic records. MQTT brokers do not provide a standard historical topic log, so MQTT Data shows the latest 1,000 successful publishes made through this running console server; retained MQTT messages can also appear when a live subscription starts.

This is a local developer tool, not an enterprise Conduktor or AKHQ replacement. It does not yet include authentication UI, schema registry, ACLs, consumer group administration, or Kafka Connect management. The included Mosquitto configuration allows anonymous local access and should not be exposed outside a trusted development machine.
