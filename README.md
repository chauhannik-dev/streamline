# Streamline

A distributed real-time event streaming system built with Go, Server-Sent Events (SSE), and Redis Streams.

## Overview

Streamline is a server-to-client event delivery system. Producers publish events to topics, and Streamline delivers them in real time to subscribed clients over persistent HTTP connections using SSE.

```
Event Producer
      │
      │ HTTP POST
      ▼
┌───────────┐
│  Go API   │
└─────┬─────┘
      │
      ▼
┌──────────────┐
│ Redis Streams│
└──────┬───────┘
       │
  ┌────┴─────┐
  ▼          ▼
SSE Server  SSE Server
  │          │
  ▼          ▼
Client A   Client B
```

## Features

- **Real-time event delivery** via Server-Sent Events
- **Topic-based subscriptions** — clients subscribe to specific event topics
- **Multi-instance support** — horizontal scaling with Redis Streams as shared event infrastructure
- **Event replay** — clients reconnect with `Last-Event-ID` to recover missed events
- **Backpressure handling** — bounded per-client buffers with slow-consumer disconnection
- **Heartbeat-based connection management** — keeps long-lived connections alive through proxies
- **Graceful shutdown** — clean connection teardown on server stop

## API

### Publish an event

```http
POST /events
Content-Type: application/json

{
  "topic": "deployments",
  "type": "DEPLOYMENT_STARTED",
  "payload": {
    "service": "payments",
    "version": "v1.8.2"
  }
}
```

The payload can be any JSON value. The response is HTTP 200 with `{"status":"ok"}`.

### Subscribe to a topic

```http
GET /stream?topic=deployments
```

Returns a persistent `text/event-stream` connection:

```
id: 1727964000000-0
event: DEPLOYMENT_STARTED
data: {"service":"payments","version":"v1.8.2"}

```

On reconnect, send the last received `id` as the `Last-Event-ID` header to resume after that event. A new subscription without that header starts with live events.

### Health check

```http
GET /health
```

## Tech Stack

- **Go** — HTTP server, concurrency (goroutines, channels), connection management
- **Server-Sent Events** — real-time server-to-client transport
- **Redis Streams** — distributed event storage, ordering, and replay
- **Docker / Docker Compose** — multi-instance local deployment

## Running locally

Start Redis on port `6379`, then run the server with Go 1.25.

```bash
go run .
```

The server defaults to port `8080`. Set `REDIS_ADDR` or pass `-port` to change either address.

```bash
curl http://localhost:8080/health
curl -N 'http://localhost:8080/stream?topic=deployments'
```

## Running two instances with Docker Compose

```bash
docker compose up --build
```

The instances listen on ports `8080` and `8081` and share one Redis server. To check delivery across instances, subscribe on `8081` and publish to `8080` from another terminal.

```bash
curl -N 'http://localhost:8081/stream?topic=deployments'
```

```bash
curl http://localhost:8080/events \
  -H 'Content-Type: application/json' \
  -d '{"topic":"deployments","type":"DEPLOYMENT_STARTED","payload":{"service":"payments","version":"v1.8.2"}}'
```

## Testing

With Redis running at `REDIS_ADDR` (default `localhost:6379`), run `go test -race ./...`.
