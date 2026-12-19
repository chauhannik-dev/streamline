# Streamline

Streamline delivers topic-based events over Server-Sent Events (SSE). Go servers share Redis Streams for live delivery and replay. Streams send heartbeats, disconnect slow subscribers, and close cleanly on shutdown.

## Run with Docker

Install Docker with Compose, then run this from the repository root.

```bash
docker compose up --build -d
docker compose ps
```

The two replicas listen on ports `8080` and `8081` and share one Redis instance.

```mermaid
flowchart LR
    Producer -->|"POST /events"| A["Streamline :8080"]
    A -->|Writes events| Redis[("Redis Streams")]
    Redis -->|Reads by topic| A
    Redis -->|Reads by topic| B["Streamline :8081"]
    A -->|SSE| ClientA[Client A]
    B -->|SSE| ClientB[Client B]
```

## Endpoints

| Method and path | What it does |
| --- | --- |
| `POST /events` | Publishes a `topic`, `type`, and JSON `payload`. Returns `{"status":"ok"}`. |
| `GET /stream?topic=deployments` | Opens an SSE stream for one topic. Send `Last-Event-ID` to replay events after that ID. |
| `GET /health` | Returns `200 OK` when the HTTP server is running. |

To try delivery across replicas, subscribe in one terminal and publish in another.

```bash
curl -N 'http://localhost:8081/stream?topic=deployments'
```

```bash
curl -fsS http://localhost:8080/events \
  -H 'Content-Type: application/json' \
  -d '{"topic":"deployments","type":"DEPLOYMENT_STARTED","payload":{"service":"payments"}}'
```

The stream returns an event ID, the event type, and the JSON payload. On reconnect, the client can use the last ID it received to catch up.

```mermaid
sequenceDiagram
    participant Client
    participant Streamline
    Client->>Streamline: GET /stream?topic=deployments with Last-Event-ID
    Streamline-->>Client: Missed events in order
    Streamline-->>Client: New events as they arrive
```

Stop the stack with `docker compose down`.

## Run locally

Start Redis on port `6379` and run `go run .` with Go 1.25. Use `REDIS_ADDR` to point to another Redis instance. Run the integration tests with `go test -race ./...`.
