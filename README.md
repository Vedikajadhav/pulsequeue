# PulseQueue

A Kafka-inspired message queue built with FastAPI, PostgreSQL and Redis.
It is a learning project: a single PostgreSQL database is the source of truth.

## Features

- Topics with stable key-based partition assignment
- Consumer groups: every group receives every message
- Concurrent consumers within a group, using `FOR UPDATE SKIP LOCKED`
- Visibility timeout: messages from crashed consumers are redelivered
- Retries with exponential backoff (2s, 4s), then dead letter after 3 attempts
- Idempotent publishing per topic
- Redis cache-aside for consumer group lookup, with PostgreSQL fallback

## Architecture

```mermaid
flowchart LR
    P[Producer] --> A[FastAPI]
    C[Consumer] <--> A
    A <--> DB[(PostgreSQL)]
    A <--> R[(Redis cache)]
```

## Message lifecycle (per consumer group)

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> processing: consume
    processing --> consumed: ack success
    processing --> pending: ack failure (backoff)
    processing --> processing: timeout, claimed again
    processing --> dead: attempts exhausted
```

## Design decisions

| Decision | Reason | Trade-off |
|---|---|---|
| One `deliveries` row per group and message | Groups progress independently and can retry one message | Writes grow with the number of groups |
| `SKIP LOCKED` | Consumers do not block each other | Ordering is not guaranteed across consumers or retries |
| Receipt per claim | A late consumer cannot ack a message someone else now holds | Clients must send the receipt back |
| At-least-once delivery | No message is lost when a consumer crashes | Consumers must tolerate duplicates |

## Run

```bash
docker compose up --build
```

API: http://localhost:8001/docs

## API

| Method | Path | Body |
|---|---|---|
| POST | `/api/v1/topics` | `{"name": "payments", "partition_count": 3}` |
| GET | `/api/v1/topics` | |
| POST | `/api/v1/topics/{name}/publish` | `{"payload": {"amount": 10}, "idempotency_key": "pay-001"}` |
| POST | `/api/v1/topics/{name}/consume` | `{"group_name": "billing", "max_messages": 10}` |
| POST | `/api/v1/messages/ack` | `{"message_id": "...", "group_name": "billing", "receipt": "...", "success": true}` |
| GET | `/api/v1/topics/{name}/dead-letters` | |

## Test

With PostgreSQL and Redis running and `.env` copied from `.env.example`:

```bash
pip install -r requirements-dev.txt
pytest
```

## Limitations

- No authentication
- Old messages are never deleted
- Consumers cannot subscribe to a specific partition
- A new group copies the whole topic history in one transaction
