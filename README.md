# realtime-event-processing-system

[![CI](https://github.com/felzov/realtime-event-processing-system/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/felzov/realtime-event-processing-system/actions/workflows/ci.yml)

A small real-time event pipeline: an API takes `order.placed` events, Kafka carries them, and a
consumer keeps per-store, per-minute order counts and revenue in PostgreSQL. An event is
acknowledged only after Kafka has it, never counted twice however often it is delivered, and an
offset is committed only after the database has the event's effect.

> **Status: all eight planned phases are done.** A portfolio project that runs on one machine with
> Docker Compose. Not production-ready: no authentication, plaintext connections, one broker. The
> goal is explicit, tested failure behaviour, not feature breadth; the use case (operational
> analytics for small teams) is a hypothesis that has not been validated. All data is synthetic.

**Stack:** Python 3.12+, FastAPI, Pydantic v2, Apache Kafka 4.3.2 (KRaft) with `confluent-kafka`,
SQLAlchemy 2, PostgreSQL 19, Alembic, pytest, Ruff, mypy, uv, Docker Compose, GitHub Actions.

## Documentation

| Page | What it covers |
|------|----------------|
| [Guarantees](docs/guarantees.md) | Each guarantee, how it is kept, the tests that prove it, and what breaks it |
| [Architecture](docs/architecture.md) | Data flow, crash points, components |
| [API and processes](docs/api.md) | Every endpoint and its answers, settings, the consumer's exit statuses |
| [Replaying dead letters](docs/replay.md) | `make replay`, and what to do for each reason a message was not counted |
| [Troubleshooting](docs/troubleshooting.md) | What each log line and exit status means, and what to do |
| [Measurements](docs/measurements.md) | Ingest latency, drain rate and freshness on one laptop, and how to reproduce them |
| [Development](docs/development.md) | Tools, integration tests, databases, migrations and deploy order |
| [Known limitations](docs/limitations.md) | What the project does not do, by area |
| [Decisions](docs/adr/README.md) | Six ADRs |

## Architecture

```mermaid
flowchart LR
    Client -->|POST /events| API[FastAPI API]
    API -->|acks=all, key store_id| Topic[(Kafka topic<br/>orders.placed.v1<br/>6 partitions)]
    Topic --> Consumer[Consumer group]
    Consumer -->|one transaction per event,<br/>then the offset commit| DB[(PostgreSQL<br/>order_aggregates<br/>processed_events<br/>dead_letters)]
    Client -->|GET /stores/…/aggregates| API
    API -->|reads| DB
    DB -->|dead_letters| Replay[make replay]
    Replay -->|publish again| Topic
```

- **One partition key, `store_id`:** a store's events stay in order; nothing assumes order across
  partitions.
- **The database is the source of truth.** The consumer records each `event_id` in the same
  transaction as the aggregate change, so a redelivered event is recognised and changes nothing.
- **Nothing is silently dropped.** A message that cannot be counted goes to a `dead_letters` table
  with a reason code, and `make replay` sends it through the topic again once the cause is fixed.

## What it guarantees

- **Acknowledged means written.** `POST /events` answers `202` only after Kafka confirmed the write
  with `acks=all`; `503` when the write was not confirmed, and a retry with the same `event_id` is
  counted once.
- **At-least-once delivery, counted once.** A duplicate `event_id` never changes an aggregate
  twice, after a crash, a restart, a rebalance or a replay.
- **Offset after commit.** A consumer commits an offset only after the transaction holding that
  event's effect has committed; a crash at any point loses nothing.
- **Event time decides the window.** An event counts only if it reached the API within
  `ALLOWED_LATENESS_S` (5 min) of its `occurred_at`; one more than 60 s in the future is refused.
- **A poison event never blocks a partition.** It is stored with a reason code and the partition
  moves on; a transient database error is retried, and a bug stops the consumer without committing.
- **Tested against failures** with real Kafka and PostgreSQL: a killed consumer, a database that
  refuses or cuts connections or loses the answer to a `COMMIT`, and a broker that hangs, cuts or
  refuses connections, through a small TCP fault proxy the tests run.

## Getting started

Requires Docker, [uv](https://docs.astral.sh/uv/) (it installs Python 3.12) and GNU Make; the
walk-through below also uses `curl` and `python3`. The
defaults match `compose.yaml`, so no `.env` is needed; the settings are listed in `.env.example`.

```bash
make install           # uv sync
make up                # Kafka on 127.0.0.1:9092, PostgreSQL on 127.0.0.1:5432
make topics            # declare orders.placed.v1 (6 partitions); safe to rerun
make db-migrate        # apply the migrations; safe to rerun
make run               # the API on http://127.0.0.1:8000; Ctrl+C stops it
make consumer          # in a second terminal: the aggregating consumer; Ctrl+C stops it
make check             # lint, typecheck and unit tests, as CI runs them
make test-integration  # against the running Kafka and PostgreSQL
make measure           # ingest latency, drain rate and freshness on this machine
```

## Try it

With `make run` and `make consumer` going, check that the API sees Kafka, the topic and the
database:

```bash
curl -s 127.0.0.1:8000/ready
# {"status":"ready"}
```

Send an event that happened now. The commands use GNU `date`; on macOS write `date -u -v-1H` and
`date -u -v+1H`.

```bash
NOW=$(date -u +%Y-%m-%dT%H:%M:%SZ)
EVENT_ID=$(python3 -c 'import uuid; print(uuid.uuid4())')
EVENT='{"event_id": "'"$EVENT_ID"'", "event_type": "order.placed", "schema_version": 1,
  "occurred_at": "'"$NOW"'", "source": "web-shop.checkout",
  "payload": {"order_id": "ord-1001", "store_id": "store-7", "amount_minor": 2599, "currency": "EUR"}}'
curl -s -X POST 127.0.0.1:8000/events -H 'content-type: application/json' -d "$EVENT"
# {"event_id":"<EVENT_ID>"}
```

Wait a second for the consumer, then read the store's windows for the last hour:

```bash
FROM=$(date -u -d '1 hour ago' +%Y-%m-%dT%H:%M:%SZ)
TO=$(date -u -d '1 hour' +%Y-%m-%dT%H:%M:%SZ)
curl -s "127.0.0.1:8000/stores/store-7/aggregates?from=$FROM&to=$TO"
# [{"window_start":"<this minute>","currency":"EUR","order_count":1,"revenue_minor":2599}]
```

Send the same event again: it is accepted, and the counts do not change.

```bash
curl -s -X POST 127.0.0.1:8000/events -H 'content-type: application/json' -d "$EVENT"
curl -s "127.0.0.1:8000/stores/store-7/aggregates?from=$FROM&to=$TO"
# the same row: order_count 1, revenue_minor 2599
```

Send an event that happened ten minutes ago, past `ALLOWED_LATENESS_S`: the API accepts it, the
consumer logs `late_event` and dead-letters it, and the counts do not change. A dry run of the
replay lists it:

```bash
LATE=$(date -u -d '10 minutes ago' +%Y-%m-%dT%H:%M:%SZ)
LATE_ID=$(python3 -c 'import uuid; print(uuid.uuid4())')
curl -s -X POST 127.0.0.1:8000/events -H 'content-type: application/json' -d '{
  "event_id": "'"$LATE_ID"'", "event_type": "order.placed", "schema_version": 1,
  "occurred_at": "'"$LATE"'", "source": "web-shop.checkout",
  "payload": {"order_id": "ord-1002", "store_id": "store-7", "amount_minor": 1000, "currency": "EUR"}}'
make replay ARGS="--event-id $LATE_ID"
# 1 dead letter(s) from orders.placed.v1 would be published:
#   partition <p> offset <o> late_event, event <LATE_ID>, dead-lettered <time>
```

Every endpoint and its answers are in [docs/api.md](docs/api.md); what to do with each kind of
dead letter is in [docs/replay.md](docs/replay.md).

## License

[MIT](LICENSE)
