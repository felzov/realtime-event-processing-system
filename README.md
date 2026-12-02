# realtime-event-processing-system

A small real-time event pipeline: an ingest API writes versioned `order.placed` events to a broker
(Apache Kafka, [ADR 0002](docs/adr/0002-broker-and-client-stack.md)), a consumer group validates
and deduplicates them, and per-store, per-minute order counts and revenue are kept in PostgreSQL
behind a query API.

The goal is explicit, tested failure behaviour (duplicates, consumer restarts, offsets, late and
poison events), not feature breadth.

## Status

All eight planned phases are built: the event contract, ingest, the consumer and its PostgreSQL
aggregates, late events, duplicates with restarts and rebalances, the dead-letter path with
replay, failure tests, and the documentation with measurements on one laptop. This is a learning
project run on one machine, not a production service.

- `POST /events` validates an event and answers `202` only after Kafka acknowledged it with
  `acks=all` ([ADR 0003](docs/adr/0003-ingest-acknowledgement.md)).
- The consumer applies each event to its per-minute aggregate in PostgreSQL, deduplicating by
  `event_id` in the same transaction, and commits the offset only after that transaction
  ([ADR 0004](docs/adr/0004-offsets-and-database.md)). A restarted consumer resumes at its
  committed offset, and consumers can join or leave the group while events arrive.
- An event counts only if it reached the API within `ALLOWED_LATENESS_S` (5 min) of its
  `occurred_at`, and the API rejects events from the future
  ([ADR 0005](docs/adr/0005-late-events.md)).
- Messages that are not counted, including events the database rejects, are kept in a
  `dead_letters` table with a reason code; a transient database error is retried a few times
  before the consumer stops; `make replay` publishes dead letters to the topic again
  ([ADR 0006](docs/adr/0006-dead-letters-and-replay.md)).
- `GET /stores/{store_id}/aggregates` reads the aggregates from PostgreSQL.
- These guarantees are tested against real Kafka and PostgreSQL, including a killed consumer, a
  database that refuses or cuts connections or loses the answer to a `COMMIT`, and a broker that
  hangs, cuts or refuses connections, through a small TCP fault proxy the tests run.
- `make measure` measures ingest latency, the consumer's drain rate and end-to-end freshness on the
  local stack.

Documentation:

- [Guarantees](docs/guarantees.md): each guarantee, how it is kept, the tests that prove it, and
  what breaks it; ordering, partitioning and assumptions
- [Limitations](docs/limitations.md), grouped by area
- [Troubleshooting](docs/troubleshooting.md): what each log line and exit status means, and what
  to do
- [Measurements](docs/measurements.md): one laptop's figures, how to reproduce them, their caveats
- [Architecture](docs/architecture.md): data flow, crash points, components
- [Architecture decision records](docs/adr/README.md)

## Development

Needs [uv](https://docs.astral.sh/uv/) (it installs Python 3.12 from `.python-version`).

```sh
make install                   # uv sync
uv run pre-commit install      # optional: lint, typecheck and secret scan on each commit
make check                     # lint + typecheck + unit tests, as CI runs them
make format                    # apply ruff formatting and fixes
```

Integration tests need Docker:

```sh
make up                        # Kafka 4.3.2 on 127.0.0.1:9092 and PostgreSQL 19 on 127.0.0.1:5432
make topics                    # declare orders.placed.v1 (6 partitions); safe to rerun
make db-migrate                # migrate event_pipeline to the latest revision; safe to rerun
make test-integration          # against those services: own test.* topics, event_pipeline_test DB
make down                      # stop; the data volumes are kept
```

PostgreSQL has two databases: `event_pipeline` and `event_pipeline_test`, which integration tests
use exclusively (they refuse any database whose name does not end in `_test`). The test database
is created only when the data volume is new (`docker/postgres-init/`). The password in
`compose.yaml` is a fixed local-development value; settings and their defaults are listed in
`.env.example`.

The schema comes from hand-written Alembic migrations in `migrations/`, each with a working
downgrade. `make db-migrate` applies them to the database in `DATABASE_URL`; the integration tests
migrate the test database themselves, down to an empty schema and back up. A new migration starts
from `make db-revision ID=0004 NAME="what it does"`, and `EXPECTED_REVISION` in
`src/event_pipeline/data/tables.py` must name the new head (a unit test checks it).

After pulling a change that adds a migration, run `make db-migrate` before starting the API or the
consumer. Until then `/ready` answers `migration_mismatch`, and the consumer stops, after
`DB_APPLY_ATTEMPTS` attempts, on the first message that needs what the migration adds (for 0003,
the first message it dead-letters); nothing is lost, and that message is redelivered when the
consumer is restarted after the migration. When deploying, migrate first, then replace the code:
`/ready` checks for exactly the revision the code expects, so API processes still running the old
code answer `migration_mismatch` until they are replaced, while their ingest and query paths, and
an old consumer, keep working. A migration must therefore never add a constraint the running code
can violate (a `NOT NULL` column without a default, a stricter `CHECK`): the old consumer would
get a class `23` error on every event and dead-letter them all as `database_rejected` instead of
stopping. They are kept, not lost, and can be replayed once the new code runs.

Integration tests create their own `test.<id>` topics and do not delete them; they stay in the
Kafka data volume until it is removed.

The broker refuses to create topics on first use, so `make topics` must run before anything
writes to `orders.placed.v1`.

## Running the pipeline

```sh
make up && make topics && make db-migrate
make run                       # the API: uvicorn on 127.0.0.1:8000; Ctrl+C stops it
make consumer                  # in a second terminal: the aggregating consumer; Ctrl+C stops it
curl -s 127.0.0.1:8000/ready   # {"status":"ready"} once Kafka, the topic and the database answer
```

Send an event that happened now, then read its window back (the consumer applies it within about
a second). The commands use GNU `date`; on macOS write `date -u -v-1H` and `date -u -v+1H`.

```sh
NOW=$(date -u +%Y-%m-%dT%H:%M:%SZ)
EVENT_ID=$(python3 -c 'import uuid; print(uuid.uuid4())')
curl -s -X POST 127.0.0.1:8000/events -H 'content-type: application/json' -d '{
  "event_id": "'"$EVENT_ID"'", "event_type": "order.placed", "schema_version": 1,
  "occurred_at": "'"$NOW"'", "source": "web-shop.checkout",
  "payload": {"order_id": "ord-1001", "store_id": "store-7", "amount_minor": 2599, "currency": "EUR"}}'
```

Wait a second for the consumer, then:

```sh
FROM=$(date -u -d '1 hour ago' +%Y-%m-%dT%H:%M:%SZ)
TO=$(date -u -d '1 hour' +%Y-%m-%dT%H:%M:%SZ)
curl -s "127.0.0.1:8000/stores/store-7/aggregates?from=$FROM&to=$TO"
# [{"window_start":"<this minute>","currency":"EUR","order_count":1,"revenue_minor":2599}]
```

Sending the same event again (same `EVENT_ID`) changes nothing: the consumer recognises its
`event_id`. Sending another event with the same `EVENT_ID` (a different amount, say) changes
nothing either, and the consumer logs `conflicting_duplicate`. An `occurred_at` more than
`ALLOWED_LATENESS_S` in the past is accepted but not counted, and the consumer logs `late_event`;
one more than `MAX_FUTURE_SKEW_S` (60 s) ahead is rejected with `422`. Timestamps in a query
string are RFC 3339; write a `+` offset as `%2B` (a bare `+` means a space in a URL) or use `Z`.

| Endpoint | Answer |
|----------|--------|
| `POST /events` | `202 {"event_id"}` after the broker acknowledged, late events included; `422` invalid event, or `out_of_range` at `occurred_at` for an event more than `MAX_FUTURE_SKEW_S` ahead of the server's clock; `413` body over 16 KiB, `503` not confirmed (retry with the same `event_id`), `500` otherwise |
| `GET /stores/{store_id}/aggregates?from=&to=[&currency=]` | `200` with the store's rows whose `window_start` is in `[from, to)`, sorted by window and currency, `[]` for an unknown store; `422 invalid_request` for a missing, invalid, repeated or unknown parameter or a range over `QUERY_MAX_RANGE_S` (24 h); `503 database_unavailable` if PostgreSQL does not answer in time |
| `GET /health` | `200` whenever the process serves HTTP; checks nothing else |
| `GET /ready` | `200` if the producer's poll thread is alive, the broker answers, the topic exists, and the database answers at the migration revision the code expects; `503 not_ready` otherwise. Each check is bounded while the other side responds: the broker by `READY_TIMEOUT_S` (2 s), the database by its own connect and statement timeouts derived from it, so a probe takes up to about 6 s with the defaults |

Settings come from environment variables or a local `.env` file (`src/event_pipeline/config.py`,
`.env.example`). The API starts even when Kafka or PostgreSQL is down; `/ready` reports it. On
shutdown it waits up to `PUBLISHER_CLOSE_TIMEOUT_S` (5 s) for delivery reports still outstanding.

The consumer process (`uv run python -m event_pipeline.consumer`, what `make consumer` runs) exits
`0` after SIGINT or SIGTERM with every applied event's offset committed, `1` after a failure (logged
once, without the error's message; the failed event is redelivered on restart), and `2` if stopping
takes longer than `CONSUMER_CLOSE_TIMEOUT_S` (10 s). A supervisor should run that command, not
`make`: `make` reports its own status when it receives a signal.

### Replaying dead letters

`make replay` (`uv run python -m event_pipeline.replay`) lists the dead letters read from
`EVENTS_TOPIC` that it would publish again, and publishes nothing. Add `--execute` to publish them:
each one's key, value and original `received_at` header go back to the topic, and the command waits
for the broker to confirm each one (ADR 0006, decision 7). The consumer then handles every copy like
any other message, so the replay changes no table itself.

```sh
make replay                                              # everything replayable, dry run
make replay ARGS="--reason late_event"                   # one reason (repeatable)
make replay ARGS="--event-id <uuid> --execute"           # one event, published
make replay ARGS="--since 2026-11-25T10:00:00Z --until 2026-11-25T11:00:00Z"
```

`--since` and `--until` select by when a message was dead-lettered, as `[since, until)`, and need an
explicit UTC offset (`Z`, or one such as `+01:00`). The output shows positions, reasons, event ids
and counts, never a key or a value.
Exit status: `0` when everything selected was published (or only listed); `1` when the broker did
not confirm a message or the database could not be read; `2` for invalid arguments. Running the
same replay again is safe: an event already counted is a duplicate the second time.

A replayed message that still fails is dead-lettered again at its new offset, and the old row stays.
Of the dead letters of one message (the same event id, key and value bytes, or for an
`invalid_event` the same key and value) a replay therefore publishes only the newest, and reports
how many older ones it left out; each run adds at most one dead letter per message that fails
again. Copies of one event with different content are each published. To leave out what an
earlier replay added, pass `--until` with the time that replay ran.

What to do per reason (`detail` says more, without values):

| `reason_code` | Cause | Replay |
|---------------|-------|--------|
| `late_event`, `future_event` | Received too long after, or before, `occurred_at` | Raise `ALLOWED_LATENESS_S` or `MAX_FUTURE_SKEW_S`, restart the consumer, then replay. Under the same limits it is dead-lettered again. |
| `database_rejected` | PostgreSQL refused the values (SQLSTATE class `22`/`23` and constraint in `detail`), or a migration ahead of the code | Fix the cause (code or migration), then replay. |
| `invalid_event` | The value broke the contract (violation codes in `detail`) | Fix the sender. A replay fails the same way unless the contract code changed. |
| `invalid_received_at` | No valid `received_at` header: written by something other than the ingest API | Send it through `POST /events`. A replay sends the header as stored and fails again. |
| `conflicting_duplicate` | An `event_id` reused for different content; the first copy is counted | Refused: replaying would only conflict again. Ask the sender. |

## Limitations

The full list, grouped by area, is in [docs/limitations.md](docs/limitations.md). In short:

- Local use only: no authentication or rate limiting, plaintext connections, one broker with
  replication factor 1, one API process; two consumers in a group are tested, larger groups not.
- No client-side socket timeout: a database that hangs (rather than refusing connections) holds
  the consumer until the operating system gives up on the socket, minutes; a broker that hangs
  holds the consumer's offset commit for as long as it hangs. Nothing is lost or counted twice
  meanwhile.
- `ALLOWED_LATENESS_S` and `MAX_FUTURE_SKEW_S` are assumptions; nothing reports whether a window
  is final, and a replay can only add to the aggregates.
- `processed_events` and `dead_letters` are never pruned, and dead letters have no API.
- The [measurements](docs/measurements.md) come from one laptop: they are not a capacity.
