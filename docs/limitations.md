# Limitations

What this pipeline does not do, or does only within limits. Each item was either tested or is
stated as untested; the [guarantees](guarantees.md) say what does hold, and with which tests. This
is a learning project run on one machine, not a production service.

## Deployment and scale

- No authentication or rate limiting, and the broker and database connections are plaintext:
  local use only.
- One broker with replication factor 1: an event the broker acknowledged is written by one broker
  and not flushed to disk, so a host crash can lose it (ADR 0002). A clean restart of the broker
  process should keep it, but that is not tested.
- One API process holds one producer; running several is untested. Two consumers in one group
  have been tested (one joining and one leaving while events arrive); larger groups have not.
- `compose.yaml`'s second Kafka listener, `FAULTABLE` (127.0.0.1:9094, advertised as
  127.0.0.1:19094), exists for the fault tests only: without the test proxy nothing listens on
  19094, and a client given that address cannot connect.

## Ingest and readiness

- `/ready` does not detect a fatal producer error (ADR 0003, limitations), and an outage logs one
  warning per probe. A database outage takes ingest out of rotation too: one process serves both.

## Broker and consumer group

- A broker that stops answering (rather than refusing connections) is bounded at ingest: `503`
  after about `KAFKA_DELIVERY_TIMEOUT_MS` + 1 s. In the consumer it is not: the synchronous offset
  commit waits as long as the broker hangs. The session expires meanwhile; when the broker answers,
  the commit is refused, logged as a WARNING, and the event is redelivered as a duplicate (ADR 0004,
  phase 7 update). Nothing is lost or counted twice, but nothing progresses either. A broker that
  refuses connections (a restart) for longer than `CONSUMER_SESSION_TIMEOUT_MS` while an offset
  commit is waiting stops the consumer (status `1`, offset not committed: `_WAIT_COORD`), so it
  needs a supervisor to restart it; a shorter refusal is waited out. That holds when librdkafka
  noticed the refusal before sending the commit, the usual order. A commit already in flight
  waits for the broker instead, as under a hang, with no bound while the refusal lasts. A refusal
  while the consumer is idle in `poll()` is not tested.
- A killed consumer (SIGKILL, a crash, a lost machine) keeps its partitions until
  `CONSUMER_SESSION_TIMEOUT_MS` runs out: 45 s by default, measured. Lowering it moves them sooner,
  but evicts a consumer that misses heartbeats that long while alive, and at 6000 librdkafka's
  default heartbeat interval (3 s) is half the session rather than the usual third. The setting
  accepts 6000 to 1800000, the broker's default `group.min/max.session.timeout.ms`; a broker
  configured otherwise is not followed.
- An offset commit refused because the group's membership changed (a rebalance or an eviction:
  `ILLEGAL_GENERATION`, `UNKNOWN_MEMBER_ID`, `REBALANCE_IN_PROGRESS`) is logged as a WARNING and the
  consumer goes on; the event may be redelivered and is then counted as a duplicate (ADR 0004,
  decision 10). Exceeding `CONSUMER_MAX_POLL_INTERVAL_MS` still stops the consumer (status `1`).
  Such a refusal is not retried: the partition's offset stays behind until its next message is
  committed, or until a restart redelivers from it. A group that keeps rebalancing can keep offsets
  behind for long (the aggregates stay correct, restarts redeliver more), and shows it only as
  repeated WARNINGs.
- Every consumer of a group must use the same assignment strategy (`cooperative-sticky` since
  phase 5): stop consumers started from an older version before starting this one, or it stops
  with `INCONSISTENT_GROUP_PROTOCOL`.
- Stopping the consumer during an event slower than `CONSUMER_CLOSE_TIMEOUT_S` ends with status `2`
  and that event rolled back; it is redelivered on restart.

## Database

- The database's timeouts are enforced by PostgreSQL: a server that stops answering after
  accepting a connection (or a network that drops packets) holds a `/ready` probe, a query or the
  consumer until the operating system gives up on the socket, minutes rather than seconds. There is
  no client-side socket timeout: against a server that hangs, TCP keepalives would not help either,
  since the server's kernel still acknowledges the packets; only a deadline in the client would,
  and psycopg's synchronous API has none.
- An event the database rejects (SQLSTATE class `22` or `23`, for example revenue past the 64-bit
  limit) is dead-lettered as `database_rejected`, with the error's classes and SQLSTATE as detail,
  and the next message on its partition is processed. A class `22` or `23` error caused by a bug in
  this project's SQL is dead-lettered the same way rather than stopping the consumer.
- Any other database error (no connection, a timeout, a lock wait cut off by the statement
  timeout, a missing column before `make db-migrate`) is retried up to `DB_APPLY_ATTEMPTS` times
  (default 3, pausing 0.5 s, then 1 s, at most 2 s), each failed attempt but the last logged as a
  WARNING; the last is the ERROR stop line. If
  every attempt fails, or a stop is requested during a pause, the consumer stops with status `1`
  without committing the offset, and a restart reads the message again. The same holds for writing
  a dead letter, except that a class `22` or `23` error there is a bug and stops the consumer at
  once.
- With retries, one message can take up to 183 s of database time with the default timeouts (two
  transactions, each up to three attempts of 30 s, plus the pauses). `CONSUMER_MAX_POLL_INTERVAL_MS`
  must be at least twice that, so its default is 600 s, not librdkafka's 300 s: a consumer stuck in
  a bug outside the database is removed from its group only after 10 minutes. While it retries, a
  consumer does not poll, so a rebalance (a consumer joining or leaving) waits for it, up to that
  long.
- An error psycopg raises itself without a SQLSTATE other than a connection error (for example, a
  value it cannot send) is a bug: the consumer stops at once, without retrying. So does any
  exception that is not a database error. The offset is not committed, so a restart reads the same
  message and stops again. Every partition the consumer holds stops with it, and in a group the
  message's partition moves to the next consumer, which stops the same way, until the code is fixed
  (ADR 0006, decision 6).

## Late events and windows

- A replay classifies old messages under the limits in force at the time. Into the same database it
  can only add: raising the limits and replaying counts events skipped before, but lowering them
  never removes events already counted, because the aggregates are incremental and nothing
  recomputes a window.
- Nothing reports whether a window is final. By ADR 0005 a window ending at `W_end` no longer
  changes once ingest time passes `W_end + ALLOWED_LATENESS_S` and the consumer has caught up.
- The consumer trusts the `received_at` header: anyone who can write to the topic can set it.
- `ALLOWED_LATENESS_S` (300 s) and `MAX_FUTURE_SKEW_S` (60 s) are assumptions, not measured delays.
- The API and the consumer read `MAX_FUTURE_SKEW_S` each from their own settings. Run with
  different values, an event the API accepted can be dead-lettered as `future_event`, or one the
  consumer would accept can be refused with `422`.

## Duplicates

- An `event_id` reused for different content is only logged (`conflicting_duplicate`, with the
  `event_id`, partition and offset): the first applied copy stays counted and nobody tells the
  sender. "Different" compares the parsed event (`received_at` excluded, `occurred_at` as a UTC
  instant to the microsecond), so a future `schema_version` 2 copy of a version 1 event would be
  reported as a conflict, and so would every earlier event after a change to how the fingerprint is
  computed. Events recorded before migration `0002` (or by code from before it) have no
  fingerprint; a reused `event_id` of one of those is a plain duplicate.

## Dead letters and replay

- Invalid messages, late events, events from the future, messages without a valid `received_at`
  header and conflicting duplicates are written to the `dead_letters` table (the message as it was
  read, a reason code and a detail without values) before their offset is committed, and logged
  with a WARNING (ADR 0006). Only the `received_at` header is kept. Nothing deletes dead letters,
  and there is no API to read them: it takes a SQL query.
- `processed_events` grows by one row per event and `dead_letters` by one per message not counted;
  neither is ever pruned (ADR 0006, decision 8). Deleting old dead letters is a manual `DELETE`.
- A dead letter is not marked as replayed, so every replay with the same selection publishes it
  again (harmless once counted: the consumer drops the duplicate). A replay loads every selected
  dead letter into memory before publishing.
- Dead letters are keyed by topic, partition and offset. Recreating the topic restarts its offsets,
  so a new message at a position already in `dead_letters` would not be recorded; recreating the
  topic is not supported.
- Rebuilding every aggregate from the topic (emptying `order_aggregates` and `processed_events`,
  then reading with a new consumer group) works only for the topic's retention, 7 days, and its
  steps are destructive, so it is not scripted. A replay can only add to the aggregates.

## Query API

- A query answers at most one row per minute window and currency, 1440 windows per currency for
  the 24 h maximum; the number of currencies is not capped. `revenue_minor` is a JSON integer:
  JavaScript clients lose precision above 2^53.

## Logging

- The app's own `INFO` log lines are not shown under `make run` (no logging configuration yet);
  warnings and errors are. The consumer logs at `INFO`.
- Database errors are logged by class and SQLSTATE only, never by message (it can repeat stored
  values). A refused connection, a wrong password and a missing database therefore all log the
  same line, `OperationalError OperationalError`, and answer `503`: the log does not tell a
  misconfiguration from an outage.

## Performance

- The only figures are from one laptop running Kafka, PostgreSQL, the API, the consumer and the
  measuring client at once, with the default settings and nothing tuned
  ([measurements](measurements.md)). They are not a capacity. Several API processes, several
  consumers and concurrent clients were not measured.
