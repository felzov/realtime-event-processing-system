# Troubleshooting

What a log line or an exit status means, and what to do about it. Every line quoted here is
printed by this project's code; `<...>` marks the parts that vary. The text after a Kafka error
name in parentheses is librdkafka's own. Errors from the database are always shown by class and
SQLSTATE only, never by message, because a message can repeat stored values.

The consumer (`make consumer`) logs at `INFO` and above. The API under `make run` shows only
`WARNING` and above from this project ([limitations](limitations.md#logging)). Neither prints an
event's contents.

## The consumer

### Exit status

| Status | Last line | Meaning |
|--------|-----------|---------|
| `0` | `stopped` | Stopped on SIGTERM or SIGINT after finishing its current event. |
| `1` | `stopped after a failure` | Stopped on an error, without committing the offset of the message it was on; a restart reads that message again. The `ERROR` line before it says why (below). |
| `2` | `did not stop within <seconds> s; exiting` | Stopping took longer than `CONSUMER_CLOSE_TIMEOUT_S`: after a stop request (the current event, or leaving the group, did not finish in time), or after a failure (leaving the group hung, for example with the broker unreachable; the stop line, or `consumer failed: …` for a failure outside the loop, comes first and `stopped after a failure` never does). A transaction still open is rolled back, and the event whose offset was not committed is read again on restart. |

A supervisor that restarts the consumer is assumed: nothing in this project restarts it.

### Reading the stop line

Every failure inside the poll loop ends with one `ERROR` line:

```text
consumer stopping: <error> at partition <p> offset <o> event <event_id> (<file>:<line> in <function>); offset commit not confirmed
```

- `<error>` takes one of four forms: a database error's classes and SQLSTATE
  (`OperationalError OperationalError`, `ProgrammingError UndefinedColumn sqlstate=42703`),
  `KafkaException <NAME> (<librdkafka text>)`, `OffsetCommitError <text>`, or a bare class name.
  The tables below say which are transient or expected. A bare class name not listed there (other
  than the pool's `TimeoutError`) is a bug.
- `offset None event None` means it failed before reading a message (joining the group, a missing
  topic); `event None` with an offset means the message was not a valid event.
- `(<file>:<line> in <function>)` is the innermost frame in this project's code.
- Two suffixes can follow. `; apply failed 3 of 3 attempts` (or `dead letter failed …`) means a
  transient database error outlasted `DB_APPLY_ATTEMPTS`; `…, and a stop was requested before the
  next` means SIGTERM arrived during a pause. `; it was being dead-lettered as <reason>` means it
  failed while recording a dead letter.

A failure outside the loop (subscribing, for example) is logged as
`consumer failed: <error> (<where>)` instead, also with status `1`. `<where>` is
`<file>:<line> in <function>`, or `outside event_pipeline` when no frame of this project's code
raised it, or `no traceback`.

### The stop line names a database error

| `<error>` | Cause | Action |
|-----------|-------|--------|
| `OperationalError OperationalError`, after `apply failed 3 of 3 attempts` | No connection: PostgreSQL is down, the password or database name in `DATABASE_URL` is wrong, or the database does not exist. They all look the same in the log. | `make up`; check `DATABASE_URL` (by hand: `psql`). Restart; the event is read again. |
| `ProgrammingError UndefinedColumn sqlstate=42703` or `UndefinedTable sqlstate=42P01` | The database is behind the code: a migration is missing. | `make db-migrate`, then restart. |
| `OperationalError QueryCanceled sqlstate=57014` | A statement ran past `DB_STATEMENT_TIMEOUT_MS`, usually waiting for a lock another session holds. | Find the blocking session (`pg_stat_activity`, `pg_blocking_pids`), end it, restart. |
| `TimeoutError`, after `apply failed 3 of 3 attempts` | SQLAlchemy's pool had no free connection within `DB_POOL_TIMEOUT_S`. It is retried like a lost connection. | Restart. The consumer uses one connection at a time, so if it repeats, look for what holds the pool's connections. |
| A class name without a SQLSTATE that is not `OperationalError` or `InterfaceError` (or the pool's `TimeoutError`, above), or no database class at all (`TypeError`, `KeyError`, …) | A bug in this project. It is not retried and not dead-lettered (ADR 0006, decision 6). | The same message stops every restart, and every partition the consumer holds with it. Fix the code. |

Before it gives up, each failed attempt but the last is a `WARNING`:

```text
apply failed at partition <p> offset <o> event <event_id> (attempt <n> of <attempts>): <error>; retrying in <seconds> s
```

A few of these that end without a stop line mean the error cleared (a lock released, a restart of
PostgreSQL) and the event was applied once.

A migration **ahead** of the code (a column it does not know, a stricter constraint) is different:
PostgreSQL rejects the values (SQLSTATE class `22` or `23`), so nothing stops. Every event is
dead-lettered instead, each with a line like:

```text
event <event_id> skipped at partition <p> offset <o>: database_rejected, IntegrityError NotNullViolation sqlstate=23502
```

Deploy the matching code, then replay them: `make replay ARGS="--reason database_rejected"` lists
them, and adding `--execute` publishes them ([replaying dead letters](replay.md)).

### The stop line names a Kafka error

| `<error>` | Cause | Action |
|-----------|-------|--------|
| `KafkaException UNKNOWN_TOPIC_OR_PART (Subscribed topic not available: <topic>: …)` | The topic in `EVENTS_TOPIC` does not exist; auto-create is off. | `make topics`, or fix `EVENTS_TOPIC`. |
| `KafkaException INCONSISTENT_GROUP_PROTOCOL (JoinGroup failed: …)` | Another member of the group uses another assignment strategy: a consumer from before phase 5 (`range`) is still running. | Stop every consumer of the group, then start them again. |
| `KafkaException _MAX_POLL_EXCEEDED (…)` | The consumer spent longer than `CONSUMER_MAX_POLL_INTERVAL_MS` on one event (retries included) and was removed from the group. The `offset not committed … UNKNOWN_MEMBER_ID …` WARNING for that event's commit comes first. | Find what was slow in the lines before; restart. |
| `OffsetCommitError <NAME> (<text>)` or `OffsetCommitError the commit returned no partitions` | The broker refused the offset commit for a reason other than a group membership change, or answered without the partition. The event was applied; its offset is not committed. `GROUP_ID_NOT_FOUND` was seen once in a test, for a commit in flight while the broker refused connections in a group with no committed offset yet; its cause was not verified, and neither was its form here: a refused commit stops the consumer as `OffsetCommitError <NAME> (…)` when the broker refuses one partition, or as `KafkaException <NAME> (…)` when the commit call itself fails. | Restart: the event is redelivered and dropped as a duplicate. Look the error name up if it repeats. |
| `KafkaException _WAIT_COORD (…)` | The broker refused connections for longer than `CONSUMER_SESSION_TIMEOUT_MS` while an offset commit waited (a broker restart). | `make up`; restart. The event is redelivered and dropped as a duplicate. |

`fatal kafka client error, the consumer is unusable: <NAME>: <text>` (ERROR) means librdkafka gave
up on the client; restart the consumer.

### Log lines that need no action

| Line | Meaning |
|------|---------|
| `kafka client error: <NAME>: <text>` (WARNING) | A broker connection dropped (`_TRANSPORT`, `_ALL_BROKERS_DOWN`). librdkafka reconnects on its own; meanwhile the consumer receives nothing. If it repeats, check `make up`. The API's producer logs the same line. |
| `offset not committed at partition <p> offset <o> event <event_id>: <error>; the group membership changed, so the event may be redelivered` | A rebalance or an eviction refused the commit (`ILLEGAL_GENERATION`, `UNKNOWN_MEMBER_ID`, `REBALANCE_IN_PROGRESS`). The event was applied; a redelivery is dropped as a duplicate. Many of these mean the group keeps rebalancing. |
| `partitions assigned: <topic> [<partitions>]`, `partitions revoked: …` (INFO) | Consumers joined or left the group. |
| `dead letter at partition <p> offset <o> was already recorded at this position: a redelivery, a retry after an unconfirmed commit, or an offset reused after the topic was recreated` | The message was dead-lettered before and read again. Nothing is written twice. |

### A message was not counted

The consumer dead-lettered it and moved on. The line names the reason; the `dead_letters` table
holds the message, and [replaying dead letters](replay.md) says what to do for each reason.

```text
invalid message skipped at partition <p> offset <o>: <violation codes>
event <event_id> skipped at partition <p> offset <o>: <reason>, <detail>
event <event_id> skipped at partition <p> offset <o>: conflicting_duplicate, its event_id was already counted with different content
```

The reasons are `late_event`, `future_event`, `invalid_received_at`, `database_rejected` and
`conflicting_duplicate`; an invalid message is `invalid_event`. A late or future event's detail is
the delay, `received <seconds> s after occurred_at` (or `before`); a rejected event's is the
database error's classes and SQLSTATE; `invalid_received_at` has none.

### The consumer counts nothing and has no stop line

No stop line and no error from this project (librdkafka may still log its own timeouts): a broker
that hangs (rather than refusing connections) holds the offset commit, and a database that hangs
holds the transaction until the operating system gives up on the socket (see
[limitations](limitations.md#broker-and-consumer-group)). Nothing is lost or counted twice.
Check the broker and the database; restarting the consumer is safe.

### The consumer does not start

A setting that cannot be used stops it before it connects, with status `1` and one `ERROR` line
per refused setting, `invalid setting: <VARIABLE>: <why>`, never with the value given. For example:

```text
invalid setting: READY_TIMEOUT_S: Input should be a valid number, unable to parse string as a number
```

A rule over several settings names none and gives its message alone, for example
`invalid setting: Value error, consumer_close_timeout_s must be longer than
consumer_poll_timeout_s`. It is checked only once every setting is valid on its own, so fixing
one line can bring up the next.

## The API

### `/ready` answers `503`

The body is `{"error": {"code": "not_ready", …}}`; the API logs the cause:

```text
not ready: <cause>
```

| `<cause>` | Meaning | Action |
|-----------|---------|--------|
| `_TRANSPORT` | No broker answered within `READY_TIMEOUT_S`. | `make up`; check `KAFKA_BOOTSTRAP_SERVERS`. |
| `UNKNOWN_TOPIC_OR_PART` | The topic does not exist. | `make topics`. |
| `LEADER_NOT_AVAILABLE` | A partition has no leader (the broker is starting). | Wait. |
| `poll_thread_dead` | The producer's poll thread died; an `ERROR` with a traceback, `producer poll thread died; delivery reports are no longer served`, came first. | Restart the API; the traceback shows the bug. |
| `publisher_closed` | The API is shutting down. | None. |
| Another Kafka error name, for example `_TIMED_OUT` | The metadata request failed with that error: from librdkafka itself (a leading `_`) or from the broker. | Look the name up; `make up`. |
| `db_unavailable` | No database connection, or the check ran past `READY_TIMEOUT_S`. | `make up`; check `DATABASE_URL`. |
| `migration_missing` | The database has no migration table. | `make db-migrate`. |
| `migration_mismatch` | The database is at another revision than the code expects. | `make db-migrate` if the database is behind; deploy the matching code if it is ahead. |
| `db_error:<SQLSTATE or class>` | Another database error. | Look the SQLSTATE up. |
| `unexpected:<class>` (logged as ERROR) | The check itself failed: a bug. | Report it. |

`/ready` does not see a fatal producer error. `fatal kafka client error, the producer is unusable:
<NAME>: <text>` (ERROR) means every later `POST /events` fails; restart the API.

### `POST /events` answers `503` or `500`

Every event the API could not confirm is logged with its `event_id`, so a client's retry can be
matched to it:

```text
event <event_id> not confirmed by the broker: <failure> (<cause>)
```

| `<failure>` | Answer | Meaning | Action |
|-------------|--------|---------|--------|
| `broker_unavailable` (WARNING) | `503` | The broker did not take the event in time or answered with a retriable error (`<cause>` is its name, for example `_MSG_TIMED_OUT`), or the local queue is full (`local_queue_full`). | Check `make up`. The client retries with the same `event_id`; the consumer drops a copy that did get through. |
| `rejected` (ERROR) | `500` | The broker refused the message for good; `<cause>` is the Kafka error name. Sending it again fails the same way. | Look the error name up; it is a configuration or size problem, not an outage. |
| `publisher_failed` (ERROR) | `500` | A fault in the API process; the event may or may not be on the topic (with `poll_thread_dead` it was not produced at all). `<cause>` is `poll_thread_dead`, `no_delivery_report`, `delivery_callback_error` or `no_offset_in_report`. | See the `ERROR` line before it; restart the API for `poll_thread_dead`. |

The lines before a `publisher_failed`, all `ERROR`:

- `no delivery report within the <s> s backstop (topic <topic>); answering unconfirmed`:
  librdkafka did not report within `PUBLISH_BACKSTOP_S`, which it always should within
  `KAFKA_DELIVERY_TIMEOUT_MS`. A bug.
- `delivery report without an offset (partition <p>); answering unconfirmed`.
- `delivery callback failed; answering unconfirmed`, with a traceback: a bug.

When the API shuts down while the broker is unreachable or hanging, it logs
`<n> message(s) without a delivery report after a <seconds> s flush (topic <topic>)` (WARNING).
Those events may or may not be on the topic, and their requests had no `202`; a client that
retries with the same `event_id` is counted once.

### `GET /stores/{store_id}/aggregates` answers `503` or `500`

```text
database unavailable: <error>
database error: <error>
```

The first is a `WARNING` with `503` `database_unavailable` (no connection, a timeout): check
`make up` and `DATABASE_URL`. The second is an `ERROR` with `500`: anything else, by class and
SQLSTATE.

## `make replay`

| Status | Meaning |
|--------|---------|
| `0` | Dry run printed, or every selected dead letter was published and confirmed. |
| `1` | `reading dead letters failed: <error>` (the database), or some were not confirmed: `some were not confirmed; running the same replay again is safe, the consumer drops the copies it has already counted`. |
| `2` | Invalid arguments (argparse prints the usage), or invalid settings: one `invalid setting: <VARIABLE>: <why>` line each, as for the consumer. |
| `130` | Interrupted (Ctrl+C): `interrupted before anything was published`, or `interrupted while publishing: some or all of the selected dead letters may not have been published, and none of the results were reported; running the same replay again is safe`. |

`refused: <n> dead letter(s) with reason conflicting_duplicate` is not an error: those are never
replayed.

## `make measure`

| Status | Meaning |
|--------|---------|
| `0` | The report was printed. |
| `1` | `measurement failed: <reason>`, with the end of the services' logs and `all logs: <directory>` (kept). Common reasons: ``creating bench.<id> failed: <NAME>; is `make up` running?``, `migrating the test database failed`, `stopped by SIGTERM`, `stopped by SIGINT` (Ctrl+C) or `stopped by SIGHUP` (the terminal closed); the services it started are stopped first. |
| `2` | Invalid arguments (including a count over 65,535 events: `<argument> gives <n> events; at most 65535`), a missing `TEST_DATABASE_URL` / `TEST_KAFKA_BOOTSTRAP_SERVERS` (run it as `make measure`), a database not ending in `_test`, or an exported setting: `measure: unset <NAMES>: the measurement runs the services with the default settings, and the report shows those`. |

The API and the consumer it starts run in their own sessions, so they outlive a script that cannot
run its cleanup. After `kill -9` or Ctrl+\ (SIGQUIT), find them and stop each with `kill <pid>`:

```sh
pgrep -af 'event_pipeline.consumer|uvicorn'
```

That also lists your own `make run` and `make consumer`. The script's services run in its log
directory: `ls -l /proc/<pid>/cwd` points into a `measure-` directory for them.

Under `make`, a Ctrl+C also prints make's own `make: *** [Makefile:<line>: measure] Interrupt`
line after the script's.
