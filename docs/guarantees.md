# Guarantees

What this pipeline promises, how it keeps each promise, which tests prove it, and what breaks it.
A guarantee is listed here only if a test in this repository demonstrates it; the tests named
below exist and run in CI (`tests/integration/` against real Kafka and PostgreSQL). This is a
learning project run on one machine, not a production service: the
[limitations](limitations.md) list what it does not do.

## Scope and assumptions

- **One event type**, `order.placed` version 1, aggregated per store, per one-minute window of
  `occurred_at` and per currency into an order count and a revenue sum
  ([ADR 0001](adr/0001-event-contract.md)).
- **One broker** (Kafka 4.3.2 in KRaft mode, replication factor 1) and **one PostgreSQL**, both
  from `compose.yaml` ([ADR 0002](adr/0002-broker-and-client-stack.md)). Every statement about
  durability below holds only as far as one broker and one database can make it hold.
- **One topic**, `orders.placed.v1`, 6 partitions, keyed by `store_id`; the broker's default
  retention of 7 days. One consumer group; up to 6 consumers can share the work, and two at once
  have been tested.
- **The client generates `event_id`** (a UUID), once per event, and reuses it on every retry. It is
  the identity everything below deduplicates on. A client that makes a new `event_id` for a retry
  creates a second event; nothing here can tell.
- **Clocks.** `occurred_at` is the client's; `received_at` is the API host's, stamped on the message
  as a header. The lateness rule compares the two, so a wrong client clock moves events into other
  windows or past the lateness limit.

## Ordering and partitioning

- **Statement.** Events with the same `store_id` are read in the order the broker stored them.
  There is no order across stores, and no code assumes one.
- **Mechanism.** The producer key is `store_id` (`services/ingest.py`) and every producer sets
  `partitioner=murmur2_random`, so a key always lands on the same partition, the one Kafka's Java
  tools would choose. A partition is read by one consumer of the group at a time, in offset order.
  `make topics` fails on a topic whose partition count differs from the declared 6 instead of
  repairing it, because changing the count would move keys; the API and the consumer do not check
  it.
- **Why order matters little here.** Counts and sums do not depend on the order they are added in,
  and the lateness rule uses each event's own timestamps. Order decides only which copy of a
  reused `event_id` counts: the first one applied.
- **Proved by.** `tests/integration/test_publisher.py::test_same_key_lands_on_the_same_partition`,
  `tests/integration/test_replay.py::test_a_late_event_counts_after_raising_the_limit_and_a_second_replay_changes_nothing`
  (a replayed event lands on its original partition: another producer, the same hash),
  `tests/unit/test_config.py::test_producer_config_sets_the_adr_0002_guarantees`,
  `tests/integration/test_topics.py::test_existing_topic_with_other_partition_count_fails_loudly`.
- **What breaks it.** A producer outside this project that does not set `murmur2_random`; changing
  the partition count; a replay, which publishes old events after newer ones of the same store.

## The ingest API reports only what it observed

- **Statement.** `POST /events` answers `202 Accepted` only after the broker confirmed the write
  with `acks=all`. Every other outcome is an error, never a success.
- **Mechanism.** The producer runs with `acks=all` and idempotence. The route waits for that
  message's own delivery report and answers `202` only for a report with an offset. A broker that
  cannot take the message now (a retriable error, `_MSG_TIMED_OUT` after `delivery.timeout.ms`, or
  a full local queue) is `503 broker_unavailable`; a message the broker rejected, a report that does
  not arrive within the backstop, a dead poll thread or any other outcome is `500`
  ([ADR 0003](adr/0003-ingest-acknowledgement.md)). The value on the topic is the client's body,
  byte for byte.
- **Proved by.** `tests/api/test_events.py::test_valid_event_is_published_as_sent_and_answered_202`,
  `tests/api/test_events.py::test_outcome_that_is_not_a_delivery_is_500_not_202`,
  `tests/api/test_events.py::test_unconfirmed_publish_maps_to_its_status`,
  `tests/unit/test_publisher.py::test_report_without_an_offset_is_not_called_a_success`,
  `tests/integration/test_ingest_api.py::test_accepted_event_is_on_the_topic_byte_for_byte`,
  `tests/integration/test_ingest_api.py::test_unreachable_broker_answers_503_in_bounded_time`,
  and with the broker hung or cut (phase 7):
  `tests/integration/test_consumer.py::test_a_hung_broker_answers_503_in_bounded_time_and_the_retry_counts_once`,
  `tests/integration/test_consumer.py::test_a_lost_produce_acknowledgement_is_retried_by_the_producer_and_written_once`.
- **What breaks it.** With replication factor 1, "acknowledged" means written by one broker, not
  flushed to disk: a host crash can lose an acknowledged event (ADR 0002). An error answer does
  not mean the event was not written; a client must retry with the same `event_id`, and the
  consumer then drops the copy.

## Events are versioned, typed, size-limited and validated at the boundary

- **Statement.** An event is accepted only if it is a JSON object of at most 16 KiB with the
  contract's fields, types and bounds, `schema_version` 1 and a known `event_type`.
- **Mechanism.** `domain/events.py` checks the size before parsing, rejects duplicate keys,
  unknown fields and type coercion (`"5"` is not an integer), and reports every violation with a
  reason code and a path, never with the value. The API answers `413` or `422` and publishes
  nothing. The consumer parses every message again with the same code, so a message written to the
  topic by anything else is held to the same contract (it is dead-lettered as `invalid_event`).
- **Proved by.** `tests/unit/test_events.py::test_invalid_event_is_rejected_with_code_and_path`
  (including `unknown_event_type` and `unsupported_schema_version`),
  `tests/unit/test_events.py::test_size_is_checked_before_json_parsing`,
  `tests/unit/test_events.py::test_rejection_does_not_echo_input`,
  `tests/api/test_events.py::test_invalid_event_is_422_with_domain_codes_and_not_published`,
  `tests/api/test_events.py::test_streamed_body_over_the_cap_is_413_and_reading_stops_at_the_cap`,
  `tests/integration/test_consumer.py::test_invalid_message_is_skipped_and_its_offset_committed`.
- **What breaks it.** The `received_at` header is not part of the validated body: the consumer
  trusts it, so anyone who can write to the topic can set it.

## Delivery is at-least-once; a duplicate never counts twice

- **Statement.** An event can reach the consumer more than once: a client retry, a producer retry,
  a consumer crash, a rebalance, a replay or a new consumer group. Each `event_id` changes the
  aggregates at most once.
- **Mechanism.** One transaction inserts the `event_id` into `processed_events` (`ON CONFLICT DO
  NOTHING`) and, only if that inserted a row, upserts the aggregate
  ([ADR 0004](adr/0004-offsets-and-database.md)). Two copies applied at the same moment serialise
  on the `event_id`'s primary key: the second waits and then finds it recorded. A copy with the
  same `event_id` but different content (compared by a SHA-256 fingerprint of the parsed event) is
  reported as `conflicting_duplicate` and dead-lettered; the first applied copy stays counted.
- **Proved by.** `tests/integration/test_aggregation.py::test_same_event_again_is_a_duplicate_and_changes_nothing`,
  `tests/integration/test_aggregation.py::test_concurrent_delivery_waits_and_is_a_duplicate_once_the_first_commits`,
  `tests/integration/test_aggregation.py::test_failure_after_recording_the_event_id_rolls_back_both_tables`,
  `tests/integration/test_aggregation.py::test_same_event_id_with_another_body_is_a_conflicting_duplicate_and_changes_nothing`,
  `tests/integration/test_consumer.py::test_events_posted_to_the_api_end_up_in_the_aggregates_once`,
  `tests/integration/test_consumer.py::test_a_new_group_rereads_the_topic_and_changes_no_aggregate`,
  `tests/integration/test_rebalance.py::test_a_consumer_joining_and_one_leaving_mid_stream_counts_every_event_once`,
  `tests/integration/test_replay.py::test_a_late_event_counts_after_raising_the_limit_and_a_second_replay_changes_nothing`,
  and under real failures (phase 7):
  `tests/integration/test_consumer.py::test_sigkill_at_crash_point_b_redelivers_and_every_aggregate_stays_exact`,
  `tests/integration/test_consumer.py::test_lost_commit_answer_is_retried_as_a_duplicate_and_counted_once`.
- **What breaks it.** Deleting rows from `processed_events` (nothing prunes it, and nothing
  should): their events would count again on redelivery. A second write path to `order_aggregates`
  that skips `processed_events`. Events recorded before migration `0002` have no fingerprint, so a
  reused `event_id` of one of them is a plain duplicate, not a detected conflict.

## The offset follows the database

- **Statement.** The consumer commits an event's offset only after the transaction holding that
  event's effect, or its dead letter, has committed. A crash at any point loses nothing: the event
  is either applied and its copy dropped on redelivery, or not applied and read again.
- **Mechanism.** `enable.auto.commit=false`; the loop commits each message's offset itself,
  synchronously, after the service call returned (`consumer/loop.py`). A failure before that is
  retried (a transient database error) or dead-lettered (an event the database rejects); the
  process stops without committing if the retries run out, or at once for any other error. A
  commit refused because the group's membership changed is logged and the event may come back as
  a duplicate (ADR 0004, decision 10).
  [Architecture](architecture.md#consume-apply-commit) shows the crash points.
- **Proved by.** `tests/unit/test_consumer_loop.py::test_offset_is_committed_after_the_apply_returns`,
  `tests/unit/test_consumer_loop.py::test_apply_error_stops_the_loop_without_committing`,
  `tests/unit/test_config.py::test_consumer_config_sets_the_adr_0004_offset_policy_and_strategy`,
  `tests/integration/test_consumer.py::test_restart_after_crash_point_a_applies_the_event_exactly_once`,
  `tests/integration/test_consumer.py::test_restart_after_crash_point_b_redelivers_and_changes_nothing`,
  `tests/integration/test_consumer.py::test_clean_restart_reads_only_the_messages_after_the_committed_offset`,
  `tests/integration/test_consumer.py::test_sigkill_inside_the_transaction_rolls_it_back_and_the_restart_applies_it_once`,
  `tests/integration/test_consumer.py::test_a_broker_refusing_connections_past_the_session_stops_the_consumer_without_a_commit`.
- **What breaks it.** Turning auto-commit on. A broker that hangs during the offset commit does not
  break the guarantee but stops progress: the commit waits as long as the broker does, and the
  event comes back as a duplicate after the session expires.

## Event time decides the window

- **Statement.** An event counts in the one-minute window of its `occurred_at` (in UTC), never of
  when it was processed, and only if it reached the API within `ALLOWED_LATENESS_S` (300 s) of
  `occurred_at`. Later ones are not counted; the API rejects events more than `MAX_FUTURE_SKEW_S`
  (60 s) in the future.
- **Mechanism.** `domain/windows.py` floors `occurred_at` to its UTC minute. The API stamps each
  message with `received_at`; the consumer classifies `received_at − occurred_at` before applying
  (`domain/lateness.py`, [ADR 0005](adr/0005-late-events.md)) and dead-letters late, future and
  unstamped events. Lateness is measured at ingest, so a consumer that is behind, restarted or
  replaying classifies an event the same way.
- **Proved by.** `tests/unit/test_windows.py::test_offset_input_buckets_like_its_utc_equivalent`,
  `tests/unit/test_lateness.py::test_events_are_classified_by_the_delay_to_ingest`,
  `tests/unit/test_lateness.py::test_the_window_plays_no_part`,
  `tests/api/test_events.py::test_an_event_from_the_future_is_422_and_not_published`,
  `tests/api/test_events.py::test_an_event_within_the_skew_or_late_is_accepted`,
  `tests/integration/test_consumer.py::test_events_that_do_not_count_are_skipped_without_blocking_and_replay_the_same`.
- **What breaks it.** A wrong client clock. The limits are assumptions, not measured delays. Nothing
  reports whether a window is final, and a replay after raising the limits adds events to windows
  that already looked complete.

## A poison event never blocks a partition

- **Statement.** A message that can never be counted is recorded with a reason code and the
  partition moves on to the next message.
- **Mechanism.** Invalid, late, future and unstamped messages, conflicting duplicates and events
  the database rejects (SQLSTATE class `22` or `23`) are written to the `dead_letters` table, keyed
  by topic position, before the offset is committed
  ([ADR 0006](adr/0006-dead-letters-and-replay.md)).
  A database error that may clear (no connection, a lost connection, a timeout, any other SQLSTATE)
  is retried up to `DB_APPLY_ATTEMPTS` times, then the consumer stops without committing, and the
  restarted consumer reads the message again. Anything else is a bug in this project: a psycopg
  error without a SQLSTATE that is not a connection error, or any exception that is not a database
  error. It stops the consumer at once, without committing (ADR 0006, decision 6). `make replay`
  publishes selected dead letters to the topic again.
- **Proved by.** `tests/unit/test_consumer_loop.py::test_invalid_message_is_dead_lettered_logged_and_committed_without_applying`,
  `tests/integration/test_consumer.py::test_events_that_do_not_count_are_skipped_without_blocking_and_replay_the_same`,
  `tests/unit/test_db_errors.py::test_class_22_and_23_reject_the_values_and_are_not_retried`,
  `tests/integration/test_consumer.py::test_an_event_the_database_rejects_is_dead_lettered_and_the_next_is_applied`,
  `tests/integration/test_consumer.py::test_a_lock_held_past_every_attempt_stops_the_consumer_without_committing`,
  `tests/integration/test_consumer.py::test_a_dead_letter_that_fails_to_commit_stops_the_consumer_and_is_written_on_restart`,
  `tests/integration/test_replay.py::test_a_conflicting_duplicate_is_refused` (refused again on
  replay).
- **What breaks it.** An event that triggers a bug in this project stops the consumer process
  without committing, so every partition it holds stops, not only that event's; every restart reads
  the event and stops again. In a group, the stopping consumer closes and leaves it, so the event's
  partition moves to another consumer, which stops the same way, until the code is fixed. That is
  deliberate (ADR 0006, decision 6): dead-lettering on a bug would move a whole partition into the
  table during one bad deploy. A transient error that never clears (the database down, a migration
  not applied) also stops the consumer, and with it every partition it holds, until it is fixed: the
  event could still be counted. A migration ahead of the code dead-letters every event as
  `database_rejected`. A class `22` or `23` error caused by a bug in this project's SQL is
  dead-lettered like bad data.

## PostgreSQL is the source of truth for aggregates

- **Statement.** The aggregates live only in PostgreSQL. The topic is the durable input log; the
  query API reads PostgreSQL and nothing else.
- **Mechanism.** `GET /stores/{store_id}/aggregates` selects from `order_aggregates`
  (`data/aggregates.py`); nothing keeps aggregates in memory or reads them from the topic.
- **Proved by.** `tests/integration/test_query_api.py::test_rows_in_the_half_open_range_come_back_sorted`,
  `tests/integration/test_query_api.py::test_windows_come_back_in_utc_whatever_the_session_time_zone`,
  `tests/integration/test_consumer.py::test_events_posted_to_the_api_end_up_in_the_aggregates_once`.
- **What breaks it.** Editing the tables by hand. Rebuilding the aggregates from the topic works
  only within its 7-day retention, and its steps are destructive, so it is not scripted.
