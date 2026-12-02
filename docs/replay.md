# Replaying dead letters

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
