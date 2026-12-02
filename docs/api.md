# API and processes

The ingest and query API (`make run`) and the consumer process (`make consumer`). The README's
[Try it](../README.md#try-it) shows them in use.

## Endpoints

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
