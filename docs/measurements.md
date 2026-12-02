# Measurements

How fast the pipeline is on one laptop with the default settings, measured by
`scripts/measure.py` (`make measure`). These figures describe this setup, not a capacity: Kafka,
PostgreSQL, the API, the consumer and the measuring client all ran on the same 8 logical CPUs.
Nothing here was tuned, and nothing in this project depends on a figure being reached.

## Reproduce

```sh
make up
make measure ARGS="--runs 3"
```

The run took about 3 minutes. Other work on the machine does not break it but changes the
figures. It refuses to start if a setting variable (for example `CONSUMER_POLL_TIMEOUT_S`) is
exported, because the API and the consumer it starts always run with the shipped defaults. It
touches:

- the `event_pipeline_test` database, migrated to the latest revision first (nothing is deleted);
- one topic `bench.<run id>` (6 partitions) and one consumer group of the same name per run. They
  are left in place, as the integration tests leave theirs.

It prints a Markdown report on stdout: exit status 0. A run that cannot be measured (a service
exited, a timeout, an answer other than `202`, a database or broker error) ends with status 1 and
the end of the services' logs; the full logs are kept in a temporary directory it names.

The three measurements:

- **M1 ingest latency:** `POST /events` to `202`, 500 requests one at a time over one kept-alive
  connection, after 50 untimed ones.
- **M2 consumer drain rate:** one consumer started on a backlog of 5000 events produced directly to
  the topic; events per second from the first to the last event's database transaction (n − 1
  intervals for n events).
- **M3 end-to-end freshness:** 50 events per second for 30 seconds through the API, each timed from
  when its send was due to the start of the transaction that applied it.

## Results

From the report below (2026-12-01, commit `6ffb003`), medians of three runs:

| | figure |
|---|---|
| M1 ingest latency | p50 7.9 ms, p99 8.6 ms, max 10.1 ms |
| M2 consumer drain rate | 276 events/s (about 3.6 ms per event) |
| M3 end-to-end freshness | p50 8.5 ms, p95 9.4 ms, max 51.2 ms; 1 of 4500 sends started late |

The three runs agree closely: M1 p50 between 7.8 and 8.0 ms, M2 between 269 and 277 events/s.

## What the figures say

- **One consumer applies about 276 events per second.** Each event costs one database transaction
  (the `processed_events` insert and the aggregate upsert) and one synchronous offset commit
  (ADR 0004). At M3's 50 events per second, that is about a fifth of one consumer's time, by
  arithmetic, not measured. More consumers in the group (up to one per partition, 6 here) were not
  measured, so no figure for them is claimed.
- **Freshness is close to the ingest latency** (p50 8.5 ms against 7.9 ms). That is consistent
  with the consumer waiting in a fetch when the event is written: the broker answers that fetch
  when the write lands, while it acknowledges the write to the API. Most of the delay is then on the
  way in, not in the consumer. This reading was not tested separately.
- **What the 8 ms are made of was not isolated.** The producer runs with librdkafka's default
  `linger.ms` (5 ms; `producer_config` does not set it), the longest known fixed wait on the ingest
  path, so it is probably a large part. Tuning was out of scope for this phase.
- **The maxima are single events.** M3's maxima (33 to 52 ms) and the one late send are single
  values on a shared laptop; whether they cluster, and why they happen, was not investigated.

## Limits of this measurement

- One machine, everything on it at once, CPU frequency scaling not controlled. Another machine,
  or this one under other load, gives other figures.
- One broker with replication factor 1: `acks=all` waits for one replica. A cluster adds the
  replication round trip to M1 and M3.
- One client sending one request at a time: M1 is not latency under concurrent requests, and no
  ingest throughput was measured.
- M3 measures to the **start** of the applying transaction (`processed_events.processed_at` is
  PostgreSQL's `now()`). It leaves out that transaction's own duration and the offset commit. It
  compares the host's clock with PostgreSQL's; on Linux the container shares the host's clock.
- M3 is timed from when each send was **due**, not when it went out, so a client that falls behind
  adds to the figure instead of hiding it (coordinated omission). `missed` counts sends that
  started more than one interval (20 ms) late.
- Small samples, nearest-rank percentiles: with 500 values, p99 is the 6th largest.
- The default settings only, a steady load with no failures, and one event type.

## Report

The script's output from `make measure ARGS="--runs 3"`, unedited. The line `make` echoes before
it is left out.

````markdown
# Measurement report

- date: 2026-12-01T00:43:39Z
- git: 6ffb003
- command: make measure ARGS='--runs 3'

## Environment

- cpu: Intel(R) Core(TM) i5-8250U CPU @ 1.60GHz
- logical cpus: 8
- memory: 15604136 kB
- os: Linux-7.0.0-15-generic-x86_64-with-glibc2.43
- python: 3.12.15
- confluent-kafka / librdkafka: 2.16.2 / 2.16.0
- postgresql server: 19.0 (Debian 19.0-1.pgdg13+1)
- kafka (compose.yaml image): apache/kafka:4.3.2@sha256:852a0d49fc4e656b022e7f23785411802c9a088c78a7c5e39f33969de9c227a7

## Settings

- runs: 3
- M1 requests (warm-up): 500 (50)
- M2 backlog: 5000
- M3 rate x duration: 50/s x 30 s
- stores (keys): 60
- topic partitions: 6
- KAFKA_DELIVERY_TIMEOUT_MS: 5000
- CONSUMER_POLL_TIMEOUT_S: 1.0
- DB_STATEMENT_TIMEOUT_MS: 5000
- API: uvicorn as `make run` starts it (one worker, access log on)

## M1 ingest latency

|  | n | p50 ms | p95 ms | p99 ms | max ms |
|---|---|---|---|---|---|
| run 1 | 500 | 8.0 | 8.7 | 9.6 | 10.4 |
| run 2 | 500 | 7.8 | 8.2 | 8.6 | 10.1 |
| run 3 | 500 | 7.9 | 8.3 | 8.5 | 9.6 |
| median |  | 7.9 | 8.3 | 8.6 | 10.1 |

## M2 consumer drain rate

|  | n | events/s | wall s |
|---|---|---|---|
| run 1 | 5000 | 269 | 19.3 |
| run 2 | 5000 | 277 | 18.8 |
| run 3 | 5000 | 276 | 19.0 |
| median |  | 276 | 19.0 |

## M3 end-to-end freshness

|  | n | min ms | p50 ms | p95 ms | max ms | missed |
|---|---|---|---|---|---|---|
| run 1 | 1500 | 8.0 | 8.5 | 9.5 | 51.2 | 1 |
| run 2 | 1500 | 7.8 | 8.5 | 9.4 | 51.7 | 0 |
| run 3 | 1500 | 7.9 | 8.4 | 9.3 | 33.1 | 0 |
| median |  | 7.9 | 8.5 | 9.4 | 51.2 |  |

## How to read this

- M1: `POST /events` to `202`, one client sending one request at a time over a kept-alive
  connection, after a warm-up. It is the broker round trip with `acks=all` plus the API.
- M2: one consumer reading a backlog produced directly to the topic. The rate runs from the
  first to the last event's database transaction start; `wall` adds process start and group join.
- M3: an event sent at a fixed rate through the API, to the start of the transaction that applied
  it (`processed_events.processed_at` is PostgreSQL's `now()`). It leaves out that transaction's
  own duration and the offset commit. It is measured from when each send was due, so a sender
  that fell behind adds to it instead of hiding it; `missed` counts sends that started more than
  one interval late. Host and PostgreSQL clocks are compared: on Linux, Docker shares the host's
  clock; elsewhere they may differ.
- One machine running Kafka, PostgreSQL, the API, the consumer and the client at once: these
  figures describe this setup, not a capacity. Percentiles are nearest-rank.
````
