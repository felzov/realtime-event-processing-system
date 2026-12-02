# Development

## Tools

Needs [uv](https://docs.astral.sh/uv/) (it installs Python 3.12 from `.python-version`).

```sh
make install                   # uv sync
uv run pre-commit install      # optional: lint, typecheck and secret scan on each commit
make check                     # lint + typecheck + unit tests, as CI runs them
make format                    # apply ruff formatting and fixes
```

## Integration tests

Integration tests need Docker:

```sh
make up                        # Kafka 4.3.2 on 127.0.0.1:9092 and PostgreSQL 19 on 127.0.0.1:5432
make topics                    # declare orders.placed.v1 (6 partitions); safe to rerun
make db-migrate                # migrate event_pipeline to the latest revision; safe to rerun
make test-integration          # against those services: own test.* topics, event_pipeline_test DB
make down                      # stop; the data volumes are kept
```

## Databases and migrations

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

## Topics

Integration tests create their own `test.<id>` topics and do not delete them; they stay in the
Kafka data volume until it is removed.

The broker refuses to create topics on first use, so `make topics` must run before anything
writes to `orders.placed.v1`.
