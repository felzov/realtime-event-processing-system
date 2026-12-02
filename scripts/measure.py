"""Measure ingest latency, consumer drain rate and end-to-end freshness on the local stack
(phase 8; method in `scripts/measurement.py`).

Runs the real processes, unchanged: the API under uvicorn as `make run` starts it, and
`python -m event_pipeline.consumer`. Both run with the shipped default settings. Each run uses
its own topic `bench.<run id>` and consumer group, which are left in place afterwards, and
writes to the `_test` database only, migrated to the latest revision first. Needs `make up`.
Prints a Markdown report on stdout.

    make measure ARGS="--runs 3"

Exit status: 0 report printed, 1 a measurement failed (a service died, a timeout, an answer other
than 202, a database or broker error, SIGTERM or Ctrl+C), 2 invalid arguments or settings.
"""

import argparse
import contextlib
import json
import math
import os
import platform
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from collections.abc import Callable, Iterator, Sequence
from datetime import UTC, datetime
from pathlib import Path
from types import FrameType
from typing import IO

import confluent_kafka
import httpx
from confluent_kafka import KafkaError, KafkaException, Message, Producer
from confluent_kafka.admin import AdminClient
from pydantic import SecretStr
from sqlalchemy import Engine, func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError, SQLAlchemyError

from event_pipeline.broker.config import admin_config, producer_config
from event_pipeline.broker.publisher import RECEIVED_AT_HEADER, format_received_at
from event_pipeline.broker.topics import ensure_topic, events_topic
from event_pipeline.config import Settings
from event_pipeline.data.engine import make_engine
from event_pipeline.data.errors import describe_database_error
from event_pipeline.data.tables import processed_events
from scripts.measurement import (
    DrainRun,
    FreshnessRun,
    Report,
    Summary,
    drain_rate,
    freshness,
    missed_slots,
    render,
    schedule,
    scheduled_count,
    summarize,
)

REPO = Path(__file__).resolve().parent.parent
TEST_DATABASE_SUFFIX = "_test"
# Generous bounds for one laptop: they stop a hung run, they are not part of any figure.
READY_TIMEOUT_S = 60.0
DRAIN_TIMEOUT_S = 300.0
STOP_TIMEOUT_S = 20.0
HTTP_TIMEOUT_S = 10.0
POLL_S = 0.2
STORES = 60
LOG_TAIL_LINES = 20
# The counts bind every event id as its own query parameter, and PostgreSQL's protocol allows at
# most 65,535 parameters in one statement.
MAX_COUNTED_EVENTS = 65_535


class MeasurementError(Exception):
    """A run could not be measured; the message is safe to print."""


class TerminatedError(MeasurementError):
    """SIGTERM or SIGINT (Ctrl+C) asked the measurement to stop."""


# SIGHUP too: the services run in their own sessions, so a closed terminal reaches only this script,
# which must stop them rather than die and leave them running.
STOP_SIGNALS = (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)
# Set by the stop signals' handler; checked where stopping is safe (`check_stop`).
STOP = threading.Event()
# The signal that set STOP first, for the error message.
_stop_signal = "SIGTERM"


def check_stop() -> None:
    if STOP.is_set():
        raise TerminatedError(f"stopped by {_stop_signal}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="make measure", description=__doc__.split("\n\n")[0] if __doc__ else None
    )

    def at_least(minimum: int) -> Callable[[str], int]:
        def parse(value: str) -> int:
            number = int(value)
            if number < minimum:
                raise argparse.ArgumentTypeError(f"must be at least {minimum}")
            return number

        return parse

    def positive_float(value: str) -> float:
        number = float(value)
        if not (math.isfinite(number) and number > 0):
            raise argparse.ArgumentTypeError("must be a positive number")
        return number

    parser.add_argument("--runs", type=at_least(1), default=3)
    parser.add_argument("--ingest-n", type=at_least(1), default=500, help="M1 timed requests")
    parser.add_argument("--ingest-warmup", type=at_least(1), default=50, help="M1 untimed first")
    # A rate needs two events: it runs from the first one's transaction to the last one's.
    parser.add_argument("--drain-n", type=at_least(2), default=5000, help="M2 backlog size")
    parser.add_argument("--rate", type=positive_float, default=50.0, help="M3 events per second")
    parser.add_argument("--duration-s", type=positive_float, default=30.0, help="M3 send time")
    return parser


def parse_arguments(argv: Sequence[str] | None) -> argparse.Namespace:
    """The arguments; exits with status 2 on invalid ones, before anything is started."""
    parser = build_parser()
    args = parser.parse_args(argv)
    if not math.isfinite(args.rate * args.duration_s):
        parser.error("--rate x --duration-s is too large")
    counts = {
        "--drain-n": args.drain_n,
        "--ingest-warmup + --ingest-n": args.ingest_warmup + args.ingest_n,
        "--rate x --duration-s": scheduled_count(args.rate, args.duration_s),
    }
    for name, count in counts.items():
        if count > MAX_COUNTED_EVENTS:
            parser.error(f"{name} gives {count} events; at most {MAX_COUNTED_EVENTS}")
    return args


def database_url_from_env() -> SecretStr:
    """TEST_DATABASE_URL (the Makefile sets it), refused unless the database ends in `_test`."""
    url = os.environ.get("TEST_DATABASE_URL")
    if not url:
        raise MeasurementError("TEST_DATABASE_URL is not set; run it as `make measure`")
    try:
        database = make_url(url).database or ""
    except Exception:
        raise MeasurementError("TEST_DATABASE_URL is not a database URL") from None
    if not database.endswith(TEST_DATABASE_SUFFIX):
        raise MeasurementError(
            f"TEST_DATABASE_URL must name a database ending in {TEST_DATABASE_SUFFIX!r}: the "
            "measurement writes events into it"
        )
    return SecretStr(url)


def kafka_from_env() -> str:
    servers = os.environ.get("TEST_KAFKA_BOOTSTRAP_SERVERS")
    if not servers:
        raise MeasurementError("TEST_KAFKA_BOOTSTRAP_SERVERS is not set; run it as `make measure`")
    return servers


def is_setting(name: str) -> bool:
    # pydantic-settings matches variable names without regard to case.
    return name.lower() in Settings.model_fields


def exported_settings() -> list[str]:
    """Setting variables in this environment. The services never see them (`Service`), so the
    report would show values that were not in effect; the measurement refuses them instead."""
    return sorted(name for name in os.environ if is_setting(name))


class Service:
    """A real process of this project, with its output in a log file.

    Started in an empty directory and without the developer's setting variables, so a local
    `.env` or exported setting cannot change what is measured. The output goes to a file, not a
    pipe: a pipe nobody reads fills up and blocks the process.
    """

    def __init__(
        self,
        name: str,
        argv: Sequence[str],
        env: dict[str, str],
        workdir: Path,
        *,
        stop_marker: str | None = None,
    ) -> None:
        """`stop_marker`: for a process that ends a clean SIGTERM shutdown by raising the signal
        again (uvicorn), the log line that shows the shutdown completed."""
        # Nothing starts once a stop is requested.
        check_stop()
        self.name = name
        self.stop_marker = stop_marker
        self.log_path = workdir / f"{name}.log"
        self._log: IO[str] = self.log_path.open("w")
        clean = {k: v for k, v in os.environ.items() if not is_setting(k)}
        try:
            self.process = subprocess.Popen(
                argv,
                env=clean | env,
                cwd=workdir,
                stdout=self._log,
                stderr=subprocess.STDOUT,
                text=True,
                # Its own session: Ctrl+C in the terminal reaches this script alone, which then
                # stops the services in order, instead of every service stopping on its own.
                start_new_session=True,
            )
        except BaseException:
            self._log.close()
            raise
        self.started = time.monotonic()

    def alive(self) -> bool:
        return self.process.poll() is None

    def stop(self) -> int:
        """SIGTERM, then SIGKILL after STOP_TIMEOUT_S; the exit status."""
        if self.alive():
            self.process.send_signal(signal.SIGTERM)
            try:
                self.process.wait(timeout=STOP_TIMEOUT_S)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
        self._log.close()
        return self.process.returncode

    def stopped_cleanly(self) -> bool:
        status = self.process.returncode
        if self.stop_marker is None:
            return status == 0
        return status in (0, -signal.SIGTERM) and self.stop_marker in self.log_path.read_text(
            errors="replace"
        )

    def tail(self) -> str:
        lines = self.log_path.read_text(errors="replace").splitlines()
        return "\n".join(lines[-LOG_TAIL_LINES:])


def dead_service(services: Sequence[Service]) -> str | None:
    """Which service has exited, with its status and the end of its log; None if all run."""
    for service in services:
        if not service.alive():
            return (
                f"{service.name} exited with status {service.process.returncode}; last lines of "
                f"its log:\n{service.tail()}"
            )
    return None


def wait_until(
    condition: Callable[[], bool],
    what: str,
    timeout_s: float,
    services: Sequence[Service],
    progress: Callable[[], str] | None = None,
) -> None:
    """Poll `condition`; stop at once if a service died, and after `timeout_s` with how far it
    got (`progress`) and the end of every service's log."""
    deadline = time.monotonic() + timeout_s
    while not condition():
        check_stop()
        for service in services:
            if not service.alive():
                raise MeasurementError(
                    f"{service.name} exited with status {service.process.returncode} while "
                    f"waiting for {what}; last lines of its log:\n{service.tail()}"
                )
        if time.monotonic() > deadline:
            got = f" ({progress()})" if progress else ""
            logs = "".join(
                f"\nlast lines of the {service.name} log:\n{service.tail()}" for service in services
            )
            raise MeasurementError(
                f"timed out after {timeout_s:.0f} s waiting for {what}{got}{logs}"
            )
        time.sleep(POLL_S)


@contextlib.contextmanager
def database(what: str) -> Iterator[None]:
    """A database error as a MeasurementError: class and SQLSTATE only, never the message, which
    can repeat stored values (as `data/errors.py` logs them)."""
    try:
        yield
    except DBAPIError as error:
        raise MeasurementError(f"{what} failed: {describe_database_error(error)}") from None
    except SQLAlchemyError as error:
        raise MeasurementError(f"{what} failed: {type(error).__name__}") from None


def free_port() -> int:
    # The port may be taken again between here and uvicorn's bind; uvicorn then fails to start
    # and the run stops with its log, rather than measuring something else.
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def event(store: str, now: datetime, n: int) -> tuple[str, bytes]:
    """A valid `order.placed` event happening now; its event_id and its JSON body."""
    event_id = str(uuid.uuid4())
    body = {
        "event_id": event_id,
        "event_type": "order.placed",
        "schema_version": 1,
        "occurred_at": now.isoformat().replace("+00:00", "Z"),
        "source": "measure",
        "payload": {
            "order_id": f"ord-{n}",
            "store_id": store,
            "amount_minor": 100,
            "currency": "EUR",
        },
    }
    return event_id, json.dumps(body).encode()


def recorded(engine: Engine, event_ids: Sequence[str]) -> int:
    with database("counting the recorded events"), engine.connect() as connection:
        return int(
            connection.execute(
                select(func.count())
                .select_from(processed_events)
                .where(processed_events.c.event_id.in_([uuid.UUID(e) for e in event_ids]))
            ).scalar_one()
        )


def processed_at(engine: Engine, event_ids: Sequence[str]) -> dict[str, float]:
    with database("reading when the events were applied"), engine.connect() as connection:
        rows = connection.execute(
            select(processed_events.c.event_id, processed_events.c.processed_at).where(
                processed_events.c.event_id.in_([uuid.UUID(e) for e in event_ids])
            )
        )
        return {str(event_id): at.timestamp() for event_id, at in rows}


class Run:
    """One run: its own topic and group, the API and the consumer as processes."""

    def __init__(self, kafka: str, database_url: SecretStr, workdir: Path) -> None:
        run_id = uuid.uuid4().hex[:12]
        # `main` refuses exported settings, so these are the defaults the services run with.
        self.settings = Settings(  # type: ignore[call-arg]
            _env_file=None,
            kafka_bootstrap_servers=kafka,
            database_url=database_url,
            events_topic=f"bench.{run_id}",
            consumer_group_id=f"bench.{run_id}",
        )
        self.database_url = database_url
        self.workdir = workdir
        self.engine = make_engine(self.settings)
        self.stores = [f"bench-{run_id}-{i}" for i in range(STORES)]
        self.sent = 0

    def service_env(self) -> dict[str, str]:
        return {
            "DATABASE_URL": self.database_url.get_secret_value(),
            "KAFKA_BOOTSTRAP_SERVERS": self.settings.kafka_bootstrap_servers,
            "EVENTS_TOPIC": self.settings.events_topic,
            "CONSUMER_GROUP_ID": self.settings.consumer_group_id,
        }

    def consumer(self, name: str) -> Service:
        return Service(
            name,
            [sys.executable, "-m", "event_pipeline.consumer"],
            self.service_env(),
            self.workdir,
        )

    def api(self, port: int) -> Service:
        # The same command as `make run`, on a free port.
        argv = [sys.executable, "-m", "uvicorn", "event_pipeline.main:create_app_from_settings",
                "--factory", "--host", "127.0.0.1", "--port", str(port)]  # fmt: skip
        return Service(
            "api",
            argv,
            self.service_env(),
            self.workdir,
            stop_marker="Application shutdown complete.",
        )

    def next_event(self) -> tuple[str, str, bytes]:
        store = self.stores[self.sent % len(self.stores)]
        event_id, body = event(store, datetime.now(UTC), self.sent)
        self.sent += 1
        return store, event_id, body

    def create_topic(self) -> None:
        admin = AdminClient(admin_config(self.settings))
        try:
            ensure_topic(admin, events_topic(self.settings), self.settings.kafka_admin_timeout_s)
        except KafkaException as error:
            raise MeasurementError(
                f"creating {self.settings.events_topic} failed: {error.args[0].name()}; is "
                "`make up` running?"
            ) from None

    def produce_backlog(self, count: int) -> list[str]:
        """`count` events written directly, as the API would write them."""
        producer = Producer(producer_config(self.settings))
        errors: list[KafkaError] = []

        def on_delivery(error: KafkaError | None, _message: Message) -> None:
            if error is not None:
                errors.append(error)

        ids = []
        for _ in range(count):
            check_stop()
            store, event_id, body = self.next_event()
            headers: list[tuple[str, str | bytes | None]] = [
                (RECEIVED_AT_HEADER, format_received_at(datetime.now(UTC)))
            ]
            while True:
                try:
                    producer.produce(
                        self.settings.events_topic, key=store.encode(), value=body,
                        headers=headers, on_delivery=on_delivery,
                    )  # fmt: skip
                    break
                except BufferError:
                    producer.poll(0.1)
                except KafkaException as error:
                    raise MeasurementError(
                        f"producing the backlog failed: {error.args[0].name()}"
                    ) from None
            ids.append(event_id)
        left = producer.flush(self.settings.kafka_delivery_timeout_ms / 1000 + 5)
        if left or errors:
            reason = errors[0].name() if errors else f"{left} not confirmed"
            raise MeasurementError(f"producing the backlog failed: {reason}")
        return ids

    def drain(self, count: int) -> DrainRun:
        """M2: the consumer started on a backlog of `count` events."""
        ids = self.produce_backlog(count)
        consumer = self.consumer("consumer-drain")
        try:
            wait_until(
                lambda: recorded(self.engine, ids) == count,
                f"the consumer to record {count} events",
                DRAIN_TIMEOUT_S,
                [consumer],
                progress=lambda: f"recorded {recorded(self.engine, ids)} of {count}",
            )
            wall = time.monotonic() - consumer.started
        finally:
            consumer.stop()
        if not consumer.stopped_cleanly():
            raise MeasurementError(
                f"the consumer stopped with status {consumer.process.returncode}; last lines of "
                f"its log:\n{consumer.tail()}"
            )
        rate = backlog_rate(count, list(processed_at(self.engine, ids).values()))
        return DrainRun(count, rate, wall)

    def post(self, client: httpx.Client, services: Sequence[Service]) -> str:
        check_stop()
        _, event_id, body = self.next_event()
        try:
            response = client.post(
                "/events", content=body, headers={"content-type": "application/json"}
            )
        except httpx.HTTPError as error:
            dead = dead_service(services)
            raise MeasurementError(
                f"POST /events failed: {type(error).__name__}" + (f"; {dead}" if dead else "")
            ) from None
        if response.status_code != 202:
            raise MeasurementError(f"POST /events answered {response.status_code}, not 202")
        return event_id

    def ingest_and_freshness(self, args: argparse.Namespace) -> tuple[Summary, FreshnessRun]:
        """M1, then M3, with the API and the consumer running."""
        port = free_port()
        services: list[Service] = []
        try:
            # Each one is added as it starts, so a failure to start the second stops the first.
            services.append(self.api(port))
            services.append(self.consumer("consumer-fresh"))
            with httpx.Client(
                base_url=f"http://127.0.0.1:{port}", timeout=HTTP_TIMEOUT_S
            ) as client:
                last_ready = ["no answer"]

                def ready() -> bool:
                    with contextlib.suppress(httpx.TransportError):
                        status = client.get("/ready").status_code
                        last_ready[0] = str(status)
                        return status == 200
                    return False

                wait_until(
                    ready,
                    "the API to be ready",
                    READY_TIMEOUT_S,
                    services,
                    progress=lambda: f"last /ready answer: {last_ready[0]}",
                )

                # M1: one request at a time, after a warm-up.
                sent = [self.post(client, services) for _ in range(args.ingest_warmup)]
                latencies = []
                for _ in range(args.ingest_n):
                    began = time.perf_counter()
                    sent.append(self.post(client, services))
                    latencies.append(time.perf_counter() - began)
                # M3 starts with nothing left over from M1.
                wait_until(
                    lambda: recorded(self.engine, sent) == len(sent),
                    "the consumer to record the M1 events",
                    DRAIN_TIMEOUT_S,
                    services,
                    progress=lambda: f"recorded {recorded(self.engine, sent)} of {len(sent)}",
                )

                # M3: sends due at a fixed rate; a late send is not skipped.
                due = schedule(time.time() + 0.5, args.rate, args.duration_s)
                actual = []
                fresh_ids = []
                for at in due:
                    delay = at - time.time()
                    if delay > 0:
                        time.sleep(delay)
                    actual.append(time.time())
                    fresh_ids.append(self.post(client, services))
                wait_until(
                    lambda: recorded(self.engine, fresh_ids) == len(fresh_ids),
                    "the consumer to record the M3 events",
                    DRAIN_TIMEOUT_S,
                    services,
                    progress=lambda: (
                        f"recorded {recorded(self.engine, fresh_ids)} of {len(fresh_ids)}"
                    ),
                )
        finally:
            for service in services:
                service.stop()
        for service in services:
            if not service.stopped_cleanly():
                raise MeasurementError(
                    f"{service.name} did not stop cleanly (status {service.process.returncode}); "
                    f"last lines of its log:\n{service.tail()}"
                )
        applied = processed_at(self.engine, fresh_ids)
        return summarize(latencies), FreshnessRun(
            summarize(freshness(due, fresh_ids, applied)), missed_slots(due, actual, args.rate)
        )

    def close(self) -> None:
        self.engine.dispose()


def backlog_rate(count: int, applied_at: Sequence[float]) -> float:
    """M2's rate from when each event's transaction started."""
    times = sorted(applied_at)
    try:
        return drain_rate(count, times[0], times[-1])
    except ValueError:
        raise MeasurementError(
            "the backlog was applied within one clock tick; use a larger --drain-n"
        ) from None


def migrate(database_url: SecretStr) -> None:
    """`alembic upgrade head` on the `_test` database: adds what is missing, deletes nothing."""
    result = subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        cwd=REPO,
        env=os.environ | {"DATABASE_URL": database_url.get_secret_value()},
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        tail = "\n".join(result.stderr.splitlines()[-LOG_TAIL_LINES:])
        raise MeasurementError(f"migrating the test database failed:\n{tail}")


def first_line(path: Path, prefix: str) -> str:
    with contextlib.suppress(OSError):
        for line in path.read_text().splitlines():
            if line.startswith(prefix):
                return line.split(":", 1)[1].strip()
    return "unknown"


def git(*args: str) -> str | None:
    """git's answer, or None if git failed (not installed, not a work tree)."""
    try:
        result = subprocess.run(
            ["git", *args], cwd=REPO, capture_output=True, text=True, check=False
        )
    except OSError:
        return None
    return result.stdout.strip() if result.returncode == 0 else None


def report_header(started: datetime, argv: Sequence[str]) -> dict[str, str]:
    commit = git("rev-parse", "--short", "HEAD")
    if commit is None:
        described = "unknown"
    else:
        changes = git("status", "--porcelain")
        if changes is None:
            described = f"{commit} (uncommitted changes unknown)"
        else:
            described = commit + (" (with uncommitted changes)" if changes else "")
    return {
        "date": started.isoformat(timespec="seconds").replace("+00:00", "Z"),
        "git": described,
        "command": "make measure ARGS=" + repr(" ".join(argv)),
    }


def environment(engine: Engine) -> dict[str, str]:
    memory = first_line(Path("/proc/meminfo"), "MemTotal")
    with database("reading the PostgreSQL version"), engine.connect() as connection:
        postgres = str(connection.execute(text("SHOW server_version")).scalar_one())
    image = re.search(r"image:\s*(apache/kafka:\S+)", (REPO / "compose.yaml").read_text())
    return {
        "cpu": first_line(Path("/proc/cpuinfo"), "model name"),
        "logical cpus": str(os.cpu_count()),
        "memory": memory,
        "os": platform.platform(),
        "python": platform.python_version(),
        "confluent-kafka / librdkafka": (
            f"{confluent_kafka.__version__} / {confluent_kafka.libversion()[0]}"
        ),
        "postgresql server": postgres,
        "kafka (compose.yaml image)": image.group(1) if image else "unknown",
    }


def settings_shown(args: argparse.Namespace, settings: Settings) -> dict[str, str]:
    """What shapes the figures. Never the URLs: the database one holds the password."""
    return {
        "runs": str(args.runs),
        "M1 requests (warm-up)": f"{args.ingest_n} ({args.ingest_warmup})",
        "M2 backlog": str(args.drain_n),
        "M3 rate x duration": f"{args.rate:g}/s x {args.duration_s:g} s",
        "stores (keys)": str(STORES),
        "topic partitions": str(settings.events_topic_partitions),
        "KAFKA_DELIVERY_TIMEOUT_MS": str(settings.kafka_delivery_timeout_ms),
        "CONSUMER_POLL_TIMEOUT_S": str(settings.consumer_poll_timeout_s),
        "DB_STATEMENT_TIMEOUT_MS": str(settings.db_statement_timeout_ms),
        "API": "uvicorn as `make run` starts it (one worker, access log on)",
    }


@contextlib.contextmanager
def workdir() -> Iterator[Path]:
    """A directory for the services' logs: removed after a measurement that succeeded, kept and
    named in the error after one that failed, since the error shows only the last lines."""
    path = Path(tempfile.mkdtemp(prefix="measure-"))
    try:
        yield path
    except MeasurementError as error:
        raise MeasurementError(f"{error}\nall logs: {path}") from None
    shutil.rmtree(path)


def measure(
    args: argparse.Namespace, kafka: str, database_url: SecretStr, command: Sequence[str]
) -> Report:
    """`command`: the arguments the script was given, recorded in the report."""
    migrate(database_url)
    started = datetime.now(UTC)
    ingest: list[Summary] = []
    drain: list[DrainRun] = []
    freshness_runs: list[FreshnessRun] = []
    env: dict[str, str] = {}
    shown: dict[str, str] = {}
    with workdir() as logs:
        for index in range(args.runs):
            print(f"run {index + 1} of {args.runs}...", file=sys.stderr)
            run_logs = logs / f"run-{index + 1}"
            run_logs.mkdir()
            run = Run(kafka, database_url, run_logs)
            try:
                if index == 0:
                    env = environment(run.engine)
                    shown = settings_shown(args, run.settings)
                run.create_topic()
                drain.append(run.drain(args.drain_n))
                latency, fresh = run.ingest_and_freshness(args)
                ingest.append(latency)
                freshness_runs.append(fresh)
            finally:
                run.close()
    header = report_header(started, command)
    return Report(header, env, shown, ingest, drain, freshness_runs)


def _on_stop_signal(signum: int, _frame: FrameType | None) -> None:
    # SIGTERM; SIGINT (Ctrl+C), which would otherwise raise KeyboardInterrupt wherever the script
    # is; SIGHUP (the terminal closed). Only a flag: the script raises TerminatedError at its next
    # `check_stop`, and the `finally` blocks stop the services (the default action would end this
    # process alone and leave them running). Raising here would interrupt whatever runs at that
    # moment: a database driver, or the stop of one service, abandoning the ones after it. A
    # repeated signal only sets the flag again. `main` restores the previous handlers.
    global _stop_signal
    if not STOP.is_set():
        _stop_signal = signal.Signals(signum).name
    STOP.set()


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_arguments(argv)
    try:
        database_url = database_url_from_env()
        kafka = kafka_from_env()
    except MeasurementError as error:
        print(f"measure: {error}", file=sys.stderr)
        return 2
    exported = exported_settings()
    if exported:
        print(
            f"measure: unset {', '.join(exported)}: the measurement runs the services with the "
            "default settings, and the report shows those",
            file=sys.stderr,
        )
        return 2
    STOP.clear()
    previous = {signum: signal.signal(signum, _on_stop_signal) for signum in STOP_SIGNALS}
    try:
        report = measure(args, kafka, database_url, sys.argv[1:] if argv is None else argv)
    except MeasurementError as error:
        print(f"measurement failed: {error}", file=sys.stderr)
        return 1
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)
    print(render(report))
    return 0


if __name__ == "__main__":
    sys.exit(main())
