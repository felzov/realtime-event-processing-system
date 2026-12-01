"""`scripts/measure.py` end to end against Kafka and PostgreSQL (phase 8, slice 1).

The figures are not checked: they depend on the machine. What is checked is that a run completes
with the real processes and prints every part of the report, and that a failure ends with a
message and status 1, never a traceback or the database password, and leaves no process behind.
"""

import os
import signal
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path

import pytest
from pydantic import SecretStr
from sqlalchemy.engine import make_url

from event_pipeline.config import Settings
from scripts.measurement import SECTIONS

pytestmark = pytest.mark.integration

REPO = Path(__file__).resolve().parents[2]
# Tiny sizes: the point is that everything runs, not the numbers. Two runs, so the per-run topic
# and group and the median rows are exercised too.
TINY = ["--runs", "2", "--ingest-n", "5", "--ingest-warmup", "1", "--drain-n", "20",
        "--rate", "10", "--duration-s", "1"]  # fmt: skip
TIMEOUT_S = 180
# After a SIGTERM the script stops its services: up to its STOP_TIMEOUT_S (20 s) each.
STOPPED_WITHIN_S = 60


def start(kafka: str, database_url: str, *args: str) -> subprocess.Popen[str]:
    # Without the developer's setting variables, which the script refuses (exit 2).
    env = {k: v for k, v in os.environ.items() if k.lower() not in Settings.model_fields}
    env |= {"TEST_KAFKA_BOOTSTRAP_SERVERS": kafka, "TEST_DATABASE_URL": database_url}
    return subprocess.Popen(
        [sys.executable, "-m", "scripts.measure", *args],
        cwd=REPO,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        # Its own process group, as a shell gives a foreground job, so a test can send SIGINT to
        # the group the way Ctrl+C in a terminal does.
        start_new_session=True,
    )


def finish(process: subprocess.Popen[str], timeout_s: float = TIMEOUT_S) -> tuple[str, str]:
    """stdout and stderr. On a timeout the script gets SIGTERM, not SIGKILL, so it still stops
    the API and the consumer it started instead of leaving them running."""
    try:
        return process.communicate(timeout=timeout_s)
    except subprocess.TimeoutExpired:
        process.send_signal(signal.SIGTERM)
        _, err = process.communicate(timeout=STOPPED_WITHIN_S)
        pytest.fail(f"measure did not finish within {timeout_s} s:\n{err}")


def measure(kafka: str, database_url: str) -> tuple[int, str, str]:
    process = start(kafka, database_url, *TINY)
    out, err = finish(process)
    return process.returncode, out, err


def password(url: SecretStr) -> str:
    secret = make_url(url.get_secret_value()).password
    assert secret, "the test database URL has no password to look for"
    return str(secret)


def children(pid: int) -> list[int]:
    """The live child processes of `pid` (Linux /proc)."""
    path = Path(f"/proc/{pid}/task/{pid}/children")
    try:
        return [int(child) for child in path.read_text().split()]
    except FileNotFoundError:
        return []


def running(pid: int) -> bool:
    try:
        state = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0]
    except FileNotFoundError:
        return False
    return state != "Z"


def cmdline(pid: int) -> str:
    try:
        return Path(f"/proc/{pid}/cmdline").read_bytes().replace(b"\0", b" ").decode()
    except FileNotFoundError:
        return ""


def test_a_tiny_run_prints_every_part_of_the_report(
    kafka_bootstrap: str, test_database_url: SecretStr
) -> None:
    status, out, err = measure(kafka_bootstrap, test_database_url.get_secret_value())

    assert status == 0, err
    for section in SECTIONS:
        assert section in out
    # One row per run in each table: M1, M2 and M3 each measured something, twice.
    assert out.count("| run 1 |") == 3
    assert out.count("| run 2 |") == 3
    assert out.count("| median |") == 3
    assert out.count("| run 1 | 5 |") == 1  # M1: the timed requests only, not the warm-up
    assert out.count("| run 1 | 20 |") == 1  # M2: the backlog
    assert out.count("| run 1 | 10 |") == 1  # M3: 10/s for 1 s
    # The environment and the settings were filled in, not only their headings.
    for line in ("- git: ", "- postgresql server: ", "- kafka (compose.yaml image): apache/kafka:",
                 "- confluent-kafka / librdkafka: ", "- KAFKA_DELIVERY_TIMEOUT_MS: 5000",
                 "- CONSUMER_POLL_TIMEOUT_S: 1.0"):  # fmt: skip
        assert line in out
    assert "://" not in out
    assert password(test_database_url) not in out + err


def test_a_missing_database_stops_with_status_1_and_no_traceback(
    kafka_bootstrap: str, test_database_url: SecretStr
) -> None:
    missing = (
        make_url(test_database_url.get_secret_value())
        .set(database="no_such_database_test")
        .render_as_string(hide_password=False)
    )
    status, out, err = measure(kafka_bootstrap, missing)

    assert status == 1, err
    assert "measurement failed: migrating the test database failed" in err
    # What follows the message is alembic's own error output.
    assert "Traceback" not in err.split("migrating the test database failed")[0]
    assert out == ""
    assert password(test_database_url) not in out + err


def test_an_unreachable_broker_stops_with_status_1_and_no_traceback(
    test_database_url: SecretStr,
) -> None:
    # Port 1: nothing listens there, so every connection is refused.
    status, out, err = measure("127.0.0.1:1", test_database_url.get_secret_value())

    assert status == 1, err
    assert "measurement failed: creating bench." in err
    assert "is `make up` running?" in err
    assert "all logs: " in err
    assert "Traceback" not in err
    assert out == ""
    assert password(test_database_url) not in out + err


@pytest.mark.parametrize(
    ("name", "send"),
    [
        ("SIGTERM", lambda process: process.send_signal(signal.SIGTERM)),
        # Ctrl+C in a terminal: SIGINT to every process of the foreground group.
        ("SIGINT", lambda process: os.killpg(process.pid, signal.SIGINT)),
    ],
)
def test_a_stop_signal_stops_the_services_it_started_and_exits_1(
    name: str,
    send: Callable[[subprocess.Popen[str]], None],
    kafka_bootstrap: str,
    test_database_url: SecretStr,
) -> None:
    # A backlog large enough that the consumer is still draining it when the signal comes.
    process = start(
        kafka_bootstrap, test_database_url.get_secret_value(), "--runs", "1", "--drain-n", "20000"
    )
    deadline = time.monotonic() + TIMEOUT_S
    consumers: list[int] = []
    while not consumers:
        assert process.poll() is None, finish(process)[1]
        assert time.monotonic() < deadline, "the consumer never started"
        consumers = [c for c in children(process.pid) if "event_pipeline.consumer" in cmdline(c)]
        time.sleep(0.1)

    # The services in their own sessions: Ctrl+C reaches the script alone, which stops them in
    # order. Asserted only after the script was stopped, so a failure leaves nothing running.
    own_session = all(os.getpgid(c) != os.getpgid(process.pid) for c in consumers)
    send(process)
    out, err = finish(process, STOPPED_WITHIN_S)

    assert own_session, "a service shares the script's process group"

    assert process.returncode == 1, err
    assert f"measurement failed: stopped by {name}" in err
    assert "all logs: " in err
    assert "Traceback" not in err
    assert out == ""
    assert not [c for c in consumers if running(c)], "the consumer outlived the script"
