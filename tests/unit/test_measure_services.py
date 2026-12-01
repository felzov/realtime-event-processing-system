"""`scripts/measure.py`'s process handling and error reporting, with stand-in processes.

The stand-ins are tiny Python processes, so these tests need neither Kafka nor PostgreSQL. The
real API and consumer are exercised by `tests/integration/test_measure.py`.
"""

import argparse
import os
import signal
import sys
import threading
import time
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest
from pydantic import SecretStr

import scripts.measure as measure
from scripts.measure import (
    MeasurementError,
    Run,
    Service,
    backlog_rate,
    recorded,
    report_header,
    wait_until,
)

PASSWORD = "s3cret-value"  # gitleaks:allow
# Nothing listens on port 1: a connection is refused at once.
UNREACHABLE = f"postgresql+psycopg://user:{PASSWORD}@127.0.0.1:1/event_pipeline_test"


def stand_in(tmp_path: Path, name: str, code: str, **kwargs: str) -> Service:
    return Service(name, [sys.executable, "-c", code], {}, tmp_path, **kwargs)


def wait_for_log(service: Service, text: str) -> None:
    deadline = time.monotonic() + 10
    while text not in service.log_path.read_text():
        assert time.monotonic() < deadline, f"{service.name} never logged {text!r}"
        time.sleep(0.05)


SLEEPER = "print('started', flush=True); import time; time.sleep(30)"


def test_a_plain_service_is_clean_only_with_status_0(tmp_path: Path) -> None:
    ok = stand_in(tmp_path, "ok", "pass")
    ok.process.wait()
    ok.stop()
    assert ok.stopped_cleanly()
    failed = stand_in(tmp_path, "failed", "import sys; sys.exit(3)")
    failed.process.wait()
    failed.stop()
    assert not failed.stopped_cleanly()


def test_sigterm_counts_as_clean_only_with_the_shutdown_marker_in_the_log(tmp_path: Path) -> None:
    # uvicorn raises SIGTERM again after a clean shutdown; a process killed by the signal before
    # it got that far has the same status but not the line.
    marker = "Application shutdown complete."
    graceful = stand_in(
        tmp_path,
        "graceful",
        "import os, signal, time\n"
        "def stop(*_):\n"
        f"    print({marker!r}, flush=True)\n"
        "    signal.signal(signal.SIGTERM, signal.SIG_DFL)\n"
        "    os.kill(os.getpid(), signal.SIGTERM)\n"
        "signal.signal(signal.SIGTERM, stop)\n"
        "print('started', flush=True)\n"
        "time.sleep(30)\n",
        stop_marker=marker,
    )
    killed = stand_in(tmp_path, "killed", SLEEPER, stop_marker=marker)
    for service in (graceful, killed):
        wait_for_log(service, "started")
        assert service.stop() == -signal.SIGTERM
    assert graceful.stopped_cleanly()
    assert not killed.stopped_cleanly()


def test_stop_kills_a_service_that_ignores_sigterm(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(measure, "STOP_TIMEOUT_S", 0.5)
    stubborn = stand_in(
        tmp_path,
        "stubborn",
        "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
        "print('started', flush=True); time.sleep(30)",
    )
    wait_for_log(stubborn, "started")
    assert stubborn.stop() == -signal.SIGKILL
    assert not stubborn.stopped_cleanly()


def test_waiting_names_a_service_that_died_with_its_status_and_log(tmp_path: Path) -> None:
    dead = stand_in(tmp_path, "consumer", "print('the last words'); import sys; sys.exit(3)")
    dead.process.wait()
    with pytest.raises(MeasurementError) as excinfo:
        wait_until(lambda: False, "the events", 5, [dead])
    message = str(excinfo.value)
    assert "consumer exited with status 3 while waiting for the events" in message
    assert "the last words" in message
    dead.stop()


def test_a_timeout_says_how_far_it_got_and_shows_every_log(tmp_path: Path) -> None:
    alive = stand_in(tmp_path, "api", SLEEPER)
    wait_for_log(alive, "started")
    try:
        with pytest.raises(MeasurementError) as excinfo:
            wait_until(lambda: False, "the events", 0.3, [alive], progress=lambda: "3 of 5")
    finally:
        alive.stop()
    message = str(excinfo.value)
    assert "timed out after 0 s waiting for the events (3 of 5)" in message
    assert "last lines of the api log:\nstarted" in message


def test_a_service_whose_start_fails_leaves_no_open_log(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(*_: object, **__: object) -> None:
        raise OSError("no such program")

    monkeypatch.setattr("subprocess.Popen", refuse)
    opened: list[object] = []
    real_open = Path.open

    def spy(self: Path, *args: object, **kwargs: object) -> object:
        handle = real_open(self, *args, **kwargs)  # type: ignore[call-overload]
        opened.append(handle)
        return handle

    monkeypatch.setattr(Path, "open", spy)
    with pytest.raises(OSError, match="no such program"):
        stand_in(tmp_path, "never", "pass")
    assert [handle.closed for handle in opened] == [True]  # type: ignore[attr-defined]


def run_for(tmp_path: Path, database_url: str = UNREACHABLE) -> Run:
    return Run("127.0.0.1:1", SecretStr(database_url), tmp_path)


def test_a_request_that_fails_is_a_measurement_error_naming_the_dead_service(
    tmp_path: Path,
) -> None:
    def refused(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    run = run_for(tmp_path)
    dead = stand_in(tmp_path, "api", "print('crashed'); import sys; sys.exit(1)")
    dead.process.wait()
    with httpx.Client(transport=httpx.MockTransport(refused), base_url="http://api") as client:
        with pytest.raises(MeasurementError, match="POST /events failed: ConnectError") as alone:
            run.post(client, [])
        with pytest.raises(MeasurementError) as with_dead:
            run.post(client, [dead])
    assert "api" not in str(alone.value).replace("/events", "")
    assert "api exited with status 1" in str(with_dead.value)
    assert "crashed" in str(with_dead.value)
    dead.stop()
    run.close()


def test_an_answer_other_than_202_is_a_measurement_error(tmp_path: Path) -> None:
    run = run_for(tmp_path)
    transport = httpx.MockTransport(lambda request: httpx.Response(503))
    with (
        httpx.Client(transport=transport, base_url="http://api") as client,
        pytest.raises(MeasurementError, match="answered 503, not 202"),
    ):
        run.post(client, [])
    run.close()


def test_a_database_error_is_a_measurement_error_without_the_password(tmp_path: Path) -> None:
    run = run_for(tmp_path)
    with pytest.raises(MeasurementError, match="OperationalError") as excinfo:
        recorded(run.engine, [str(uuid.uuid4())])
    assert PASSWORD not in str(excinfo.value)
    run.close()


def test_the_api_is_stopped_when_the_consumer_fails_to_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = run_for(tmp_path)
    started: list[Service] = []

    def api(port: int) -> Service:
        started.append(stand_in(tmp_path, "api", SLEEPER))
        return started[-1]

    def consumer(name: str) -> Service:
        raise OSError("cannot start the consumer")

    monkeypatch.setattr(run, "api", api)
    monkeypatch.setattr(run, "consumer", consumer)
    args = argparse.Namespace(ingest_warmup=1, ingest_n=1, rate=1.0, duration_s=1.0)
    with pytest.raises(OSError, match="cannot start the consumer"):
        run.ingest_and_freshness(args)
    assert not started[0].alive()
    run.close()


def test_the_header_does_not_claim_uncommitted_changes_when_git_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(measure, "git", lambda *args: None)
    header = report_header(datetime(2026, 11, 30, 10, 0, tzinfo=UTC), ["--runs", "1"])
    assert header["git"] == "unknown"
    assert header["date"] == "2026-11-30T10:00:00Z"
    assert header["command"] == "make measure ARGS='--runs 1'"


def test_the_header_marks_uncommitted_changes(monkeypatch: pytest.MonkeyPatch) -> None:
    answers = {"rev-parse": "abc1234", "status": " M scripts/measure.py"}
    monkeypatch.setattr(measure, "git", lambda *args: answers[args[0]])
    header = report_header(datetime(2026, 11, 30, tzinfo=UTC), [])
    assert header["git"] == "abc1234 (with uncommitted changes)"


def test_logs_are_kept_and_named_when_a_measurement_fails() -> None:
    with pytest.raises(MeasurementError) as excinfo, measure.workdir() as path:
        (path / "consumer-drain.log").write_text("kept")
        raise MeasurementError("timed out")
    assert f"all logs: {path}" in str(excinfo.value)
    assert (path / "consumer-drain.log").read_text() == "kept"
    (path / "consumer-drain.log").unlink()
    path.rmdir()


def test_logs_are_removed_after_a_measurement_that_succeeded() -> None:
    with measure.workdir() as path:
        (path / "api.log").write_text("done")
    assert not path.exists()


@pytest.fixture
def sigterm_handler() -> Iterator[None]:
    """The script's handler installed for SIGTERM and SIGINT, with a clear stop flag; all
    restored afterwards."""
    measure.STOP.clear()
    previous = {
        signum: signal.signal(signum, measure._on_stop_signal) for signum in measure.STOP_SIGNALS
    }
    try:
        yield
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)
        measure.STOP.clear()


def sigterm_self() -> None:
    os.kill(os.getpid(), signal.SIGTERM)
    # Python runs the handler between bytecodes; give it a moment to have run.
    deadline = time.monotonic() + 5
    while not measure.STOP.is_set() and time.monotonic() < deadline:
        time.sleep(0.01)


@pytest.mark.usefixtures("sigterm_handler")
def test_sigterm_only_sets_the_stop_flag_even_when_repeated() -> None:
    # Raising from the handler would interrupt whatever runs at that moment, a database driver
    # included (2 of 6 runs of the integration test ended in its traceback).
    sigterm_self()  # does not raise
    assert measure.STOP.is_set()
    sigterm_self()  # nor does a second one
    assert measure.STOP.is_set()


@pytest.mark.usefixtures("sigterm_handler")
def test_waiting_stops_at_the_next_poll_once_stop_is_requested(tmp_path: Path) -> None:
    alive = stand_in(tmp_path, "api", SLEEPER)
    wait_for_log(alive, "started")
    threading.Timer(0.3, sigterm_self).start()
    began = time.monotonic()
    try:
        with pytest.raises(measure.TerminatedError, match="stopped by SIGTERM"):
            wait_until(lambda: False, "the events", 30, [alive])
    finally:
        alive.stop()
    assert time.monotonic() - began < 0.3 + 2 * measure.POLL_S + 0.5


@pytest.mark.usefixtures("sigterm_handler")
def test_no_request_is_sent_once_stop_is_requested(tmp_path: Path) -> None:
    sent: list[httpx.Request] = []

    def accept(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        return httpx.Response(202)

    run = run_for(tmp_path)
    sigterm_self()
    with (
        httpx.Client(transport=httpx.MockTransport(accept), base_url="http://api") as client,
        pytest.raises(measure.TerminatedError),
    ):
        run.post(client, [])
    assert sent == []
    run.close()


@pytest.mark.usefixtures("sigterm_handler")
def test_a_second_sigterm_does_not_cut_the_cleanup_short(tmp_path: Path) -> None:
    # Stop was requested and the services are being stopped one by one. A second SIGTERM while
    # the first one takes a second to stop must not abandon the others.
    slow = stand_in(
        tmp_path,
        "slow",
        "import signal, sys, time\n"
        "def stop(*_):\n"
        "    time.sleep(1)\n"
        "    sys.exit(0)\n"
        "signal.signal(signal.SIGTERM, stop)\n"
        "print('started', flush=True)\n"
        "time.sleep(30)\n",
    )
    other = stand_in(tmp_path, "other", SLEEPER)
    for service in (slow, other):
        wait_for_log(service, "started")
    try:
        sigterm_self()
        threading.Timer(0.3, os.kill, (os.getpid(), signal.SIGTERM)).start()
        for service in (slow, other):
            service.stop()
        assert not slow.alive()
        assert not other.alive(), "the second SIGTERM left a service running"
    finally:
        for service in (slow, other):
            if service.alive():
                service.process.kill()
                service.process.wait()


def test_a_backlog_applied_within_one_clock_tick_is_a_measurement_error() -> None:
    assert backlog_rate(3, [10.0, 10.5, 11.0]) == 2.0
    with pytest.raises(MeasurementError, match="within one clock tick; use a larger --drain-n"):
        backlog_rate(3, [10.0, 10.0, 10.0])


@pytest.mark.usefixtures("sigterm_handler")
def test_sigint_only_sets_the_stop_flag_and_is_named_in_the_error() -> None:
    # Ctrl+C: the same flag as SIGTERM, instead of a KeyboardInterrupt raised wherever the script
    # happens to be (a traceback, and the services' log directory never printed).
    os.kill(os.getpid(), signal.SIGINT)
    deadline = time.monotonic() + 5
    while not measure.STOP.is_set() and time.monotonic() < deadline:
        time.sleep(0.01)

    with pytest.raises(measure.TerminatedError, match=r"^stopped by SIGINT$"):
        measure.check_stop()
