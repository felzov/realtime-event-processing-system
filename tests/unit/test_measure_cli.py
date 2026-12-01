"""`scripts/measure.py`'s argument and setting checks, which run before anything is touched."""

import argparse
import signal
from collections.abc import Sequence
from datetime import UTC, datetime

import pytest
from pydantic import SecretStr

import scripts.measure as measure
from scripts.measure import main
from scripts.measurement import DrainRun, FreshnessRun, Report, summarize

DATABASE = "postgresql+psycopg://user:s3cret-value@127.0.0.1:5432/event_pipeline"  # gitleaks:allow


@pytest.fixture(autouse=True)
def stack(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TEST_DATABASE_URL", DATABASE + "_test")
    monkeypatch.setenv("TEST_KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")


def test_a_database_not_ending_in_test_is_refused_without_printing_its_url(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("TEST_DATABASE_URL", DATABASE)
    assert main([]) == 2
    out, err = capsys.readouterr()
    assert "ending in '_test'" in err
    assert "s3cret-value" not in out + err
    assert "127.0.0.1" not in out + err


@pytest.mark.parametrize("variable", ["TEST_DATABASE_URL", "TEST_KAFKA_BOOTSTRAP_SERVERS"])
def test_a_missing_setting_exits_2_and_names_it(
    variable: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv(variable)
    assert main([]) == 2
    assert f"{variable} is not set" in capsys.readouterr().err


def test_a_value_that_is_not_a_database_url_exits_2(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("TEST_DATABASE_URL", "not a url")
    assert main([]) == 2
    assert "not a database URL" in capsys.readouterr().err


@pytest.mark.parametrize(
    "argv",
    [
        ["--runs", "0"],
        ["--drain-n", "-5"],
        ["--rate", "0"],
        ["--duration-s", "nan"],
        ["--rate", "inf"],
        ["--drain-n", "1"],
        ["--x"],
        # Every event id of one count is bound as its own parameter: at most 65,535.
        ["--drain-n", "65536"],
        ["--ingest-n", "65500", "--ingest-warmup", "36"],
        ["--rate", "1000", "--duration-s", "65.536"],
        # Refused from the formula, without building a schedule of 10^18 sends.
        ["--rate", "1e9", "--duration-s", "1e9"],
    ],
)
def test_invalid_arguments_exit_2(argv: list[str]) -> None:
    with pytest.raises(SystemExit) as excinfo:
        main(argv)
    assert excinfo.value.code == 2


@pytest.mark.parametrize("variable", ["CONSUMER_POLL_TIMEOUT_S", "db_statement_timeout_ms"])
def test_an_exported_setting_is_refused_without_printing_its_value(
    variable: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # The services run with the shipped defaults (Service drops these variables); a report built
    # from the exported value would describe a configuration that was not measured.
    monkeypatch.setenv(variable, "4321")
    assert main([]) == 2
    err = capsys.readouterr().err
    assert variable in err
    assert "4321" not in err


def test_the_report_records_the_arguments_main_was_given(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # Not this process's own sys.argv (pytest's, here).
    def fake(
        args: argparse.Namespace, kafka: str, database_url: SecretStr, command: Sequence[str]
    ) -> Report:
        header = measure.report_header(datetime.now(UTC), command)
        one = summarize([0.01])
        return Report(header, {}, {}, [one], [DrainRun(2, 1.0, 1.0)], [FreshnessRun(one, 0)])

    monkeypatch.setattr(measure, "measure", fake)
    assert main(["--runs", "1"]) == 0
    assert "- command: make measure ARGS='--runs 1'" in capsys.readouterr().out


def test_counts_up_to_the_bind_parameter_limit_are_accepted() -> None:
    args = measure.parse_arguments(
        [
            "--drain-n",
            "65535",
            "--ingest-n",
            "65485",
            "--ingest-warmup",
            "50",
            "--rate",
            "1000",
            "--duration-s",
            "65.535",
        ]
    )
    assert args.drain_n == measure.MAX_COUNTED_EVENTS == 65_535


def test_main_handles_every_stop_signal_while_measuring_and_restores_the_handlers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # SIGHUP too: the services run in their own sessions, so a closed terminal reaches only the
    # script, and it must stop them instead of dying on the default action.
    stop_signals = (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)
    before = {signum: signal.getsignal(signum) for signum in stop_signals}
    during: dict[int, object] = {}

    def fake(
        args: argparse.Namespace, kafka: str, database_url: SecretStr, command: Sequence[str]
    ) -> Report:
        during.update({signum: signal.getsignal(signum) for signum in stop_signals})
        raise measure.MeasurementError("stub")

    monkeypatch.setattr(measure, "measure", fake)

    assert main([]) == 1
    assert during == {signum: measure._on_stop_signal for signum in stop_signals}
    assert {signum: signal.getsignal(signum) for signum in stop_signals} == before


def test_a_rate_times_duration_beyond_any_count_exits_2() -> None:
    # Both finite, but the product overflows to infinity: refused, not an OverflowError.
    with pytest.raises(SystemExit) as excinfo:
        main(["--rate", "1e200", "--duration-s", "1e200"])
    assert excinfo.value.code == 2
