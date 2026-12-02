"""The pure parts of the measurement script (phase 8, slice 1)."""

import pytest

from scripts.measurement import (
    SECTIONS,
    DrainRun,
    FreshnessRun,
    Report,
    Summary,
    drain_rate,
    freshness,
    missed_slots,
    percentile,
    render,
    schedule,
    summarize,
)


def test_percentile_is_nearest_rank_and_always_a_measured_value() -> None:
    values = [float(v) for v in range(1, 101)]  # 1..100
    assert percentile(values, 50) == 50
    assert percentile(values, 95) == 95
    assert percentile(values, 99) == 99
    assert percentile(values, 100) == 100
    assert percentile([3.0, 1.0, 2.0], 50) == 2  # sorts first
    # With few samples a high percentile is the maximum, not an interpolation past it.
    assert percentile([10.0, 20.0], 99) == 20
    # Ranks that are not whole numbers round up (nearest-rank), never to the nearest or down.
    assert percentile([1.0, 2.0, 3.0, 4.0, 5.0], 50) == 3
    assert percentile([float(v) for v in range(1, 11)], 91) == 10


@pytest.mark.parametrize("q", [0, -1, 100.5])
def test_percentile_rejects_a_rank_outside_0_to_100(q: float) -> None:
    with pytest.raises(ValueError, match="percentile"):
        percentile([1.0], q)


def test_percentile_and_summary_of_nothing_are_errors_not_zero() -> None:
    with pytest.raises(ValueError, match="no values"):
        percentile([], 50)
    with pytest.raises(ValueError, match="no values"):
        summarize([])


def test_summarize_converts_seconds_to_milliseconds() -> None:
    summary = summarize([0.001 * v for v in range(1, 101)])
    assert summary.n == 100
    assert summary.min_ms == pytest.approx(1)
    assert summary.p50_ms == pytest.approx(50)
    assert summary.p95_ms == pytest.approx(95)
    assert summary.p99_ms == pytest.approx(99)
    assert summary.max_ms == pytest.approx(100)


def test_schedule_is_evenly_spaced_from_the_start() -> None:
    assert schedule(100.0, rate_per_s=4, duration_s=1) == [100.0, 100.25, 100.5, 100.75]
    assert len(schedule(0.0, rate_per_s=50, duration_s=30)) == 1500
    # Always at least one send, even if rate x duration rounds to zero.
    assert schedule(5.0, rate_per_s=1, duration_s=0.1) == [5.0]


@pytest.mark.parametrize(("rate", "duration"), [(0, 1), (-1, 1), (1, 0)])
def test_schedule_rejects_a_rate_or_duration_that_is_not_positive(
    rate: float, duration: float
) -> None:
    with pytest.raises(ValueError, match="positive"):
        schedule(0.0, rate_per_s=rate, duration_s=duration)


def test_missed_slots_counts_sends_more_than_one_interval_late() -> None:
    # Rate 4: an interval of 0.25 s, exact in binary floating point, so the boundary is tested.
    due = [0.0, 0.25, 0.5, 0.75]
    sent = [0.0, 0.375, 0.75, 1.125]  # on time, half, exactly one, one and a half intervals late
    assert missed_slots(due, sent, rate_per_s=4) == 1
    with pytest.raises(ValueError, match="one actual"):
        missed_slots(due, sent[:2], rate_per_s=4)


def test_freshness_runs_from_when_each_send_was_due_not_when_it_went_out() -> None:
    # Due at 0.0, sent 0.5 s late, applied at 0.6: 0.6 s, not the 0.1 s after the send.
    # Measuring from the send would hide a sender that fell behind (coordinated omission).
    assert freshness([0.0, 1.0], ["a", "b"], {"a": 0.6, "b": 1.25}) == [0.6, 0.25]


def test_freshness_of_an_event_never_recorded_is_an_error() -> None:
    with pytest.raises(ValueError, match="no time recorded for 1 of 2"):
        freshness([0.0, 1.0], ["a", "b"], {"a": 0.6})


def test_drain_rate_spans_first_to_last_event() -> None:
    # 5 events, 4 intervals in 2 s.
    assert drain_rate(5, first_s=10.0, last_s=12.0) == 2.0
    with pytest.raises(ValueError, match="two events"):
        drain_rate(1, first_s=10.0, last_s=10.0)
    with pytest.raises(ValueError, match="two events"):
        drain_rate(5, first_s=10.0, last_s=10.0)


def summary(p50: float) -> Summary:
    return Summary(n=10, min_ms=1.0, p50_ms=p50, p95_ms=p50 * 2, p99_ms=p50 * 3, max_ms=p50 * 4)


def report(**overrides: object) -> Report:
    fields: dict[str, object] = {
        "header": {"date": "2026-11-30T10:00:00Z", "git": "abc1234"},
        "environment": {"cpu": "test CPU"},
        "settings": {"runs": "3"},
        "ingest": [summary(10), summary(30), summary(20)],
        "drain": [DrainRun(100, 500.0, 3.0), DrainRun(100, 700.0, 2.0), DrainRun(100, 600.0, 4.0)],
        "freshness": [FreshnessRun(summary(40), 0), FreshnessRun(summary(60), 2),
                      FreshnessRun(summary(50), 1)],
    }  # fmt: skip
    fields.update(overrides)
    return Report(**fields)  # type: ignore[arg-type]


def test_report_has_every_section_in_order() -> None:
    text = render(report())
    positions = [text.index(section) for section in SECTIONS]
    assert positions == sorted(positions)


def test_report_shows_every_run_and_their_median() -> None:
    lines = render(report()).splitlines()
    ingest = lines[lines.index(SECTIONS[3]) : lines.index(SECTIONS[4])]
    assert [line.split(" | ")[0] for line in ingest if line.startswith("| run")] == [
        "| run 1",
        "| run 2",
        "| run 3",
    ]
    assert "| median |  | 20.0 | 40.0 | 60.0 | 80.0 |" in ingest
    drain = lines[lines.index(SECTIONS[4]) : lines.index(SECTIONS[5])]
    assert "| median |  | 600 | 3.0 |" in drain
    fresh = lines[lines.index(SECTIONS[5]) : lines.index(SECTIONS[6])]
    assert "| run 2 | 10 | 1.0 | 60.0 | 120.0 | 240.0 | 2 |" in fresh
    # Whole rows, so two columns swapped cannot pass.
    assert "| run 2 | 10 | 30.0 | 60.0 | 90.0 | 120.0 |" in ingest
    assert "| median |  | 1.0 | 50.0 | 100.0 | 200.0 |  |" in fresh


def test_every_table_row_has_as_many_cells_as_its_header() -> None:
    table: list[str] = []
    for line in [*render(report()).splitlines(), ""]:
        if line.startswith("|"):
            table.append(line)
            continue
        if table:
            assert {row.count("|") for row in table} == {table[0].count("|")}, table
            table = []


def test_report_of_one_run_has_no_median_row() -> None:
    text = render(
        report(ingest=[summary(10)], drain=[DrainRun(5, 50.0, 1.0)],
               freshness=[FreshnessRun(summary(40), 0)])
    )  # fmt: skip
    assert "median" not in text


@pytest.mark.parametrize("section", ["header", "environment", "settings"])
def test_report_refuses_a_value_that_looks_like_a_url(section: str) -> None:
    # A database URL carries its password; the report is meant to be committed.
    leaking = {"database": "postgresql+psycopg://user:secret@127.0.0.1/db"}  # gitleaks:allow
    with pytest.raises(ValueError, match="database looks like a URL") as excinfo:
        render(report(**{section: leaking}))
    assert "secret" not in str(excinfo.value)
