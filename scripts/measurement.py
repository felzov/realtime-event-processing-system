"""The pure parts of `scripts/measure.py` (phase 8): statistics, the fixed-rate send schedule and
the Markdown report. No I/O, so the unit tests need nothing running.

Percentiles are nearest-rank: always a value that was measured, never an interpolation between
two. With few samples the high percentiles are the maximum; the report prints `n` next to them.
"""

import math
import statistics
from collections.abc import Sequence
from dataclasses import dataclass


def percentile(values: Sequence[float], q: float) -> float:
    """The nearest-rank `q`th percentile, 0 < q <= 100."""
    if not values:
        raise ValueError("no values")
    if not 0 < q <= 100:
        raise ValueError(f"percentile must be in (0, 100], got {q}")
    ordered = sorted(values)
    return ordered[math.ceil(q / 100 * len(ordered)) - 1]


@dataclass(frozen=True)
class Summary:
    """A latency distribution, in milliseconds."""

    n: int
    min_ms: float
    p50_ms: float
    p95_ms: float
    p99_ms: float
    max_ms: float


def summarize(seconds: Sequence[float]) -> Summary:
    if not seconds:
        raise ValueError("no values")
    ms = [s * 1000 for s in seconds]
    return Summary(
        n=len(ms),
        min_ms=min(ms),
        p50_ms=percentile(ms, 50),
        p95_ms=percentile(ms, 95),
        p99_ms=percentile(ms, 99),
        max_ms=max(ms),
    )


def scheduled_count(rate_per_s: float, duration_s: float) -> int:
    """How many sends `schedule` gives, without building it."""
    if rate_per_s <= 0 or duration_s <= 0:
        raise ValueError("rate and duration must be positive")
    return max(1, round(rate_per_s * duration_s))


def schedule(start: float, rate_per_s: float, duration_s: float) -> list[float]:
    """When each send is due at a fixed rate: `start`, `start + 1/rate`, ...

    Freshness is measured from these times, not from when a send happened, so a sender that falls
    behind shows up as added delay instead of being hidden (coordinated omission).
    """
    count = scheduled_count(rate_per_s, duration_s)
    return [start + i / rate_per_s for i in range(count)]


def missed_slots(scheduled: Sequence[float], actual: Sequence[float], rate_per_s: float) -> int:
    """How many sends started more than one interval (1/rate) after they were due."""
    if len(scheduled) != len(actual):
        raise ValueError("one actual send time per scheduled one")
    interval = 1 / rate_per_s
    return sum(1 for due, sent in zip(scheduled, actual, strict=True) if sent - due > interval)


def drain_rate(count: int, first_s: float, last_s: float) -> float:
    """Events per second between the first and the last event's transaction start."""
    if count < 2 or last_s <= first_s:
        raise ValueError("a rate needs at least two events at different times")
    return (count - 1) / (last_s - first_s)


def freshness(
    due: Sequence[float], event_ids: Sequence[str], applied: dict[str, float]
) -> list[float]:
    """Each event's delay from when its send was due (not when it went out) to when it was
    applied, in the order sent."""
    missing = sum(1 for event_id in event_ids if event_id not in applied)
    if missing:
        raise ValueError(f"no time recorded for {missing} of {len(event_ids)} events")
    return [applied[event_id] - at for event_id, at in zip(event_ids, due, strict=True)]


@dataclass(frozen=True)
class DrainRun:
    count: int
    events_per_s: float
    # From starting the consumer process to the last event recorded: includes start and group join.
    wall_s: float


@dataclass(frozen=True)
class FreshnessRun:
    summary: Summary
    missed: int


@dataclass(frozen=True)
class Report:
    header: dict[str, str]
    environment: dict[str, str]
    settings: dict[str, str]
    ingest: list[Summary]
    drain: list[DrainRun]
    freshness: list[FreshnessRun]


SECTIONS = (
    "# Measurement report",
    "## Environment",
    "## Settings",
    "## M1 ingest latency",
    "## M2 consumer drain rate",
    "## M3 end-to-end freshness",
    "## How to read this",
)

NOTES = """\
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
  figures describe this setup, not a capacity. Percentiles are nearest-rank."""


def _ms(value: float) -> str:
    return f"{value:.1f}"


def _table(head: Sequence[str], rows: Sequence[Sequence[str]]) -> list[str]:
    lines = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    lines += ["| " + " | ".join(row) + " |" for row in rows]
    return lines


def _summary_rows(label: Sequence[str], runs: Sequence[Summary]) -> list[list[str]]:
    rows = [
        [label[i], str(s.n), _ms(s.p50_ms), _ms(s.p95_ms), _ms(s.p99_ms), _ms(s.max_ms)]
        for i, s in enumerate(runs)
    ]
    if len(runs) > 1:
        rows.append(
            [
                "median",
                "",
                *(
                    _ms(statistics.median(getattr(s, f) for s in runs))
                    for f in ("p50_ms", "p95_ms", "p99_ms", "max_ms")
                ),
            ]
        )
    return rows


def _check_no_url(section: dict[str, str]) -> None:
    # The report is meant to be committed: a URL here would carry the database password.
    for key, value in section.items():
        if "://" in value:
            raise ValueError(f"{key} looks like a URL; the report must not contain one")


def render(report: Report) -> str:
    for section in (report.header, report.environment, report.settings):
        _check_no_url(section)
    runs = [f"run {i + 1}" for i in range(max(len(report.ingest), len(report.drain), 1))]
    lines = [SECTIONS[0], ""]
    lines += [f"- {k}: {v}" for k, v in report.header.items()]
    lines += ["", SECTIONS[1], ""]
    lines += [f"- {k}: {v}" for k, v in report.environment.items()]
    lines += ["", SECTIONS[2], ""]
    lines += [f"- {k}: {v}" for k, v in report.settings.items()]

    lines += ["", SECTIONS[3], ""]
    lines += _table(
        ["", "n", "p50 ms", "p95 ms", "p99 ms", "max ms"], _summary_rows(runs, report.ingest)
    )

    lines += ["", SECTIONS[4], ""]
    drain_rows = [
        [runs[i], str(d.count), f"{d.events_per_s:.0f}", f"{d.wall_s:.1f}"]
        for i, d in enumerate(report.drain)
    ]
    if len(report.drain) > 1:
        drain_rows.append(
            [
                "median",
                "",
                f"{statistics.median(d.events_per_s for d in report.drain):.0f}",
                f"{statistics.median(d.wall_s for d in report.drain):.1f}",
            ]
        )
    lines += _table(["", "n", "events/s", "wall s"], drain_rows)

    lines += ["", SECTIONS[5], ""]
    fresh_rows = [
        [runs[i], str(f.summary.n), _ms(f.summary.min_ms), _ms(f.summary.p50_ms),
         _ms(f.summary.p95_ms), _ms(f.summary.max_ms), str(f.missed)]
        for i, f in enumerate(report.freshness)
    ]  # fmt: skip
    if len(report.freshness) > 1:
        fresh_rows.append(
            [
                "median",
                "",
                *(
                    _ms(statistics.median(getattr(f.summary, a) for f in report.freshness))
                    for a in ("min_ms", "p50_ms", "p95_ms", "max_ms")
                ),
                "",
            ]
        )
    lines += _table(["", "n", "min ms", "p50 ms", "p95 ms", "max ms", "missed"], fresh_rows)

    lines += ["", SECTIONS[6], "", NOTES, ""]
    return "\n".join(lines)
