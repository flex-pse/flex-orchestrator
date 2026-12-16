"""How fast is each store at the orchestrator's data workloads?

Each backend gets the same workload, through ``Orchestrator``:

- fill: ``--fill`` other studies (30 by default), each with a dataset of 20
  columns × 4,380 rows, so the store isn't empty;
- dataset: store, replace and read a 20 × 4,380 dataset (a year at two hours);
- long: store and read 2 columns × 105,120 rows (a year at five minutes);
- append: 10 appends of one day (288 rows) to that dataset, then an append
  of the same day again (all ``overlap="keep"`` skips);
- live: ``--streams`` general-store streams (100) each getting 10 batches of
  1,000 samples, then one batch sent again (all skipped);
- flagged: a SignalFrame of 36 columns × 105,120 rows, 30 of them with sparse
  quality flags and some missing values, stored as a SignalFrame and as a
  pandas DataFrame, then read back whole and 8 columns at a time.

``--cases flagged`` runs only the flagged case (no fill).

The backends:

- ``files``: a ``FileBackend`` in a temporary folder;
- ``postgres``: a ``PostgresBackend`` on a throwaway local TimescaleDB
  started with Docker Compose (``flexorchestrator.pg_service``), deleted
  afterwards. ``FLEXORCH_BENCH_PG=url`` uses a server you run instead, in a
  schema of its own that is dropped afterwards;
- ``acquirium`` (opt-in, ``--acquirium``): a managed local Acquirium, for
  reference. It can't append to a dataset.

Synthetic data only. Run it with::

    python benchmarking/bench_backends.py [--backends files postgres]
                                          [--acquirium] [--fill 30]
                                          [--cases all|flagged]
"""

import argparse
import os
import shutil
import tempfile
import time
import uuid
from datetime import UTC, datetime, timedelta

import flexsignal as fs
import numpy as np
import pandas as pd

from flexorchestrator import Orchestrator
from flexorchestrator.errors import StorageError

START = datetime(2026, 1, 1, tzinfo=UTC)
UNIT = "m^3/hr"


def frame(columns, rows, step, start=START, seed=0):
    """Return a pandas frame with a ``time`` column and random columns."""
    rng = np.random.default_rng(seed)
    data = {"time": pd.date_range(start, periods=rows, freq=step)}
    for c in range(columns):
        data[f"c{c}"] = rng.random(rows)
    return pd.DataFrame(data)


def units(df):
    """Return ``{column: UNIT}`` for every value column of ``df``."""
    return {c: UNIT for c in df.columns if c != "time"}


def flagged_signal(columns=36, rows=105_120, flagged=30, seed=0):
    """Return a SignalFrame with sparse flags and gaps: a year at five minutes."""
    rng = np.random.default_rng(seed)
    index = pd.date_range(START, periods=rows, freq="5min", name="time")
    values = pd.DataFrame(
        {f"c{c}": rng.random(rows) for c in range(columns)}, index=index
    )
    values = values.mask(rng.random(values.shape) < 0.005)
    flags = pd.DataFrame(
        np.where(values.isna(), int(fs.Flag.MISSING), 0).astype(np.uint16),
        index=index,
        columns=values.columns,
    )
    for c in range(flagged):
        rows_out = rng.random(rows) < 0.01
        flags.iloc[rows_out, c] |= int(fs.Flag.OUT_OF_RANGE)
    meta = {c: {"units": UNIT} for c in values.columns}
    return fs.SignalFrame(values, flags, meta)


def flagged(orch, clock):
    """Store a flagged 36 × 105,120 SignalFrame two ways, and read it back."""
    signal = flagged_signal()
    shape = f"{signal.values.shape[1]}×{len(signal.values):,}"
    clock(f"flagged store SignalFrame {shape}", orch.store_data, "flagged", signal)
    table = signal.values.reset_index()
    clock(
        f"flagged store pandas {shape}",
        orch.store_data,
        "plain",
        table,
        units(table),
        time_column="time",
    )
    back = clock(f"flagged read {shape}", orch.get_data, "flagged")
    assert back.equals(signal), "the flagged dataset didn't round-trip"
    some = [f"c{c}" for c in range(0, 36, 5)][:8]
    back = clock("flagged read 8 columns", orch.get_data, "flagged", columns=some)
    assert len(back.values.columns) == 8


class Clock:
    """Collect ``{step: seconds}``."""

    def __init__(self):
        """Start with no steps timed."""
        self.times = {}

    def __call__(self, step, fn, *args, **kwargs):
        """Time ``fn(*args, **kwargs)`` as ``step``; return what it returns."""
        t0 = time.perf_counter()
        out = fn(*args, **kwargs)
        self.times[step] = time.perf_counter() - t0
        return out


def workload(orch, fill, streams, cases="all"):
    """Run the workload on ``orch``; return ``{step: seconds}``."""
    clock = Clock()
    if cases == "flagged":
        orch.create_study("bench")
        flagged(orch, clock)
        return clock.times
    wide = frame(20, 4_380, "2h")

    def fill_store():
        for i in range(fill):
            orch.create_study(f"other_{i}")
            orch.store_data(
                "data", frame(20, 4_380, "2h", seed=i), units(wide), time_column="time"
            )

    clock(f"fill {fill} studies", fill_store)
    orch.create_study("bench")
    clock(
        "dataset store 20×4,380",
        orch.store_data,
        "wide",
        wide,
        units(wide),
        time_column="time",
    )
    other = frame(20, 4_380, "2h", seed=99)
    clock(
        "dataset replace 20×4,380",
        orch.store_data,
        "wide",
        other,
        units(wide),
        time_column="time",
        replace=True,
    )
    back = clock("dataset read 20×4,380", orch.get_data, "wide")
    assert len(back) == 4_380

    long = frame(2, 105_120, "5min")
    clock(
        "long store 2×105,120",
        orch.store_data,
        "long",
        long,
        units(long),
        time_column="time",
    )
    back = clock("long read 2×105,120", orch.get_data, "long")
    assert len(back) == 105_120

    end = START + timedelta(minutes=5 * 105_120)
    days = [
        frame(2, 288, "5min", start=end + timedelta(days=d), seed=d) for d in range(10)
    ]

    def appends():
        for day in days:
            orch.append_data("long", day, units(long), time_column="time")

    try:
        clock("append 10 × 1 day", appends)
        stored = clock(
            "append the last day again",
            orch.append_data,
            "long",
            days[-1],
            units(long),
            time_column="time",
        )
        assert stored.skipped == 288 and stored.appended == 0
        assert len(orch.get_data("long")) == 105_120 + 10 * 288
    except StorageError:
        clock.times["append 10 × 1 day"] = None

    batches = [
        frame(streams, 1_000, "1s", start=START + timedelta(seconds=1_000 * b), seed=b)
        for b in range(10)
    ]

    def live():
        for batch in batches:
            orch.store_streams("live", batch, units(batch), time_column="time")

    clock(f"live {streams} streams × 10 batches of 1,000", live)
    again = clock(
        "live resend one batch",
        orch.store_streams,
        "live",
        batches[-1],
        units(batches[-1]),
        time_column="time",
    )
    assert sum(again.skipped.values()) == streams * 1_000
    since = clock("live stream_end", orch.stream_end, "live", "c0")
    assert since == batches[-1]["time"].iloc[-1].to_pydatetime()
    back = clock("live read one stream", orch.get_data, source="live", streams=["c0"])
    assert len(back) == 10_000
    flagged(orch, clock)
    return clock.times


def on_files(args):
    """Run the workload on a FileBackend in a temporary folder."""
    folder = tempfile.mkdtemp(prefix="flexorch_bench_")
    try:
        from flexorchestrator.backend import FileBackend

        with Orchestrator(FileBackend(folder)) as orch:
            return workload(orch, args.fill, args.streams, args.cases)
    finally:
        shutil.rmtree(folder, ignore_errors=True)


def on_postgres(args):
    """Run the workload on Postgres: a throwaway server, or FLEXORCH_BENCH_PG."""
    from flexorchestrator import pg_service
    from flexorchestrator.backend import PostgresBackend
    from flexorchestrator.connection import DBCredentials

    url = os.environ.get("FLEXORCH_BENCH_PG")
    name = f"bench-{uuid.uuid4().hex[:8]}"
    if url is None:
        url = pg_service.start(name, port=0, trust=True).url
    schema = f"bench_{uuid.uuid4().hex[:8]}"
    credentials = None if os.environ.get("FLEXORCH_BENCH_PG") else DBCredentials()
    backend = PostgresBackend(url, schema=schema, credentials=credentials)
    try:
        print(f"  postgres: TimescaleDB {backend.timescale or 'not installed'}")
        with Orchestrator(backend) as orch:
            return workload(orch, args.fill, args.streams, args.cases)
    finally:
        backend.drop_schema()
        backend.close()
        if not os.environ.get("FLEXORCH_BENCH_PG"):
            pg_service.delete(name)


def on_acquirium(args):
    """Run the workload on a managed local Acquirium in a temporary folder."""
    folder = tempfile.mkdtemp(prefix="flexorch_bench_aq_")
    try:
        with Orchestrator(data_dir=folder) as orch:
            return workload(orch, args.fill, args.streams, args.cases)
    finally:
        shutil.rmtree(folder, ignore_errors=True)


def main():
    """Run the workload on each backend asked for and print a table."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--backends", nargs="+", default=["files", "postgres"])
    parser.add_argument("--acquirium", action="store_true")
    parser.add_argument("--fill", type=int, default=30)
    parser.add_argument("--streams", type=int, default=100)
    parser.add_argument("--cases", choices=["all", "flagged"], default="all")
    args = parser.parse_args()
    run = {"files": on_files, "postgres": on_postgres, "acquirium": on_acquirium}
    names = args.backends + (["acquirium"] if args.acquirium else [])
    results = {}
    for name in names:
        print(f"running {name} ...", flush=True)
        results[name] = run[name](args)
    steps = list(next(iter(results.values())))
    width = max(map(len, steps))
    print("\n" + "step".ljust(width) + "".join(f"{n:>12}" for n in names))
    for step in steps:
        cells = []
        for name in names:
            seconds = results[name].get(step)
            cells.append(f"{'n/a':>12}" if seconds is None else f"{seconds:>11.2f}s")
        print(step.ljust(width) + "".join(cells))


if __name__ == "__main__":
    main()
