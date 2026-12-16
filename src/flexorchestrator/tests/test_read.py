"""Reading a dataset back: the array path gives what the row-by-row one did.

``data.read`` used to align ``{time: value}`` dicts and merge flags a row at a
time; it now works on arrays. ``read_as_before`` keeps the old algorithm, so
every read, whole or of some columns, is checked against it as well as against
the frame that was stored. Runs on memory, files and Postgres, and once on
Acquirium.
"""

import math

import flexsignal as fs
import numpy as np
import pandas as pd
import pytest

from flexorchestrator.backend.base import align
from flexorchestrator.data import (
    DATA_KIND,
    FLAG_DTYPE,
    MANIFEST,
    column_label,
    flags_label,
)
from flexorchestrator.orchestrator import LEDGERS
from flexorchestrator.signals import FLAGS_SUFFIX

MISSING = int(fs.Flag.MISSING)
OUT = int(fs.Flag.OUT_OF_RANGE)
IMPUTED = int(fs.Flag.IMPUTED_SHORT)


def head(signal, rows):
    """The first ``rows`` rows of ``signal``."""
    return fs.SignalFrame(
        signal.values.iloc[:rows], signal.flags.iloc[:rows], signal.meta
    )


def awkward_signal():
    """Columns that don't share their stamps, with sparse flags and gaps.

    - ``z``: scattered gaps, out-of-range flags on values, and a gap flagged
      more than MISSING;
    - ``a``: no values in its first half, then a value every other row, with
      an imputed flag;
    - ``m``: a value at every row but row 7;
    - ``q``: every value and no flags (stored without a flags series);
    - row 7 is a gap in every column but ``q``.
    """
    rows = 120
    index = pd.date_range("2025-03-01", periods=rows, freq="5min", tz="UTC")
    rng = np.random.default_rng(3)
    z = rng.normal(size=rows)
    z[[5, 7, 40, 41, 99]] = np.nan
    a = np.full(rows, np.nan)
    a[rows // 2 :: 2] = rng.normal(size=len(a[rows // 2 :: 2]))
    m = rng.normal(size=rows)
    m[7] = np.nan
    q = rng.normal(size=rows)
    values = pd.DataFrame({"z": z, "a": a, "m": m, "q": q}, index=index)
    flags = pd.DataFrame(
        np.where(values.isna(), MISSING, 0).astype(FLAG_DTYPE),
        index=index,
        columns=values.columns,
    )
    flags.loc[index[[3, 60, 61]], "z"] = OUT
    flags.loc[index[40], "z"] = MISSING | OUT
    flags.loc[index[rows // 2 + 4], "a"] = IMPUTED
    return fs.SignalFrame(values, flags, {c: {"units": "m^3/hr"} for c in "zamq"})


def read_as_before(backend, study, run_id, name, columns):
    """The read path before arrays: dict alignment and a row-by-row flag merge."""
    [manifest] = backend.records(study, run_id, labels=[MANIFEST])
    info = manifest.value
    wanted = info["columns"] if columns is None else list(columns)
    flagged = [c for c in info.get("flags", []) if c in wanted]
    labels = {column_label(name, c): c for c in wanted}
    labels.update({flags_label(name, c): c + FLAGS_SUFFIX for c in flagged})
    by_column = {
        labels[r.label]: dict(r.rows or [])
        for r in backend.records(study, run_id, labels=list(labels))
    }
    timestamps, aligned = align(by_column, list(labels.values()))
    index = pd.DatetimeIndex(timestamps, name="time")
    values = pd.DataFrame(
        {
            c: np.array([math.nan if v is None else v for v in aligned[c]])
            for c in wanted
        },
        index=index,
        dtype="float64",
    )
    flags = pd.DataFrame(
        np.where(values.isna().to_numpy(), MISSING, 0).astype(FLAG_DTYPE),
        index=index,
        columns=wanted,
    )
    for column in flagged:
        stored_bits = aligned[column + FLAGS_SUFFIX]
        flags[column] = np.array(
            [
                int(round(b)) if b is not None else int(flags[column].iloc[i])
                for i, b in enumerate(stored_bits)
            ],
            dtype=FLAG_DTYPE,
        )
    return values, flags


def check_read(orch, name, signal, columns=None):
    """Read ``columns`` of ``name``; check it against the old algorithm."""
    back = orch.get_data(name, columns=columns)
    run = orch._latest(name, DATA_KIND)
    ledger = orch._ledger(orch.study, LEDGERS[DATA_KIND])
    values, flags = read_as_before(orch.backend, ledger, run.run_id, name, columns)
    expected = fs.SignalFrame(values, flags, {c: back.meta[c] for c in values})
    pd.testing.assert_frame_equal(back.values, expected.values, check_exact=True)
    pd.testing.assert_frame_equal(back.flags, expected.flags, check_exact=True)
    assert (back.flags.dtypes == FLAG_DTYPE).all()
    assert back.values.index.name == "time"
    assert str(back.values.index.tz) == "UTC"
    assert list(back.values.columns) == list(columns or signal.values.columns)
    return back


@pytest.mark.on_acquirium
def test_a_dataset_with_sparse_flags_and_gaps_round_trips_exactly(orch):
    signal = awkward_signal()
    stored = orch.store_data("awkward", signal)
    assert sorted(stored.flags) == ["a", "m", "z"]
    back = check_read(orch, "awkward", signal)
    # A stored index's freq isn't kept; everything else is.
    exact = {"check_exact": True, "check_freq": False}
    pd.testing.assert_frame_equal(back.values, signal.values, **exact)
    pd.testing.assert_frame_equal(back.flags, signal.flags, **exact)
    assert back.equals(signal)
    # Columns on their own, and out of order, read as they did before.
    for columns in (["a"], ["m", "z"], ["q"], ["q", "a"]):
        check_read(orch, "awkward", signal, columns)


def test_an_appended_dataset_reads_as_before(orch):
    later = awkward_signal()
    orch.store_data("grown", head(later, 60))
    tail = fs.SignalFrame(
        later.values.iloc[60:], later.flags.iloc[60:], later.meta, later.history
    )
    orch.append_data("grown", tail)
    check_read(orch, "grown", later)
    check_read(orch, "grown", later, ["a"])


def test_a_dataset_of_one_row_and_one_with_no_flags(orch):
    one = head(awkward_signal(), 1)
    orch.store_data("one", one)
    assert orch.get_data("one").equals(one)
    plain = pd.DataFrame(
        {"x": [1.0, 2.0, 3.0]},
        index=pd.date_range("2025-01-01", periods=3, freq="h", tz="UTC"),
    )
    orch.store_data("plain", plain, {"x": "kW"})
    back = check_read(orch, "plain", fs.SignalFrame(plain))
    assert back.values["x"].tolist() == [1.0, 2.0, 3.0]
    assert (back.flags["x"] == 0).all()


@pytest.mark.unit
def test_arrays_align_as_the_dicts_did():
    """Columns on different, partly shared stamps, given out of order."""
    from flexorchestrator.backend.base import align_series, rows_to_series

    rng = np.random.default_rng(11)
    stamps = pd.date_range("2025-01-01", periods=500, freq="min", tz="UTC")
    columns = {}
    for name in ("b", "a", "c"):
        picked = np.sort(rng.choice(500, size=rng.integers(1, 400), replace=False))
        columns[name] = {
            stamps[i].to_pydatetime(): float(rng.normal()) for i in picked[::-1]
        }
    order = ["c", "never", "a", "b"]
    want_stamps, want = align(columns, order)
    got_stamps, got = align_series(
        {k: rows_to_series(list(v.items())) for k, v in columns.items()}, order
    )
    index = pd.DatetimeIndex(got_stamps).tz_localize("UTC")
    assert index.to_pydatetime().tolist() == want_stamps
    for name in order:
        expected = [math.nan if v is None else v for v in want[name]]
        np.testing.assert_array_equal(got[name], np.array(expected, dtype=float))
