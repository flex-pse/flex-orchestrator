"""Appending to a stored dataset: new rows, backfills, and what overlap does.

Runs on memory, files and Postgres (the ``orch`` fixture). Acquirium can't add
to a finished run; the backend contract tests check that it refuses.
"""

import flexsignal as fs
import numpy as np
import pandas as pd
import pytest

from flexorchestrator.errors import StorageError, TagNotFoundError

UNITS = {"flow": "m^3/hr", "power": "kW"}


def hourly(first, hours):
    """``hours`` hourly stamps from hour ``first`` of 2025-01-01 (UTC)."""
    start = pd.Timestamp("2025-01-01", tz="UTC") + pd.Timedelta(hours=first)
    return pd.date_range(start, periods=hours, freq="h")


def meter(first=0, hours=6, offset=0.0):
    index = hourly(first, hours)
    flow = np.arange(first, first + hours, dtype=float) + 10.0 + offset
    return pd.DataFrame({"flow": flow, "power": 2 * flow}, index=index)


def test_new_rows_are_added_in_time_order(orch):
    orch.store_data("log", meter(0, 6), UNITS)
    stored = orch.append_data("log", meter(6, 4))
    assert (stored.rows, stored.appended, stored.skipped, stored.replaced) == (
        10,
        4,
        0,
        0,
    )
    back = orch.get_data("log", frame="pandas")
    wanted = pd.concat([meter(0, 6), meter(6, 4)])
    assert back.index.tolist() == wanted.index.tolist()
    assert back.to_numpy().tolist() == wanted.to_numpy().tolist()
    orch.append_data("log", meter(-3, 3))  # a backfill before the start
    back = orch.get_data("log")
    assert len(back) == 13 and back.index[0] == hourly(-3, 1)[0]


def test_keep_makes_appending_again_a_no_op(orch):
    orch.store_data("log", meter(0, 6), UNITS)
    first = orch.append_data("log", meter(4, 6))  # 2 overlap, 4 new
    assert (first.appended, first.skipped, first.rows) == (4, 2, 10)
    again = orch.append_data("log", meter(4, 6))
    assert (again.appended, again.skipped, again.rows) == (0, 6, 10)
    # The stored rows won: the overlap kept the first values.
    back = orch.get_data("log", frame="pandas")
    assert back["flow"].tolist() == [10.0 + i for i in range(10)]


def test_error_writes_nothing(orch):
    orch.store_data("log", meter(0, 6), UNITS)
    with pytest.raises(StorageError, match="2 row.*already stored"):
        orch.append_data("log", meter(4, 4), overlap="error")
    assert len(orch.get_data("log")) == 6
    assert orch.append_data("log", meter(6, 2), overlap="error").appended == 2


def test_replace_overwrites_values_and_flags(orch):
    raw = meter(0, 6)
    raw.iloc[2, 0] = 500.0
    pipeline = fs.Pipeline([fs.clean.Range("flow", max=100.0)], name="clean")
    clean = fs.run(pipeline.spec, fs.SignalFrame.from_frame(raw, units=UNITS)).signal
    orch.store_data("log", clean)
    assert orch.get_data("log").describe_flags("flow", raw.index[2]) == ["OUT_OF_RANGE"]
    fixed = meter(2, 2, offset=100.0)  # rows 2 and 3, corrected
    fixed.iloc[1, 1] = np.nan  # power at row 3 becomes a gap
    stored = orch.append_data("log", fixed, overlap="replace")
    assert (stored.appended, stored.replaced, stored.rows) == (0, 2, 6)
    back = orch.get_data("log")
    assert back.stream("flow").tolist()[2:4] == [112.0, 113.0]
    assert back.describe_flags("flow", raw.index[2]) == []  # old flag gone
    assert np.isnan(back.stream("power").iloc[3])
    assert back.describe_flags("power", raw.index[3]) == ["MISSING"]
    assert back.stream("power").iloc[2] == 224.0


def test_a_column_left_out_is_a_gap_at_the_new_rows(orch):
    orch.store_data("log", meter(0, 4), UNITS)
    orch.append_data("log", meter(4, 3)[["flow"]])
    power = orch.get_data("log", columns=["power"])
    assert len(power) == 7  # its gaps keep the new rows' timestamps
    assert power.stream("power").isna().tolist() == [False] * 4 + [True] * 3
    assert power.describe_flags("power", hourly(5, 1)[0]) == ["MISSING"]


def test_what_cant_be_appended(orch):
    orch.store_data("log", meter(0, 4), UNITS)
    with pytest.raises(StorageError, match="no column 'heat'"):
        orch.append_data("log", meter(4, 2).assign(heat=1.0))
    with pytest.raises(StorageError, match="not 'W'"):
        orch.append_data("log", meter(4, 2), {"power": "W"})
    other = fs.SignalFrame.from_frame(meter(4, 2), meta={"flow": {"source": "x"}})
    orch.store_data(
        "tagged",
        fs.SignalFrame.from_frame(meter(0, 2), meta={"flow": {"source": "historian"}}),
    )
    with pytest.raises(StorageError, match="source 'historian', not 'x'"):
        orch.append_data("tagged", other)
    with pytest.raises(TagNotFoundError):
        orch.append_data("nope", meter(0, 2))
    with pytest.raises(ValueError, match="overlap must be"):
        orch.append_data("log", meter(4, 2), overlap="merge")
    assert len(orch.get_data("log")) == 4


def test_the_history_records_each_append(orch):
    orch.store_data("log", meter(0, 4), UNITS)
    orch.append_data("log", meter(4, 2))
    orch.append_data("log", meter(4, 2))  # nothing new: no entry
    [entry] = orch.get_data("log").history
    assert entry["step"] == "append"
    assert (entry["rows"], entry["replaced"], entry["overlap"]) == (2, 0, "keep")
    assert entry["start"].startswith("2025-01-01T04:00")


def test_metadata_missing_before_is_filled_in(orch):
    orch.store_data("log", meter(0, 2), UNITS)
    tagged = fs.SignalFrame.from_frame(
        meter(2, 2), units=UNITS, meta={"flow": {"source": "FT-101"}}
    )
    orch.append_data("log", tagged)
    back = orch.get_data("log")
    assert back.meta["flow"].source == "FT-101"
    assert back.units == UNITS
