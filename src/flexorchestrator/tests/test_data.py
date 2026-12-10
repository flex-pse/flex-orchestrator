"""The data API on the memory backend."""

from datetime import UTC, datetime, timedelta

import flexsignal as fs
import numpy as np
import pandas as pd
import polars as pl
import pytest

from flexorchestrator.data import MANIFEST, qudt_unit
from flexorchestrator.errors import (
    AmbiguousColumnError,
    StorageError,
    StudyNotFoundError,
    TagExistsError,
    TagNotFoundError,
)
from flexorchestrator.export import UnitMapper
from flexorchestrator.orchestrator import Orchestrator

pytestmark = pytest.mark.unit

T0 = datetime(2025, 1, 1)
STAMPS = [T0 + timedelta(minutes=15 * i) for i in range(4)]
UTC_STAMPS = [t.replace(tzinfo=UTC) for t in STAMPS]


@pytest.fixture
def memory_orch(memory_backend):
    orch = Orchestrator(memory_backend)
    orch.create_study("example_a")
    return orch


def biogas():
    return pd.DataFrame(
        {"biogas_volume": [1.0, 2.0, None, 4.0], "flow_in_feed": [10.0, 11, 12, 13]},
        index=pd.DatetimeIndex(STAMPS),
    )


def test_store_and_read_back(memory_orch):
    stored = memory_orch.store_data(
        "biogas_data", biogas(), units={"biogas_volume": "m3/day"}
    )
    assert (stored.columns, stored.rows) == (["biogas_volume", "flow_in_feed"], 4)
    signal = memory_orch.get_data("biogas_data")
    assert isinstance(signal, fs.SignalFrame)
    assert signal.units == {"biogas_volume": "m3/day", "flow_in_feed": None}
    assert signal.describe_flags("biogas_volume", UTC_STAMPS[2]) == ["MISSING"]
    df = memory_orch.get_data("biogas_data", frame="polars")
    assert isinstance(df, pl.DataFrame)
    assert df.columns == ["time", "biogas_volume", "flow_in_feed"]
    assert df["time"].to_list() == UTC_STAMPS
    assert df["biogas_volume"].to_list() == [1.0, 2.0, None, 4.0]


def test_layout_in_the_data_ledger(memory_orch):
    memory_orch.store_data("biogas_data", biogas(), units={"biogas_volume": "m3/day"})
    ledger = "example_a::data"
    [run] = memory_orch.backend.runs(ledger)
    assert run.metadata["flexorch_kind"] == "data"
    assert run.metadata["flexorch_tag"] == "biogas_data"
    column = memory_orch.backend.variable(ledger, "biogas_data/biogas_volume")
    assert (column.role, column.kind) == ("input", "timeseries")
    assert column.metadata == {
        "dataset": "biogas_data",
        "column": "biogas_volume",
        "source_unit": "m3/day",
    }
    [manifest] = memory_orch.backend.records(ledger, run.run_id, labels=[MANIFEST])
    assert manifest.value["columns"] == ["biogas_volume", "flow_in_feed"]
    assert manifest.value["source_units"] == {
        "biogas_volume": "m3/day",
        "flow_in_feed": None,
    }
    assert (manifest.value["rows"], manifest.value["start"]) == (
        4,
        "2025-01-01T00:00:00+00:00",
    )
    # biogas_volume has a gap, so its flags are stored; flow_in_feed has none.
    assert manifest.value["flags"] == ["biogas_volume"]
    assert manifest.value["signal"]["history"] == []
    assert manifest.value["signal"]["streams"]["biogas_volume"]["units"] == "m3/day"
    flags = memory_orch.backend.variable(ledger, "biogas_data/biogas_volume__flags")
    assert flags.metadata == {
        "dataset": "biogas_data",
        "column": "biogas_volume",
        "flags": True,
    }
    assert (
        memory_orch.backend.variable(ledger, "biogas_data/flow_in_feed__flags") is None
    )


def test_columns_window_and_pandas(memory_orch):
    memory_orch.store_data("biogas_data", biogas())
    df = memory_orch.get_data(
        "biogas_data",
        columns=["flow_in_feed"],
        start=STAMPS[1],
        end=STAMPS[2],
        frame="pandas",
    )
    assert list(df.columns) == ["flow_in_feed"]
    assert df["flow_in_feed"].tolist() == [11.0, 12.0]
    assert str(df.index.tz) == "UTC"


def test_orchestrator_default_frame(memory_backend):
    assert Orchestrator(memory_backend).frame == "signal"
    orch = Orchestrator(memory_backend, frame="pandas")
    orch.create_study("s")
    orch.store_data("d", biogas())
    assert isinstance(orch.get_data("d"), pd.DataFrame)
    with pytest.raises(ValueError, match="frame must be"):
        Orchestrator(memory_backend, frame="arrow")


def test_polars_input(memory_orch):
    df = pl.DataFrame({"when": STAMPS, "x": [1.0, 2.0, 3.0, 4.0]})
    memory_orch.store_data("p", df, units={"x": "kW"})
    signal = memory_orch.get_data("p")
    assert signal.stream("x").tolist() == [1.0, 2.0, 3.0, 4.0]
    assert signal.units == {"x": "kW"}


def cleaned():
    """A meter cleaned by a flex-signal pipeline: flags, metadata and history."""
    index = pd.date_range("2025-01-01", periods=24, freq="h", tz="UTC")
    raw = pd.DataFrame(
        {"flow": np.linspace(10.0, 20.0, 24), "power": np.linspace(1.0, 2.0, 24)},
        index=index,
    )
    raw.iloc[3, 0] = 500.0  # out of range
    raw.iloc[8:10, 0] = np.nan  # a short gap
    raw.iloc[15, :] = np.nan  # a row with no values at all
    meter = fs.SignalFrame.from_frame(
        raw,
        units={"flow": "m^3/hr", "power": "kW"},
        meta={"flow": {"source": "historian FT-101", "description": "feed"}},
        timestamp="end",
    )
    pipeline = fs.Pipeline(
        [
            fs.clean.Range("flow", max=100.0),
            fs.impute.Interpolate("flow", max_gap="3h"),
        ],
        name="clean",
    )
    return fs.run(pipeline.spec, meter).signal


def test_a_signal_frame_comes_back_as_it_went_in(memory_orch):
    clean = cleaned()
    stored = memory_orch.store_data("clean", clean)
    assert stored.flags == ["flow", "power"]  # power: only its gap's MISSING
    back = memory_orch.get_data("clean")
    assert back.equals(clean)  # values, flags and stream metadata
    assert back.history == clean.history and len(back.history) == 2
    assert back.meta["flow"].source == "historian FT-101"
    assert back.flag_counts()["flow"]["flags"] == clean.flag_counts()["flow"]["flags"]


def test_a_signal_frame_by_column_and_window(memory_orch):
    clean = cleaned()
    memory_orch.store_data("clean", clean)
    part = memory_orch.get_data(
        "clean", columns=["power"], start=clean.index[10], end=clean.index[20]
    )
    assert part.columns == ["power"] and len(part) == 11
    assert part.units == {"power": "kW"} and part.meta["power"].timestamp == "end"
    assert part.describe_flags("power", clean.index[15]) == ["MISSING"]
    assert part.history == clean.history
    table = memory_orch.get_data("clean", frame="pandas")
    assert table.equals(clean.values)
    assert memory_orch.get_data("clean", frame="polars").shape == (24, 3)


def test_units_replace_a_signal_frames_own(memory_orch):
    memory_orch.store_data("clean", cleaned(), units={"flow": "gal/min"})
    assert memory_orch.get_data("clean").units == {"flow": "gal/min", "power": "kW"}


def test_a_signal_frame_with_no_gaps_stores_no_flags(memory_orch):
    signal = fs.SignalFrame.from_frame(biogas().dropna(), timezone="UTC")
    assert memory_orch.store_data("d", signal).flags == []
    assert memory_orch.get_data("d").equals(signal)


def flag_rows(orch, name, column):
    """The rows stored in a dataset column's flags series."""
    ledger = "example_a::data"
    [run] = [r for r in orch.backend.runs(ledger) if r.metadata["flexorch_tag"] == name]
    label = f"{name}/{column}__flags"
    records = orch.backend.records(ledger, run.run_id, labels=[label])
    return records[0].rows if records else []


def hourly(n):
    return pd.date_range("2025-01-01", periods=n, freq="h", tz="UTC")


def test_a_gap_stores_one_flag_row_not_a_full_series(memory_orch):
    values = np.arange(1000.0)
    values[400] = np.nan
    signal = fs.SignalFrame(pd.DataFrame({"x": values, "y": 1.0}, index=hourly(1000)))
    stored = memory_orch.store_data("d", signal)
    assert stored.flags == ["x"]
    assert flag_rows(memory_orch, "d", "x") == [(hourly(1000)[400], 1.0)]
    back = memory_orch.get_data("d")
    assert back.equals(signal)
    # Read on its own, x keeps its gap's row.
    alone = memory_orch.get_data("d", columns=["x"])
    assert len(alone) == 1000 and alone.describe_flags("x", alone.index[400]) == [
        "MISSING"
    ]


def test_range_flags_round_trip_sparse(memory_orch):
    raw = pd.DataFrame({"x": np.linspace(1.0, 10.0, 200)}, index=hourly(200))
    raw.iloc[[5, 50, 150], 0] = 500.0
    meter = fs.SignalFrame.from_frame(raw)
    pipeline = fs.Pipeline([fs.clean.Range("x", max=100.0)], name="clean")
    clean = fs.run(pipeline.spec, meter).signal
    flagged = int((clean.flags["x"] != 0).sum())
    assert flagged == 3
    memory_orch.store_data("c", clean)
    rows = flag_rows(memory_orch, "c", "x")
    assert len(rows) == flagged
    assert {int(b) for _, b in rows} == {int(fs.Flag.OUT_OF_RANGE)}
    back = memory_orch.get_data("c")
    assert back.equals(clean)
    assert back.values["x"].isna().sum() == 3


def test_a_flag_on_a_value_round_trips(memory_orch):
    index = hourly(10)
    values = pd.DataFrame({"x": np.arange(10.0)}, index=index)
    flags = pd.DataFrame({"x": np.zeros(10, dtype=np.uint16)}, index=index)
    flags.iloc[4, 0] = int(fs.Flag.IMPUTED_SHORT)
    signal = fs.SignalFrame(values, flags)
    memory_orch.store_data("i", signal)
    assert flag_rows(memory_orch, "i", "x") == [
        (index[4], float(fs.Flag.IMPUTED_SHORT))
    ]
    back = memory_orch.get_data("i")
    assert back.equals(signal)
    assert back.describe_flags("x", index[4]) == ["IMPUTED_SHORT"]


def test_a_full_length_flags_series_still_reads_back(memory_orch):
    """A dataset stored before flags were sparse: a flag row for every row."""
    clean = cleaned()
    memory_orch.store_data("clean", clean)
    backend, ledger = memory_orch.backend, "example_a::data"
    [run] = backend.runs(ledger)
    [manifest] = backend.records(ledger, run.run_id, labels=[MANIFEST])
    stamps = list(clean.index.to_pydatetime())
    old = {MANIFEST: manifest.value}
    for column in clean.columns:
        old[f"old/{column}"] = [
            (t, float(v))
            for t, v in zip(stamps, clean.values[column], strict=True)
            if v == v
        ]
        old[f"old/{column}__flags"] = [
            (t, float(b)) for t, b in zip(stamps, clean.flags[column], strict=True)
        ]
        for label in (f"old/{column}", f"old/{column}__flags"):
            backend.declare(ledger, label, role="input", kind="timeseries")
    run_id = backend.start_run(ledger, {"flexorch_kind": "data", "flexorch_tag": "old"})
    backend.record_many(run_id, {**old, MANIFEST: {**manifest.value, "name": "old"}})
    backend.finish_run(run_id)
    assert len(flag_rows(memory_orch, "old", "power")) == len(clean)
    assert memory_orch.get_data("old").equals(clean)
    assert memory_orch.get_data("old", columns=["power"]).equals(
        memory_orch.get_data("clean", columns=["power"])
    )


def test_signal_frames_that_cant_be_stored(memory_orch):
    signal = cleaned()
    with pytest.raises(TypeError, match="drop time_column"):
        memory_orch.store_data("d", signal, time_column="time")
    with pytest.raises(StorageError, match="can't end in '__flags'"):
        memory_orch.store_data(
            "d", biogas().rename(columns={"flow_in_feed": "x__flags"})
        )
    odd = signal.with_record({"made_by": object()})
    with pytest.raises(StorageError, match="isn't JSON"):
        memory_orch.store_data("d", odd)
    assert memory_orch.backend.runs("example_a::data") == []


def test_find_a_column_across_datasets(memory_orch):
    memory_orch.store_data("biogas_data", biogas())
    memory_orch.store_data(
        "weather", pd.DataFrame({"temp": [1.0, 2, 3, 4]}, index=STAMPS)
    )
    assert memory_orch.get_data(column="temp").columns == ["temp"]
    with pytest.raises(TagNotFoundError, match="No dataset .* has a column 'nope'"):
        memory_orch.get_data(column="nope")


def test_an_ambiguous_column_names_its_datasets(memory_orch):
    memory_orch.store_data("a", biogas())
    memory_orch.store_data("b", biogas())
    with pytest.raises(AmbiguousColumnError, match=r"\['a', 'b'\]"):
        memory_orch.get_data(column="biogas_volume")
    # The missing value keeps its row, flagged MISSING.
    one = memory_orch.get_data("b", columns=["biogas_volume"])
    assert len(one) == 4 and one.flag_counts()["biogas_volume"]["valid"] == 3


def test_name_or_column(memory_orch):
    with pytest.raises(TypeError, match="dataset name"):
        memory_orch.get_data()
    with pytest.raises(TypeError, match="dataset name"):
        memory_orch.get_data("a", column="b")


def test_a_dataset_is_stored_once(memory_orch):
    memory_orch.store_data("biogas_data", biogas())
    with pytest.raises(TagExistsError, match="data 'biogas_data'"):
        memory_orch.store_data("biogas_data", biogas())
    # Datasets and results are separate kinds: the same tag is fine.
    assert memory_orch._check_new("biogas_data", "result") is None


def test_missing_dataset_and_column(memory_orch):
    with pytest.raises(TagNotFoundError, match="no stored data 'nope'"):
        memory_orch.get_data("nope")
    memory_orch.store_data("biogas_data", biogas())
    with pytest.raises(StorageError, match="no column 'nope'"):
        memory_orch.get_data("biogas_data", columns=["nope"])


@pytest.mark.parametrize(
    ("df", "units", "match"),
    [
        (biogas(), {"nope": "kW"}, "doesn't have"),
        (biogas().iloc[:0], None, "no rows"),
        (pd.DataFrame(index=pd.DatetimeIndex(STAMPS)), None, "no columns"),
    ],
)
def test_tables_that_cant_be_stored_leave_no_run(memory_orch, df, units, match):
    with pytest.raises(StorageError, match=match):
        memory_orch.store_data("bad", df, units=units)
    assert memory_orch.backend.runs("example_a::data") == []


def test_a_write_that_fails_fails_the_run(memory_orch, monkeypatch):
    def broken(run_id, label, value):
        raise StorageError("disk full")

    monkeypatch.setattr(memory_orch.backend, "record", broken)
    with pytest.raises(StorageError, match="disk full"):
        memory_orch.store_data("biogas_data", biogas())
    [run] = memory_orch.backend.runs("example_a::data")
    assert run.status == "failed"
    with pytest.raises(TagNotFoundError):
        memory_orch.get_data(column="biogas_volume")


def test_data_needs_a_study(memory_backend):
    with pytest.raises(StudyNotFoundError):
        Orchestrator(memory_backend).store_data("d", biogas())


# Units


def fake_resolver(identifier):
    known = {
        "M3-PER-DAY": 1 / 86400,
        "m3/day": 1 / 86400,
        "KiloW": 1000.0,
    }
    if identifier not in known:
        raise ValueError(identifier)
    key = "M3-PER-DAY" if identifier == "m3/day" else identifier
    return {"uri": f"http://qudt.org/vocab/unit/{key}", "multiplier": known[identifier]}


@pytest.mark.parametrize(
    ("text", "key"),
    [
        ("kW", "KiloW"),  # pint's parts, verified
        ("m3/day", "M3-PER-DAY"),  # pint can't parse it; the resolver's text lookup
        ("furlong/fortnight", None),
        (None, None),
    ],
)
def test_units_with_a_resolver(text, key):
    assert qudt_unit(text, UnitMapper(resolver=fake_resolver)) == key


def test_units_without_a_resolver_are_never_declared():
    assert qudt_unit("kW", UnitMapper()) is None


def test_strict_mapping_falls_back_to_the_resolver():
    assert qudt_unit("m3/day", UnitMapper(resolver=fake_resolver, strict=True)) == (
        "M3-PER-DAY"
    )


def test_resolver_answering_nothing():
    assert qudt_unit("m3/day", UnitMapper(resolver=lambda identifier: None)) is None


def test_a_unit_with_no_key_warns(memory_backend):
    orch = Orchestrator(memory_backend, unit_mapper=UnitMapper(resolver=fake_resolver))
    orch.create_study("s")
    with pytest.warns(UserWarning, match="No QUDT unit for 'furlong'"):
        stored = orch.store_data("d", biogas(), units={"biogas_volume": "furlong"})
    assert stored.units == {"biogas_volume": None, "flow_in_feed": None}
    stored = orch.store_data("e", biogas(), units={"biogas_volume": "kW"})
    assert stored.units["biogas_volume"] == "KiloW"
