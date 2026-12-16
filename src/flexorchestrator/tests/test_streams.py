"""The general store and the one read path: store_streams, get_data, datasets.

Memory and files run these at the unit tier. Tests marked ``on_acquirium``
also run on the shared Acquirium, whose general store every test sees, so each
test writes to a datasource of its own.
"""

import uuid
import warnings
from datetime import UTC, datetime, timedelta

import flexsignal as fs
import numpy as np
import pandas as pd
import pytest

from flexorchestrator.backend import FileBackend, MemoryBackend
from flexorchestrator.errors import StorageError
from flexorchestrator.export import ExportedSeries, ModelData
from flexorchestrator.fitting import Selector
from flexorchestrator.orchestrator import Orchestrator

START = datetime(2025, 1, 1, tzinfo=UTC)
HOUR = timedelta(hours=1)
UNITS = {"flow": "m^3/hr", "power": "kW"}


def meter(hours=6, first=0):
    """Hourly flow and power; flow has no reading at 02:00."""
    time = pd.date_range(START + first * HOUR, periods=hours, freq="h")
    flow = np.arange(first, first + hours, dtype=float) + 10.0
    power = 2 * flow
    flow[time == pd.Timestamp(START + 2 * HOUR)] = np.nan
    return pd.DataFrame({"flow": flow, "power": power}, time)


@pytest.fixture
def source():
    """A datasource no other test writes to (Acquirium's store is shared)."""
    return f"meter_{uuid.uuid4().hex[:8]}"


def cleaned(signal):
    """``signal`` cleaned by a flex-signal pipeline: flags and history."""
    pipeline = fs.Pipeline(
        [
            fs.clean.Range("flow", max=100.0),
            fs.impute.Interpolate("flow", max_gap="3h"),
        ],
        name="clean",
    )
    return fs.run(pipeline.spec, signal).signal


# The general store


@pytest.mark.on_acquirium
def test_streams_round_trip_as_a_signal_frame(orch, source):
    label = f"Feed flow {source}"
    stored = orch.store_streams(source, meter(), UNITS, labels={"flow": label})
    assert stored.rows == {"flow": 5, "power": 6}
    assert stored.source_units == UNITS
    back = orch.get_data(source=source, streams=["flow", "power"])
    assert isinstance(back, fs.SignalFrame)
    assert back.columns == ["flow", "power"]
    assert back.units == UNITS
    assert back.meta["flow"].source == stored.refs["flow"]
    assert back.meta["flow"].description == label
    assert back.meta["power"].description == "power"  # labelled by its name
    assert len(back) == 6
    assert back.describe_flags("flow", START + 2 * HOUR) == ["MISSING"]
    assert back.stream("power").tolist() == meter()["power"].tolist()
    frame = orch.get_data(source=source, streams=["flow"], frame="pandas")
    assert isinstance(frame, pd.DataFrame)
    assert frame["flow"].dropna().tolist() == [10.0, 11.0, 13.0, 14.0, 15.0]


@pytest.mark.on_acquirium
def test_streams_by_window_and_unit(orch, source):
    orch.store_streams(source, meter(), UNITS)
    back = orch.get_data(
        source=source,
        streams=["flow"],
        start=START + HOUR,
        end=START + 3 * HOUR,
        units="m^3/day",
    )
    assert back.stream("flow").tolist() == [11.0 * 24, 13.0 * 24]
    assert back.units == {"flow": "m^3/day"}


@pytest.mark.on_acquirium
def test_a_unit_qudt_doesnt_have_reads_back_as_given(orch, source):
    frame = pd.DataFrame({"x": [1.0, 2.0]}, [START, START + HOUR])
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")  # no QUDT key: kept as text only
        stored = orch.store_streams(source, frame, {"x": "furlong/fortnight"})
    assert stored.source_units == {"x": "furlong/fortnight"}
    assert orch.get_data(source=source, streams=["x"]).units == {
        "x": "furlong/fortnight"
    }
    [info] = orch.streams(source)
    assert info["source_unit"] == "furlong/fortnight"


@pytest.mark.on_acquirium
def test_samples_are_added_kept_or_replaced(orch, source):
    kw = {"power": "kW"}

    def power():
        return orch.get_data(source=source, streams=["power"]).stream("power").tolist()

    orch.store_streams(source, meter(3)[["power"]], kw)
    later = meter(3, first=2)[["power"]] + 100.0
    stored = orch.store_streams(source, later, kw)  # overlap="keep"
    assert (stored.rows, stored.skipped) == ({"power": 2}, {"power": 1})
    assert power() == [20.0, 22.0, 24.0, 126.0, 128.0]  # 02:00 kept
    again = orch.store_streams(source, later, kw)  # sent again: nothing new
    assert (again.rows, again.skipped) == ({"power": 0}, {"power": 3})
    with pytest.raises(StorageError, match="3 sample.*already stored"):
        orch.store_streams(source, later, kw, overlap="error")
    orch.store_streams(source, later, kw, overlap="replace")
    assert power() == [20.0, 22.0, 124.0, 126.0, 128.0]  # 02:00 replaced
    orch.store_streams(source, meter(2)[["power"]], kw, replace=True)
    assert power() == [20.0, 22.0]


def test_a_live_driver_resumes_from_the_stream_end(orch, source):
    assert orch.stream_end(source, "power") is None
    orch.store_streams(source, meter(4)[["power"]], {"power": "kW"})
    assert orch.stream_end(source, "power") == START + 3 * HOUR
    dropped = orch.drop_stream_data(source, START + 2 * HOUR)
    assert dropped == {"power": 2}
    back = orch.get_data(source=source, streams=["power"])
    assert back.index[0] == START + 2 * HOUR and len(back) == 2
    keeper = Orchestrator(orch.backend, allow_delete=False)
    with pytest.raises(StorageError, match="allow_delete=False"):
        keeper.drop_stream_data(source, START + 3 * HOUR)


@pytest.mark.on_acquirium
def test_streams_are_listed_and_found_by_label(orch, source):
    label = f"Feed flow {source}"
    stored = orch.store_streams(source, meter(), UNITS, labels={"flow": label})
    orch.store_streams(source, meter(1), UNITS)  # again, without labels
    listed = orch.streams(source)
    assert [s["stream_name"] for s in listed] == ["flow", "power"]
    flow = listed[0]
    assert flow["ref"] == stored.refs["flow"]
    assert (flow["source_id"], flow["label"], flow["source_unit"]) == (
        source,
        label,
        "m^3/hr",
    )
    assert [s["ref"] for s in orch.find_streams(label.upper())] == [stored.refs["flow"]]
    found = orch.get_data(resolve=label, rename={"*": "feed"})
    assert found.columns == ["feed"]


def test_a_stream_keeps_its_unit_once_it_has_samples(orch, source):
    orch.store_streams(source, meter()[["flow"]], {"flow": "m^3/hr"})
    with pytest.raises(StorageError, match="can't be registered again in 'L/s'"):
        orch.store_streams(source, meter()[["flow"]], {"flow": "L/s"})


def test_streams_that_cant_be_stored(orch, source):
    with pytest.raises(StorageError, match="labels= names columns"):
        orch.store_streams(source, meter(), labels={"nope": "x"})
    with pytest.raises(StorageError, match="no values to store"):
        orch.store_streams(source, meter()[["flow"]].iloc[2:3])
    with pytest.raises(StorageError, match="has no SPARQL"):
        orch.get_data(sparql="SELECT ?ref WHERE {}")
    with pytest.raises(StorageError, match="no stream 'nope' from source"):
        orch.get_data(source=source, streams=["nope"])


def test_a_cleaned_frame_stores_its_values_only(orch, source):
    signal = fs.SignalFrame.from_frame(meter(), units=UNITS)
    clean = cleaned(signal)
    with pytest.warns(UserWarning, match="flags and history aren't stored"):
        orch.store_streams(source, clean)
    back = orch.get_data(source=source, streams=["flow"])
    assert back.stream("flow").tolist() == clean.stream("flow").tolist()
    assert not back.history


@pytest.mark.unit
def test_replacing_samples_needs_allow_delete(source):
    orch = Orchestrator(MemoryBackend(), allow_delete=False)
    orch.create_study("s")
    orch.store_streams(source, meter(), UNITS)
    with pytest.raises(StorageError, match="allow_delete=False"):
        orch.store_streams(source, meter(), UNITS, replace=True)


@pytest.mark.unit
def test_the_files_backend_keeps_its_streams(tmp_path, source):
    orch = Orchestrator(FileBackend(tmp_path))
    orch.create_study("s")
    stored = orch.store_streams(source, meter(), UNITS, labels={"flow": "Feed"})
    again = Orchestrator(FileBackend(tmp_path))
    again.select_study("s")
    back = again.get_data(source=source, streams=["flow", "power"])
    assert back.units == UNITS
    assert back.meta["flow"].description == "Feed"
    assert back.meta["flow"].source == stored.refs["flow"]
    assert back.stream("power").tolist() == meter()["power"].tolist()


# The raw-to-cleaned workflow


@pytest.mark.on_acquirium
def test_raw_streams_cleaned_into_a_dataset_and_fitted(orch, source):
    orch.store_streams(source, meter(24), UNITS, labels={"flow": f"Feed {source}"})
    raw = orch.get_data(source=source, streams=["flow", "power"])
    clean = cleaned(raw)
    orch.store_data("meter_clean", clean)
    back = orch.get_data("meter_clean")
    assert back.equals(clean)
    assert len(back.history) == len(clean.history) > 0
    assert back.describe_flags("flow", START + 2 * HOUR) != ["MISSING"]  # imputed
    fitted = orch.get_data(Selector(dataset="meter_clean", columns=["flow"]))
    assert fitted.stream("flow").notna().all()


# get_data: every way to name data


def store_result(orch):
    stamps = [START + h * HOUR for h in range(3)]
    data = ModelData(
        [
            ExportedSeries(
                key="plant.power",
                kind="timeseries",
                component="plant.power",
                index=[],
                values=[1.0, 2.0, 3.0],
                timestamps=stamps,
                unit_pyomo="kW",
                unit_qudt=None,
            )
        ]
    )
    orch.store_model_data("sim", data)


def test_get_data_takes_a_selector_or_its_fields(orch, source):
    orch.store_data("meter", meter(), UNITS)
    by_name = orch.get_data("meter", columns=["power"])
    assert orch.get_data(Selector(dataset="meter", columns=["power"])).equals(by_name)
    assert orch.get_data({"dataset": "meter", "columns": ["power"]}).equals(by_name)
    with pytest.raises(TypeError, match="not both"):
        orch.get_data(Selector(dataset="meter"), columns=["power"])
    with pytest.raises(TypeError, match="Name what to read"):
        orch.get_data(start=START)
    with pytest.raises(ValueError, match="exactly one"):
        orch.get_data("meter", result="sim", keys=["x"])


def test_get_data_reads_a_results_values(orch):
    store_result(orch)
    found = orch.get_data(result="sim", keys=["plant.power"], start=START + HOUR)
    assert found.stream("plant.power").tolist() == [2.0, 3.0]
    assert found.units == {"plant.power": "kW"}
    assert found.meta["plant.power"].timestamp == "start"
    assert found.meta["plant.power"].source.startswith("result:sim@")


def test_a_dataset_keeps_its_stamps_unless_told(orch):
    signal = fs.SignalFrame.from_frame(meter(), units=UNITS, timestamp="start")
    orch.store_data("meter", signal)
    assert orch.get_data("meter").meta["flow"].timestamp == "start"
    assert orch.get_data("meter", timestamp="end").meta["flow"].timestamp == "end"


@pytest.mark.on_acquirium
def test_a_dataset_with_units_is_replaced(orch):
    """Acquirium keeps ``source_unit`` as a declaration field, not metadata."""
    units = {"flow": "Mgal/day", "power": "kW"}
    orch.store_data("meter", meter(), units)
    [flow] = [
        v
        for v in orch.backend.variables(orch._ledger(orch.study, "data"))
        if v.label == "meter/flow"
    ]
    assert flow.metadata["source_unit"] == "Mgal/day"
    orch.store_data("meter", meter(3), units, replace=True)
    assert len(orch.get_data("meter")) == 3
    with pytest.raises(StorageError, match="with unit 'Mgal/day', not 'kW'"):
        orch.store_data("meter", meter(), {"flow": "kW", "power": "kW"}, replace=True)


def test_datasets_are_listed(orch):
    orch.store_data("b_meter", meter(), UNITS)
    orch.store_data("a_meter", meter(2)[["power"]])
    found = orch.datasets()
    assert [d["name"] for d in found] == ["a_meter", "b_meter"]
    b = found[1]
    assert b["columns"] == ["flow", "power"]
    assert b["source_units"] == UNITS
    assert (b["rows"], b["flags"]) == (6, ["flow"])
    assert b["run_id"]


@pytest.mark.on_acquirium
def test_a_dataset_stores_its_flags_sparse(orch):
    """Flags are stored only at gaps and flagged values, and read back whole."""
    index = pd.date_range(START, periods=48, freq="h")
    raw = pd.DataFrame(
        {"flow": np.linspace(10.0, 20.0, 48), "power": np.linspace(1.0, 2.0, 48)},
        index=index,
    )
    raw.iloc[7, 0] = 500.0  # out of range
    raw.iloc[20, :] = np.nan  # a row with no values at all
    meter_ = fs.SignalFrame.from_frame(raw, units=UNITS)
    pipeline = fs.Pipeline([fs.clean.Range("flow", max=100.0)], name="clean")
    clean = fs.run(pipeline.spec, meter_).signal
    flags = clean.flags.copy()
    flags.iloc[30, 1] = int(fs.Flag.IMPUTED_SHORT)  # a flag on a value
    clean = clean.evolve(flags=flags)
    stored = orch.store_data("sparse", clean)
    assert stored.flags == ["flow", "power"]
    ledger = orch._ledger(orch.study, "data")
    rows = {
        r.label: len(r.rows)
        for r in orch.backend.records(
            ledger, stored.run_id, labels=["sparse/flow__flags", "sparse/power__flags"]
        )
    }
    assert rows == {"sparse/flow__flags": 2, "sparse/power__flags": 2}
    assert orch.get_data("sparse").equals(clean)
    power = orch.get_data("sparse", columns=["power"])
    assert len(power) == 48
    assert power.describe_flags("power", index[20]) == ["MISSING"]
    assert power.describe_flags("power", index[30]) == ["IMPUTED_SHORT"]
