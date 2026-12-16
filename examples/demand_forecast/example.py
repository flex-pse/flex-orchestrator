"""Clean a faulty meter with flex-signal, forecast it, and plan a plant on it.

An RO plant supplies a town, whose water demand varies through the day and
drops at weekends. To plan the next two days the plant needs a forecast of
that demand, learned from the town's meter, which has faults. The script:

1. stores a month of synthetic meter data, with spikes, dropouts, a stuck
   reading and outages;
2. cleans it with the flex-signal pipeline in ``clean.json`` and stores the
   clean data;
3. backtests the forecaster in ``forecast.json`` against "the same hour
   yesterday", then forecasts the next two days and stores the forecast;
4. runs ``study.yaml``: the plant's two days planned on the forecast, on no
   forecast (last week's average) and on the demand that actually came;
5. holds each plan to the real demand: the tank absorbs the forecast's error.

The pipelines are plain JSON specs, run with ``flexsignal.run``; the data goes
in and out through the orchestrator, which stores everything in a folder on
disk, with no Acquirium.

    python examples/demand_forecast/example.py
"""

import json
import os
import shutil
from pathlib import Path

import flexsignal as fs
import numpy as np
import pandas as pd

from flexorchestrator import Orchestrator
from flexorchestrator.backend import FileBackend

HERE = Path(__file__).parent
FOLDER = HERE / "on_disk"
UNITS = {"demand": "m^3/hr"}
ISSUE = pd.Timestamp("2025-07-08", tz="UTC")  # the plan's first day starts


def town_demand(seed: int = 3) -> pd.DataFrame:
    """The town's true demand, hourly, 1 June to 10 July 2025, in m^3/hr.

    About 92 m^3/hr: low at night, a morning and an evening peak, 10 m^3/hr
    less at weekends, plus noise. Each value is stamped at its hour's end.
    """
    time = pd.date_range("2025-06-01 01:00", "2025-07-10 00:00", freq="h", tz="UTC")
    start = time - pd.Timedelta("1h")
    hour = start.hour + 0.5
    daily = 18 * np.sin(2 * np.pi * (hour - 10) / 24) + 6 * np.sin(
        4 * np.pi * (hour - 7) / 24
    )
    weekend = np.where(start.dayofweek >= 5, -10.0, 0.0)
    rng = np.random.default_rng(seed)
    return pd.DataFrame(
        {"demand": 92 + daily + weekend + rng.normal(0, 2.5, len(time))}, time
    )


def faulty_meter(true: pd.DataFrame, seed: int = 4) -> pd.DataFrame:
    """The meter's readings up to ``ISSUE``: the truth, with faults."""
    rng = np.random.default_rng(seed)
    raw = true[true.index <= ISSUE].copy()
    stuck, outages = np.r_[401:410], np.r_[600:603, 800:812]
    inner = np.setdiff1d(np.arange(24, len(raw) - 24), np.r_[395:415, 595:815])
    spikes = rng.choice(inner, 12, replace=False)
    raw.iloc[spikes, 0] += rng.uniform(30, 60, len(spikes))
    dropouts = rng.choice(np.setdiff1d(inner, spikes), 6, replace=False)
    raw.iloc[dropouts, 0] = -1.0
    raw.iloc[stuck, 0] = raw.iloc[400, 0]
    return raw.drop(raw.index[outages])


def forecast_rows(signal: fs.SignalFrame) -> fs.SignalFrame:
    """The rows a forecast step wrote (flagged ``FORECAST``)."""
    ahead = signal.has_flag(fs.Flag.FORECAST)["demand"]
    return signal.evolve(values=signal.values[ahead], flags=signal.flags[ahead])


if __name__ == "__main__":
    os.chdir(HERE)  # the specs and the config are named relative to here
    shutil.rmtree(FOLDER, ignore_errors=True)  # start afresh each time
    true = town_demand()
    with Orchestrator(FileBackend(FOLDER)) as orch:
        orch.create_study("town_supply")
        orch.store_model_spec(
            "town_supply", json.loads(Path("flowsheet.json").read_text())
        )
        # The raw readings go to the general store, as a meter's driver would
        # write them: the stream "demand" of the source "town_meter".
        orch.store_streams(
            "town_meter", faulty_meter(true), UNITS, labels={"demand": "Town demand"}
        )

        # Clean: read the stream back (a SignalFrame), run the pipeline, and
        # store the result as a dataset, with its flags and the pipeline's history.
        meter = orch.get_data(source="town_meter", streams=["demand"])
        cleaned = fs.run("clean.json", meter, write_outputs=False)
        flags = cleaned.report["result"]["streams"]["demand"]["flags"]
        print(f"cleaned ({cleaned.spec_hash[:12]}): {flags}")
        orch.store_data("demand_clean", cleaned.signal)

        # Forecast: score it on the past, then forecast the next two days.
        history = orch.get_data("demand_clean")
        yesterday = fs.forecast.SeasonalNaive(
            "demand", horizon="2D", season="1D", name="yesterday"
        )
        scores = fs.backtest("forecast.json", history, folds=4, compare=[yesterday])
        summary = scores.summary().set_index("method")
        for method, row in summary.iterrows():
            rmse, skill = row["rmse"], row["skill"]
            print(f"backtest {method}: rmse {rmse:.2f} m^3/hr, skill {skill:.2f}")
        forecast = forecast_rows(fs.run("forecast.json", history).signal)
        print(f"forecast: {len(forecast)} hours from {forecast.index[0]}")
        orch.store_data("demand_forecast", forecast)

        # What the plan is compared with: no forecast, and hindsight.
        actual = true.loc[forecast.index]
        flat = actual.copy()
        flat["demand"] = float(history.stream("demand").iloc[-7 * 24 :].mean())
        orch.store_data("demand_flat", flat, units=UNITS)
        orch.store_data("demand_actual", actual, units=UNITS)

        run = orch.execute_study("study.yaml")
        print(run.counts())
        # Each plan run on the real demand: the tank absorbs the difference.
        for task in run.tasks:
            result = orch.result(task.tag)
            data = result.data()
            delivery = np.array(data["plant.product.delivery"].values)
            tank = np.array(data["plant.tank.volume"].values)
            real = tank - np.cumsum(actual["demand"].to_numpy() - delivery)
            cost = result.scalars()["costing.aggregate_operating_cost"]
            print(
                f"{task.tag}: ${cost:,.2f}, tank on the real demand: lowest "
                f"{real.min():.1f} m^3, last {real[-1]:.1f} m^3 (started {tank[0]:.0f})"
            )
        # The result records which dataset set the delivery, and its window.
        [source] = orch.result("plan_forecast").model_inputs
        print(
            f"plan_forecast read {source['resolved']['dataset']} "
            f"{source['window']['start']} -> {source['window']['end']}"
        )
