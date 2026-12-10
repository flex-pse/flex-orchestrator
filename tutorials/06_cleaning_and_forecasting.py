import marimo

__generated_with = "0.25.2"
app = marimo.App(width="medium", app_title="Cleaning and forecasting")


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # Cleaning and forecasting with flex-signal

    The RO plant of tutorials 1 to 4 now supplies a town. The town's water
    demand varies through the day and drops at weekends, and the plant has
    to meet it every hour. To plan the next two days it needs a **forecast**
    of that demand, and the forecast can only be as good as the meter data
    it learns from, which has faults.

    [flex-signal](https://github.com/flex-pse/flex-signal) cleans,
    imputes and forecasts timeseries, from a pipeline that is plain data (a
    spec). flex-orchestrator already uses it to line stored data up with a
    model's time steps; here it does the rest. This tutorial:

    1. stores a month of the town's meter data, faults and all;
    2. cleans it with a flex-signal pipeline, and stores the clean data;
    3. forecasts the next two days, and backtests the forecaster against
       simple baselines;
    4. plans the plant's two days on each forecast, in one study that sweeps
       the demand the model is given;
    5. holds each plan to the demand that actually came.

    Move the slider in section 2 and everything below re-runs.
    """)
    return


@app.cell
def _():
    import json
    import tempfile

    import altair as alt
    import flexsignal as fs
    import marimo as mo
    import numpy as np
    import pandas as pd
    import yaml
    from tutorial_data import (
        ASSETS,
        DEMAND_UNITS,
        ISSUE,
        faulty_meter,
        naive,
        ro_spec,
        town_demand,
    )

    from flexorchestrator import Orchestrator
    from flexorchestrator.backend import FileBackend

    return (
        ASSETS,
        DEMAND_UNITS,
        FileBackend,
        ISSUE,
        Orchestrator,
        alt,
        faulty_meter,
        fs,
        json,
        mo,
        naive,
        np,
        pd,
        ro_spec,
        tempfile,
        town_demand,
        yaml,
    )


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 1. The town's meter

    The meter reads the town's demand every hour, stamped at the end of the
    hour it averages (01:00 is 00:00 to 01:00), as most meters stamp their
    readings. Its data runs from 1 June to the start of 8 July 2025, the
    first of the two days to plan. It has the faults real meters have:
    spikes, dropouts that read −1, a reading stuck for ten hours, and two
    outages with no readings at all.

    The data is synthetic, so the true demand is known too. The tutorial
    uses it only to score what flex-signal does; the plant never sees it.

    The raw readings go into the store's **general store**, as a meter's
    driver would put them there: a stream named `demand` of the source
    `town_meter`, labelled "Town demand", with its unit. Streams there are
    shared by every study. They keep values and a unit, nothing else, so the
    cleaned data is stored in the study instead, as a dataset.
    """)
    return


@app.cell
def _(DEMAND_UNITS, FileBackend, Orchestrator, faulty_meter, tempfile, town_demand):
    true_demand = town_demand()
    meter, faults = faulty_meter(true_demand)

    orch = Orchestrator(FileBackend(tempfile.mkdtemp(prefix="flexorch_tutorial_")))
    orch.create_study("town_supply")
    orch.store_streams(
        "town_meter", meter, units=DEMAND_UNITS, labels={"demand": "Town demand"}
    )
    return faults, meter, orch, true_demand


@app.cell
def _(alt, faults, meter, naive, pd):
    _marks = pd.concat(
        [
            pd.DataFrame({"time": naive(_stamps), "fault": _name})
            for _name, _stamps in faults.items()
            if _name != "outage"
        ]
    )
    _marks["reading"] = (
        meter["demand"]
        .reindex(pd.DatetimeIndex(_marks["time"]).tz_localize("UTC"))
        .to_numpy()
    )
    _outages = pd.DataFrame({"time": naive(faults["outage"])})
    _readings = pd.DataFrame({"time": naive(meter.index), "reading": meter["demand"]})
    alt.layer(
        alt.Chart(_outages)
        .mark_rule(color="#bbbbbb", strokeWidth=2)
        .encode(x="time:T"),
        alt.Chart(_readings)
        .mark_line(strokeWidth=1, color="#4c78a8")
        .encode(
            x=alt.X("time:T", title="June to July 2025 (UTC)"),
            y=alt.Y("reading:Q", title="demand (m³/hr)"),
        ),
        alt.Chart(_marks)
        .mark_point(filled=True, size=40)
        .encode(
            x="time:T",
            y="reading:Q",
            color=alt.Color("fault:N", title="injected fault"),
            tooltip=["time:T", "fault", alt.Tooltip("reading:Q", format=".1f")],
        ),
    ).properties(
        width=620,
        height=220,
        title="town_meter's demand stream (grey: outages, no readings)",
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 2. Cleaning

    A flex-signal **pipeline** is a list of steps, each a small, named
    method. This one:

    - **`Range`** flags readings outside 0 to 200 m³/hr (the dropouts);
    - **`Stuck`** flags a reading repeated for 4 hours or more;
    - **`RateOfChange`** flags a reading that moved further from the last
      good one than demand can in that time, `max_rate` m³/hr per hour (the
      spikes). Three such readings in a row that agree are taken as a real
      change of level instead (`reset_after=3`);
    - **`Align`** puts the readings on a regular hourly grid, so an outage
      becomes rows with no value;
    - **`Interpolate`** fills gaps of up to 3 hours, and **`Kalman`** fills
      the longer ones from the daily cycle.

    A flagged reading is removed and then filled like a gap. Every value
    keeps flags that say what was done to it, so later steps, and you, can
    tell a measurement from a fill.

    The orchestrator reads the stream back as a SignalFrame, with its unit
    and label and a `MISSING` flag at each outage, and `fs.run` runs the
    pipeline on it. Nothing is read from or written to disk.

    The town's demand never changes by more than about 20 m³/hr in an hour,
    and the spikes jump 30 to 60. Move `max_rate` below 20 and the morning
    ramp-up raises false alarms; move it above 30 and spikes are missed.
    """)
    return


@app.cell
def _(mo):
    max_rate = mo.ui.slider(
        10, 40, step=1, value=25, label="RateOfChange max_rate (m³/hr per hour)"
    )
    max_rate
    return (max_rate,)


@app.cell
def _(fs, max_rate, orch):
    # A SignalFrame: the values with their units, and a flag on each one.
    stored_meter = orch.get_data(source="town_meter", streams=["demand"])
    clean_pipeline = fs.Pipeline(
        [
            fs.clean.Range("demand", min=0.0, max=200.0),
            fs.clean.Stuck("demand", min_duration="4h"),
            fs.clean.RateOfChange("demand", max_rate=max_rate.value, reset_after=3),
            fs.select.Align(freq="1h"),
            fs.impute.Interpolate("demand", max_gap="3h"),
            fs.impute.Kalman("demand", seasonal=[{"period": "1D", "harmonics": 3}]),
        ],
        name="clean_demand",
    )
    cleaned = fs.run(clean_pipeline.spec, stored_meter)
    clean = cleaned.signal
    return clean, clean_pipeline, cleaned


@app.cell
def _(clean, faults, fs, mo, np, pd, true_demand):
    _bad = clean.has_flag(fs.Flag.OUT_OF_RANGE | fs.Flag.STUCK | fs.Flag.RATE_OF_CHANGE)
    _flagged = set(_bad.index[_bad["demand"]])
    _rows = []
    for _name in ("spike", "dropout", "stuck"):
        _hit = len(set(faults[_name]) & _flagged)
        _rows.append({"fault": _name, "injected": len(faults[_name]), "flagged": _hit})
    _injected = set().union(*(set(faults[k]) for k in ("spike", "dropout", "stuck")))
    _false_alarms = len(_flagged - _injected)
    _filled = clean.has_flag(fs.Flag.IMPUTED_SHORT | fs.Flag.IMPUTED_MODEL)["demand"]
    _error = clean.values["demand"] - true_demand["demand"].reindex(clean.index)
    _rmse = float(np.sqrt((_error**2).mean()))
    mo.vstack(
        [
            mo.ui.table(pd.DataFrame(_rows), selection=None),
            mo.md(
                f"**{_false_alarms}** true "
                + ("reading" if _false_alarms == 1 else "readings")
                + " flagged as faults (false alarms). "
                f"**{int(_filled.sum())}** of the {len(clean.index)} hourly values "
                f"were filled ({len(faults['outage'])} from the outages, the rest "
                "replacing flagged readings), and "
                f"**{int(clean.values['demand'].isna().sum())}** are left empty. "
                "Against the true demand, which the plant never sees, the cleaned "
                f"data is off by {_rmse:.2f} m³/hr (RMSE)."
            ),
        ]
    )
    return


@app.cell
def _(alt, clean, fs, naive, pd):
    _filled = clean.has_flag(fs.Flag.IMPUTED_SHORT | fs.Flag.IMPUTED_MODEL)["demand"]
    _frame = pd.DataFrame(
        {
            "time": naive(clean.index),
            "demand": clean.values["demand"],
            "value": ["filled" if f else "measured" for f in _filled],
        }
    )
    _window = (_frame.time >= "2025-06-16") & (_frame.time < "2025-06-27")
    alt.Chart(_frame[_window]).mark_circle(size=14).encode(
        x=alt.X("time:T", title="16 to 26 June 2025 (UTC)"),
        y=alt.Y("demand:Q", title="demand (m³/hr)", scale=alt.Scale(zero=False)),
        color=alt.Color(
            "value:N",
            scale=alt.Scale(
                domain=["measured", "filled"], range=["#4c78a8", "#e45756"]
            ),
        ),
        tooltip=["time:T", "value", alt.Tooltip("demand:Q", format=".1f")],
    ).properties(
        width=620,
        height=220,
        title="The cleaned demand around the stuck reading and the long outage",
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    The clean data is stored as a dataset like any other, so a study, a fit
    or a forecast can read it. It is stored as the SignalFrame the pipeline
    made, so its flags (which values were removed, which were filled, and
    how) and the pipeline's history are kept, and `get_data` gives them back.
    The pipeline is plain data too: its spec is
    JSON, and its **spec hash** names exactly the cleaning that made the
    data. `fs.run` with the same spec on the same data gives the same result,
    on any machine.
    """)
    return


@app.cell
def _(clean, clean_pipeline, fs, json, mo, orch):
    orch.store_data("demand_clean", clean, replace=True)
    _spec = json.dumps(fs.dump_spec(clean_pipeline.spec), indent=2)
    mo.vstack(
        [
            mo.md(
                "Stored `demand_clean`, made by the pipeline with spec hash "
                f"`{fs.spec_hash(clean_pipeline.spec)[:16]}…`."
            ),
            mo.accordion(
                {"The cleaning pipeline's spec (JSON)": mo.md(f"```json\n{_spec}\n```")}
            ),
        ]
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 3. Forecasting

    A forecast step learns from a stream's past and writes its forecast
    into the rows after the **issue time**, here the end of the clean data,
    00:00 on 8 July. Those rows are flagged `FORECAST`. Two forecasters:

    - **`Regression`**: a linear model of the daily and the weekly cycle
      (Fourier terms), fitted on the clean month;
    - **`SeasonalNaive`** with `season="7D"`: the same hour last week. A
      baseline any forecaster has to beat.

    `fs.backtest` scores a forecaster on the data's own past: it hides the
    last two days, forecasts them, and compares, four times over (folds).
    `skill` is how much better than "the same hour yesterday" each method is
    (1 − RMSE / its RMSE): above 0 beats it, 1 would be perfect.
    """)
    return


@app.cell
def _(fs, orch):
    history = orch.get_data("demand_clean")
    forecasters = {
        "regression": fs.forecast.Regression(
            "demand",
            horizon="2D",
            fourier=[
                {"period": "1D", "harmonics": 4},
                {"period": "7D", "harmonics": 3},
            ],
        ),
        "last_week": fs.forecast.SeasonalNaive(
            "demand", horizon="2D", season="7D", name="last_week"
        ),
    }
    forecasts = {}
    for _name, _step in forecasters.items():
        _out = fs.run(fs.Pipeline([_step], name=f"forecast_{_name}").spec, history)
        # Keep the forecast hours, flagged FORECAST, as a SignalFrame.
        _ahead = _out.signal.has_flag(fs.Flag.FORECAST)["demand"]
        forecasts[_name] = _out.signal.evolve(
            values=_out.signal.values[_ahead], flags=_out.signal.flags[_ahead]
        )
    backtest = fs.backtest(
        fs.Pipeline([forecasters["regression"]]).spec,
        history,
        folds=4,
        compare=[
            fs.forecast.SeasonalNaive(
                "demand", horizon="2D", season="1D", name="yesterday"
            ),
            forecasters["last_week"],
        ],
        baseline="yesterday",
    )
    return backtest, forecasts


@app.cell
def _(alt, backtest, forecasts, mo, naive, pd, true_demand):
    _summary = backtest.summary()[["method", "rmse", "mae", "skill"]].round(3)
    _actual = true_demand.loc[forecasts["regression"].index, "demand"]
    _lines = [
        pd.DataFrame(
            {
                "time": naive(_actual.index),
                "demand": _actual,
                "series": "actual (hindsight)",
            }
        )
    ] + [
        pd.DataFrame(
            {"time": naive(_f.index), "demand": _f.stream("demand"), "series": _name}
        )
        for _name, _f in forecasts.items()
    ]
    _chart = (
        alt.Chart(pd.concat(_lines))
        .mark_line()
        .encode(
            x=alt.X(
                "time:T", title="8 and 9 July 2025 (UTC; each value ends its hour)"
            ),
            y=alt.Y("demand:Q", title="demand (m³/hr)", scale=alt.Scale(zero=False)),
            color=alt.Color("series:N", title=None),
            strokeDash=alt.condition(
                alt.datum.series == "actual (hindsight)",
                alt.value([4, 3]),
                alt.value([1, 0]),
            ),
        )
        .properties(
            width=620, height=220, title="The two forecasts, issued 8 July 00:00"
        )
    )
    mo.vstack(
        [
            mo.md("Backtest, four folds of two days each:"),
            mo.ui.table(_summary, selection=None),
            _chart,
        ]
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    Each forecast is stored as a dataset, stamped like the meter data it came
    from (at each hour's end), with its values still flagged `FORECAST`. Two
    more go with them, to compare against:

    - **`demand_flat`**: no forecast, the last week's average demand every
      hour;
    - **`demand_actual`**: the demand that came, which no plan could have
      had. A plan on it is the best possible.
    """)
    return


@app.cell
def _(DEMAND_UNITS, clean, forecasts, orch, true_demand):
    for _name, _forecast in forecasts.items():
        orch.store_data(f"demand_{_name}", _forecast, replace=True)
    actual_demand = true_demand.loc[forecasts["regression"].index]
    _flat = actual_demand.copy()
    _flat["demand"] = float(clean.values["demand"].iloc[-7 * 24 :].mean())
    orch.store_data("demand_flat", _flat, units=DEMAND_UNITS, replace=True)
    orch.store_data("demand_actual", actual_demand, units=DEMAND_UNITS, replace=True)
    demand_plans = [*forecasts, "flat", "actual"]
    return actual_demand, demand_plans


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 4. Planning on each forecast

    The plant is tutorial 1's, with two changes: its product delivers what
    the town asks for each hour (`plant.product.delivery`) instead of a
    constant 90 m³/hr, and its tank holds 400 m³. It still buys
    electricity on the time-of-use tariff, so it runs the RO hard off-peak
    and lets the tank cover the evening peak. The tank is cyclic: it must
    end the two days at least as full as it starts.

    A `model_inputs` sweep gives the model a different demand in each task.
    Each value is a labelled list of entries; the forecast datasets are
    stamped at each hour's end, as the meter was, so each model step takes
    the reading that ends it (`timestamp: end`, the default).
    """)
    return


@app.cell
def _(ASSETS, orch, ro_spec):
    TANK = 400.0
    orch.store_model_spec(
        "town_supply", ro_spec(tank_volume=TANK, delivery=None), base_dir=ASSETS
    )
    return (TANK,)


@app.cell
def _(demand_plans, mo, orch, yaml):
    def _plan(label):
        return {
            "label": label,
            "inputs": [
                {
                    "dataset": f"demand_{label}",
                    "rename": {"demand": "plant.product.delivery"},
                }
            ],
        }

    study_config = {
        "base_model_spec": "town_supply",
        "sweeps": [
            {
                "type": "model_inputs",
                "name": "demand",
                "values": [_plan(p) for p in demand_plans],
            }
        ],
        "export": {
            "include": [
                "plant.ro.permeate",
                "plant.product.delivery",
                "plant.tank.volume",
                "costing.aggregate_operating_cost",
            ]
        },
        "output_name": "plan_{demand}",
        "on_existing": "replace",
    }
    study_run = orch.execute_study(study_config)
    mo.vstack(
        [
            mo.md(
                "```yaml\n"
                + yaml.safe_dump(study_config, sort_keys=False, width=100)
                + "```"
            ),
            mo.md(f"**{study_run.counts()}**"),
        ]
    )
    return (study_run,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 5. Holding each plan to the real demand

    A plan fixes when the RO runs. When the real demand comes, the tank
    absorbs the difference: every hour the town takes more than the plan
    expected, the tank holds that much less. So the tank's real level is its
    planned level minus the running total of the forecast's error. Below
    zero, the town runs short; ending below where it started, the next days
    start behind.
    """)
    return


@app.cell
def _(TANK, actual_demand, alt, mo, naive, np, orch, pd, study_run):
    _rows, _lines = [], []
    for _task in study_run.tasks:
        _result = orch.result(_task.tag)
        _data = _result.data()
        _planned = np.array(_data["plant.tank.volume"].values)
        _delivery = np.array(_data["plant.product.delivery"].values)
        _real = _planned - np.cumsum(actual_demand["demand"].to_numpy() - _delivery)
        _plan = _task.tag.removeprefix("plan_")
        _rows.append(
            {
                "plan": _plan,
                "planned cost (USD)": round(
                    _result.scalars()["costing.aggregate_operating_cost"], 2
                ),
                "planned delivery (m³)": round(float(_delivery.sum()), 1),
                "lowest real tank (m³)": round(float(_real.min()), 1),
                "real tank at the end (m³)": round(float(_real[-1]), 1),
            }
        )
        _time = naive(pd.DatetimeIndex(_data["plant.tank.volume"].timestamps))
        _lines.append(pd.DataFrame({"time": _time, "tank (m³)": _real, "plan": _plan}))
    plans = pd.DataFrame(_rows)
    _chart = (
        alt.Chart(pd.concat(_lines))
        .mark_line()
        .encode(
            x=alt.X("time:T", title="8 and 9 July 2025 (UTC)"),
            y=alt.Y("tank (m³):Q", title="tank under the real demand (m³)"),
            color=alt.Color("plan:N"),
        )
        .properties(
            width=620,
            height=240,
            title=f"The {TANK:.0f} m³ tank, each plan run on the real demand",
        )
    )
    _empty = (
        alt.Chart(pd.DataFrame({"y": [0.0]})).mark_rule(color="black").encode(y="y:Q")
    )
    mo.vstack([mo.ui.table(plans, selection=None), _chart + _empty])
    return (plans,)


@app.cell(hide_code=True)
def _(TANK, mo, plans):
    _by = plans.set_index("plan")
    _start = TANK / 2  # the tank starts half full
    _flat, _best = _by.loc["flat"], _by.loc["actual"]
    _regression = _by.loc["regression"]
    _extra = _regression["planned cost (USD)"] - _best["planned cost (USD)"]
    mo.md(f"""
    Every plan uses the whole tank: on the demand it was given, the cheapest
    schedule runs it down to empty before the evening peak, so any error in
    the demand shows. The flat plan looks cheapest
    (${_flat["planned cost (USD)"]:,.2f}) only because it plans to deliver
    less water than the town takes. Run on the real demand, its tank goes
    {-_flat["lowest real tank (m³)"]:.0f} m³ below empty and ends
    {_start - _flat["real tank at the end (m³)"]:.0f} m³ short of where it
    started. The regression forecast's plan goes
    {-_regression["lowest real tank (m³)"]:.0f} m³ below empty, and costs
    ${_extra:,.2f} more than the plan made on the actual demand.

    The backtest's error says how far off a forecast usually is, and so how
    much of the tank to keep in reserve when planning on one.
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Where next

    - flex-signal's own tutorials cover every cleaning, imputation and
      forecasting method, calibrating a meter against a reference, and
      comparing imputers.
    - The `examples/demand_forecast/` script does all of this with the
      pipelines and the study as files: two JSON specs and a YAML config.
    - Tutorial 2 covers the rest of a `model_inputs` entry: the window read,
      the time zone, `resample` and `gaps`.
    """)
    return


if __name__ == "__main__":
    app.run()
