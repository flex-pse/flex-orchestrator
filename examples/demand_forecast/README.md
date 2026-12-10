# Demand forecast

An RO plant supplies a town. The town's water demand varies through the day and
drops at weekends, and the plant must meet it every hour while buying
electricity on a time-of-use tariff (`tariff.csv`). Its 400 m³ tank lets the RO
run hard off-peak. To plan the next two days it needs a forecast of the demand,
learned from the town's meter, which has faults.

    python examples/demand_forecast/example.py

`example.py` uses [flex-signal](https://github.com/flex-pse/flex-signal) to
clean the data and forecast it, and the orchestrator to store each step and
run the plans:

1. Store a month of synthetic meter data in the general store, as the stream
   `demand` of the source `town_meter` (`store_streams`): hourly readings,
   stamped at each hour's end, with spikes, dropouts that read −1, a reading
   stuck for ten hours, and two outages.
2. Read it back as a SignalFrame (`get_data(source="town_meter",
   streams=["demand"])`) and clean it with the pipeline in `clean.json` (`flexsignal.run`): `range`,
   `stuck` and `rate_of_change` flag the faults, `align` puts the readings on
   an hourly grid, and `interpolate` and `kalman` fill the gaps. Store the
   result as `demand_clean`.
3. Backtest the forecaster in `forecast.json` (a regression on the daily and
   weekly cycles) against "the same hour yesterday" (`flexsignal.backtest`),
   then forecast 8 and 9 July and store the forecast as `demand_forecast`.
4. Run `study.yaml`: a `model_inputs` sweep that sets the product's hourly
   delivery (`plant.product.delivery`) from the forecast, from no forecast
   (`demand_flat`, last week's average every hour), and from the demand that
   actually came (`demand_actual`, the best any plan could do).
5. Hold each plan to the real demand. The plan fixes when the RO runs, so the
   tank absorbs the forecast's error: its real level is the planned level
   minus the running total of that error.

The specs are plain JSON. `flexsignal.load_spec` reads them, and
`flexsignal.spec_hash` names exactly the cleaning or forecast that made each
dataset. `flowsheet.json` is tutorial 6's plant: tutorial 1's RO plant with a
400 m³ tank and an hourly delivery set from data. The results go to
`examples/demand_forecast/on_disk`, which the script deletes at the start of
each run. Its output ends with:

```
backtest forecast_regression: rmse 2.99 m^3/hr, skill 0.57
backtest yesterday: rmse 7.02 m^3/hr, skill 0.00
forecast: 48 hours from 2025-07-08 01:00:00+00:00
{'succeeded': 3}
plan_forecast: $1,922.06, tank on the real demand: lowest -9.2 m^3, last 199.8 m^3 (started 200)
plan_flat: $1,745.33, tank on the real demand: lowest -71.0 m^3, last 33.4 m^3 (started 200)
plan_actual: $1,912.78, tank on the real demand: lowest 0.0 m^3, last 200.0 m^3 (started 200)
plan_forecast read demand_forecast 2025-07-08 00:00:00 -> 2025-07-10 00:00:00
```

The flat plan looks cheapest only because it plans to deliver less water than
the town takes. On the real demand its tank runs 71 m³ short and ends 167 m³
below where it started. The forecast's plan comes within 9 m³. Every plan runs
the tank down to empty, so planning on a forecast needs a reserve about the
size of the forecast's error, which the backtest measures.

Tutorial 6 (`tutorials/06_cleaning_and_forecasting.py`) walks through the same
steps with charts, and compares a second forecaster, "the same hour last
week".
