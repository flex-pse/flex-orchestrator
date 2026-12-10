# Data store refactor: plan

**Goal.** One clean API to put data into the store (Acquirium or the memory
and files backends) and read it back, as a flex-signal `SignalFrame` by
default or a pandas or polars frame on request. It has to cover this
workflow:

1. A user loads raw data into the store.
2. They read it back and clean it with flex-signal.
3. They store the cleaned data in their study.
4. Analyses, fits and model inputs use it.

**Decisions made.**
- Raw data can go to either destination: study datasets or general-store
  streams.
- The API is flat methods on the orchestrator, not an `orch.data` namespace.
- The names follow Acquirium's: `source` and `streams` in the API, and
  `stream_name`, `property_uri`, `label`, `unit` and `source_unit` below it.
- `store_streams` names a stream by its label, such as "Feed flow", and
  `property_uri` is optional.
- Every unit is stored twice: as given (`source_unit`) and as its QUDT key
  (`unit`) when it has one. Reading falls back to `source_unit`, because
  not every Pyomo or pint unit is in QUDT.

---

## 1. What we have today

There are two kinds of stored data, and they're handled asymmetrically:

| | **Datasets** (study ledger) | **Streams** (Acquirium's general store) |
|---|---|---|
| Write | `orch.store_data(name, data)` | none (only Acquirium drivers write them) |
| Read | `orch.get_data(name)`, returns a SignalFrame | only through fit `Selector`s (`fitting/selectors.py`) or `orch.backend.stream_rows`; gives pandas plus a units dict |
| Flags and history | kept | none, just values and a unit |
| Units | the text in `unit_text` and the manifest's `units`; the QUDT key in the declaration and the manifest's `qudt_units` | the QUDT unit only; Acquirium drops text it can't resolve |
| Backends | memory, files, Acquirium | Acquirium only (`StreamStore`, checked with `hasattr`) |
| Used by | users | fits and model inputs (`inputs/resolve.py`) |

The problems:

- **Two read paths.** `get_data` reads datasets.
  `fitting.selectors.load` reads datasets, results and the four stream
  sources (`ref_uris`, `streams`, `resolve`, `sparql`) and returns a
  `Selected`. The two return different types and behave differently.
- **Fits and model inputs never see the flags.** `Selected.frame` is plain
  pandas.
- **Users can't read general-store streams cleanly.** Today it takes this:

  ```python
  sel = Selector(streams=[StreamName(source_id="svcw_with_units", ref_name=n) for n in all_flows])
  found = load(orch, sel)        # Selected: .frame (pandas), .units, .provenance
  ```

- **Users can't write general-store streams at all**, though Acquirium
  supports it: `register_streams` declares each stream with its unit and
  property, then `insert_timeseries_batch` writes the rows.
- **The names don't match Acquirium's.**
  - `StreamName.ref_name` is Acquirium's deprecated `ref_name`; the current
    name is `stream_name`.
  - Datasets keep the unit text as `unit_text`, where Acquirium's
    declarations use `source_unit`.

## 2. Names, following Acquirium

| Here | Acquirium | Meaning |
|---|---|---|
| `source` (API argument) | `source_id` | the datasource, e.g. `"historian"` |
| `streams` (API argument) | `stream_name` (each) | the stream's name within its source, e.g. `"FT_101"` |
| `label` | `rdfs:label` on the point | the human name, e.g. `"Feed flow"` |
| `property_uri` | `property_uri` | the plant property a stream measures (optional) |
| `unit` | `unit` | the QUDT unit key, or `None` |
| `source_unit` | `source_unit` | the unit exactly as the user gave it |

Renames that follow from this (nothing is kept for compatibility before 0.1):

- `StreamName(source_id, ref_name)` becomes `StreamName(source_id,
  stream_name)`. That's Acquirium's own pair, and in a selector's JSON it
  stays explicit.
- `Selector.source` (the property naming which source key is set) becomes
  `Selector.kind`, so `source=` is free for the datasource.
- A dataset's per-column metadata `unit_text` becomes `source_unit`.
- The manifest's `units` becomes `source_units`, and `qudt_units` becomes
  `units`.

## 3. Units: always stored, with a fallback

**Writing (datasets and streams alike).**

- **`source_unit` is always stored**: the text the user gave (`"m^3/hr"`,
  `"gal/min"`, `"kWh"`), or the unit already on a SignalFrame's
  `StreamMeta.units`.
- **`unit` is the QUDT key** found through the unit mapper (`qudt_unit`), or
  `None`.
  - When there's no key, a warning says the unit is kept as text only, as
    `store_data` does now.
- **A missing unit isn't an error.** A column with no unit at all is stored
  without one.
- **Where the two go on each backend:**

  | Backend | `source_unit` | `unit` |
  |---|---|---|
  | Acquirium (streams) | point metadata, passed through `register_streams(..., metadata={"source_unit": ...})` | the QUDT URI we resolved ourselves, so Acquirium's own matching can't change it |
  | Memory and files | the stream record | the stream record |

  Datasets keep their units in the declaration and the manifest, as now.

**Reading.** A SignalFrame column's `StreamMeta.units` is a Pyomo unit,
taken from the first of these that works:

1. **The QUDT `unit`**, converted to Pyomo with `pyomo_unit_of`. It comes
   first because Acquirium converts a stream's values into its property's
   unit: once a stream is linked to a property with another unit, the
   values are in that unit, not in `source_unit`.
2. **`source_unit`, read as a Pyomo or pint unit.** This is the fallback for
   units QUDT doesn't have.
3. **`None`.** The column is read without a unit, and a `units=` conversion
   on it raises the error it raises now.

The same rule lives in one helper (`units_of(record) -> str | None`). It's
used for datasets, streams and results, and it replaces the
text-then-key lookup in `selectors._dataset`.

## 4. The design

### Read: one function for every source

```python
orch.get_data("meter_raw")                                    # a dataset in this study
orch.get_data("meter_raw", study="other", columns=["flow"],
              start=t0, end=t1, units={"flow": "m^3/hr"})
orch.get_data(source="svcw_with_units", streams=all_flows)    # general-store streams
orch.get_data(refs=["urn:...#FT_101"])                        # streams by ref URI
orch.get_data(resolve="Feed flow")                            # one stream, by label
orch.get_data(sparql="SELECT ?ref WHERE { ... }")             # streams from a query
orch.get_data(result="base_case", keys=["power"])             # a stored result's values
orch.get_data(Selector(...))                                  # what fits and model inputs use
```

- **Return type.** The default is `frame="signal"`; `frame="pandas"` and
  `frame="polars"` are also accepted.
- **Shared code.** The keyword form builds a `Selector`, so users, fits and
  model inputs all go through the same code. `units=` converts and
  `rename=` renames, exactly as they do in a selector.
- **Shorthand for named streams.**
  - `source=` with `streams=[stream names]` reads one source's streams.
  - In a selector, `Selector(source="historian", streams=["FT_101"])` is the
    same as a list of `StreamName`s.
  - A list of `StreamName`s still reads streams from several sources at
    once.
- **Column names.** A stream column is named by its `stream_name`, as now;
  `rename=` changes it.

Every SignalFrame comes back labelled:

| Field | What it holds |
|---|---|
| `StreamMeta.units` | the Pyomo unit, by the rule in §3 |
| `StreamMeta.timestamp` | `"start"` or `"end"` (the selector's `timestamp`) |
| `StreamMeta.source` | the stream's ref URI, `dataset:<name>@<run_id>`, or `result:<tag>@<run_id>` |
| `StreamMeta.description` | the stream's label, e.g. `"Feed flow"` |
| flags | a dataset's stored flags; MISSING wherever a stream or result has a gap |
| history | a dataset's stored history |

### Write: two destinations

```python
orch.store_data("meter_clean", signal)       # a dataset in the study: flags, metadata, history kept

orch.store_streams(
    "historian",                             # source
    signal,                                  # one stream per column, named by the column
    labels={"FT_101": "Feed flow"},          # default: the column name
    property_uris={"FT_101": "wbs:P1-feed"}, # optional; unset gives a disconnected point
    units={"FT_101": "m^3/hr"},              # default: the SignalFrame's own units
    replace=False,
)
```

`store_data` doesn't change, apart from the unit renames in §2.

`store_streams(source, data, *, labels=None, property_uris=None,
units=None, time_column=None, replace=False)`:

- **What it takes.** A SignalFrame, a pandas DataFrame or a polars
  DataFrame, like `store_data`.
- **How streams are named.** Each column becomes the stream `(source,
  column)`. Its `label` is `labels[column]`, defaulting to the column name
  (as Acquirium does for a point without one).
- **Properties.** `property_uris[column]` is optional.
  - Without it, Acquirium mints a disconnected point that carries the label.
  - Giving it later connects the stream, and Acquirium moves the label and
    unit across with its usual checks.
  - CURIEs (`"wbs:P1-feed"`) are passed through for Acquirium to expand.
- **Units.**
  - `units=` overrides the frame's own units, by column.
  - Both `source_unit` and `unit` are stored (§3).
  - When `property_uri` names a property with another, convertible unit,
    Acquirium accepts it and records ours as the raw rows' unit.
  - A unit it can't convert raises `StorageError`.
- **What it writes.** Only values. NaN rows are left out, and flags and
  history aren't written: a stream is raw values plus a unit.
  - It warns when a SignalFrame has flags other than MISSING.
  - Cleaned data belongs in a dataset.
- **`replace=True`** keeps exactly the rows given. That's Acquirium's
  `insert_timeseries(..., replace=True)`.
- **Return value.** The streams' ref URIs, `{column: ref}`.

### Find and list

```python
orch.datasets()             # [{name, columns, units, source_units, rows, start, end, run_id, flagged}]
orch.find_streams("Feed")   # [{ref, source, stream_name, label, property_uri, unit, source_unit}]
orch.streams("historian")   # the same records, for every stream of one source
```

### The workflow end to end

```python
orch.store_streams("site_meter", raw_df, labels={"flow": "Feed flow"},
                   units={"flow": "m^3/hr"}, time_column="ts")
raw = orch.get_data(source="site_meter", streams=["flow"])   # SignalFrame, gaps flagged MISSING
clean = fs.run("clean.json", raw).signal                     # flex-signal cleaning
orch.store_data("meter_clean", clean)                        # flags and history kept
orch.fit_surrogate(X=Selector(dataset="meter_clean"), ...)   # or a model input
```

The same works with `orch.store_data("meter_raw", raw_df, ...)` as the first
step, for raw data that belongs to the study alone.

## 5. Steps

Each step leaves the suite green and can be reviewed on its own.

### Step 1: one reader

- **New module.** Add `flexorchestrator/access.py` with
  `read(orch, selector, window=None) -> SignalFrame`.
- **Where its code comes from.** The per-source code moves out of
  `fitting/selectors.py` (`_dataset`, `_result`, `_streams`, `_rename`,
  `_convert`, `_bounds`), and each source builds a labelled SignalFrame.
  - `_dataset` uses `data.read`, which already returns one.
  - `_streams` and `_result` build values, MISSING flags and `StreamMeta`.
- **Units.** The `units_of` helper (§3) is shared by every source.
- **Existing callers keep working.**
  - `selectors.load` becomes a thin wrapper.
  - `Selected` holds `signal: SignalFrame` and `provenance`, plus `.frame`
    (pandas) and `.units` properties, so the fitters and `inputs/resolve.py`
    don't change in this step.
- **Tests.** Every source returns a SignalFrame with units, a timestamp mark
  and a source, and a gap comes back as MISSING.

### Step 2: the names and units, and `get_data` for every source

- **The §2 renames.**
  - `StreamName.stream_name`, and `Selector.kind`.
  - The dataset metadata gets `source_unit`, and the manifest gets
    `source_units` and `units`.
  - Regenerate the schemas in `docs/schemas/`.
- **Arguments.** `orch.get_data(name=None, /, *, study=None, columns=None,
  start=None, end=None, units=None, rename=None, frame=None, **source)`, or
  `get_data(selector)`.
- **Internals.** `_read_data` and `ResultHandle.to_frame` go through
  `access.read`.
- **Shorthand.** Add `source=` with `streams=[stream names]`, on
  `get_data` and on `Selector`.
- **Tests.**
  - Parametrise the same checks over all six sources, and over the memory,
    files and Acquirium backends.
  - A unit that isn't in QUDT (a pint-only unit) round-trips through its
    `source_unit`.

### Step 3: a stream store on every backend

- **The protocol.** `StreamStore` in `backend/base.py` becomes a real
  protocol:
  - `register_streams(source, [{stream_name, label, property_uri, unit,
    source_unit}])`;
  - `write_stream_rows(source, {stream_name: rows}, replace=False)`;
  - `stream_info(refs)` returns `{ref: {source, stream_name, label,
    property_uri, unit, source_unit}}`;
  - `stream_rows`, `find_streams`, `stream_ref` and `sparql_select` stay
    as they are.
- **Acquirium.**
  - Registration goes through `acquirium.register_streams`, with `unit` as
    the QUDT URI and `source_unit` in `metadata`.
  - Rows go through `insert_timeseries_batch`.
  - `replace` goes through `insert_timeseries(..., replace=True)` per
    stream.
  - `stream_info` reads `source_unit` back from the point's metadata.
- **Memory and files.** They get a small general store:
  - streams keyed by `(source, stream_name)`, each with its label,
    property_uri, unit and source_unit;
  - `find_streams` matches labels the same way;
  - `stream_ref` mints `urn:flexorch:stream:<source>/<stream_name>`;
  - `sparql_select` raises a clear "needs Acquirium" error.
  This replaces the fake stream store in `fitting/tests/test_fitting.py`,
  and the stream tests run without Docker.
- **The orchestrator.** Add `orch.store_streams`, and drop the `hasattr`
  checks.
- **Contract tests**, on all three backends:
  - a write–read round trip;
  - labels, and an optional `property_uri`;
  - both units stored, the fallback to `source_unit`, and `replace`.

### Step 4: discovery

- `orch.datasets()` reads each dataset's manifest from the data ledger.
- `orch.find_streams(text)` and `orch.streams(source)` sit on the
  orchestrator.

### Step 5: migrate the callers

- **Fits and model inputs** read `Selected.signal`, converting to pandas
  where they need to. That opens the way for "skip imputed values" later,
  which is out of scope here.
- **Users' code.**
  - Update tutorials 05 and 06, `examples/demand_forecast/example.py`, the
    study configs and the docs page on data.
  - Update the docstrings of `store_data`, `get_data`, `Selector` and
    `StreamName`.
- **Changelog.** Add a CHANGELOG entry under Unreleased, covering the
  renames.

### Step 6: archive

- A study's export **doesn't** copy the general-store streams it read: they
  belong to their source, not the study.
- Provenance already records their refs, and the export keeps that.
- Datasets export as they do now, flags and history included, with the
  renamed unit fields.

## 6. Out of scope

- Using flags when fits or model inputs select data, such as dropping
  IMPUTED rows.
- Storing flags or history in general-store streams.
- Deleting general-store streams from the orchestrator.
- Resolving a label to an existing property automatically. A stream is
  connected to a property only by an explicit `property_uri`.
