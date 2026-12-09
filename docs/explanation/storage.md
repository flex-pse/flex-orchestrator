# What is stored, and moving it

## The layout of a study

Every item is stored explicitly. Each call names the model and the tag, and
there is no "current model". A study `s` is laid out as several backend
studies:

| Backend study | Each run is |
| --- | --- |
| `s` | The study itself. |
| `s::runs` | A stored result: the model snapshot, any values stored natively, and the solve outcome. |
| `s::data` | A dataset: a table of measured data, with units. |
| `s::specs` | A model or surrogate spec, with the files it references. |
| `s::fits` | A surrogate fit, with where its training data came from. |

Each run's metadata also records the package versions, the user, the hooks
and the connection, so a result can be reproduced.

## Data: datasets and the general store

Data lives in one of two places:

| | A **dataset** | A **general-store stream** |
| --- | --- | --- |
| Belongs to | one study (`s::data`) | the store, shared by every study |
| Written by | `store_data(name, data)` | `store_streams(source, data)`, or a plant historian's driver |
| Keeps | values, units, flex-signal flags, stream metadata and history | values and a unit |
| Named by | its name, and its columns | `source` (the datasource) and each stream's name, or its label |

Raw data can go to either. Put it in the general store when it's shared, or
already comes from a historian. Put it in a dataset when it belongs to one
study. Cleaned data goes in a dataset, because only a dataset keeps the
flags and history that cleaning adds.

`get_data` reads either kind, and a stored result's timeseries too. By
default it returns a flex-signal `SignalFrame`; `frame="pandas"` or
`frame="polars"` give a plain table:

```python
orch.store_streams("site_meter", raw_df, units={"flow": "m^3/hr"},
                   labels={"flow": "Feed flow"}, time_column="ts")
raw = orch.get_data(source="site_meter", streams=["flow"])  # gaps flagged MISSING
clean = fs.run("clean.json", raw).signal                    # flex-signal cleaning
orch.store_data("meter_clean", clean)                       # flags and history kept
orch.get_data("meter_clean").equals(clean)                  # True
```

The same names work in a fit's `X` and `y` and in a model input, because
they are all a `Selector`:

- `get_data("meter_clean")` is `{"dataset": "meter_clean"}`;
- `get_data(source="site_meter", streams=["flow"])` is
  `{"source": "site_meter", "streams": ["flow"]}`;
- `ref_uris`, `resolve` (a label) and `sparql` name streams in other ways;
- `result` with `keys` reads a stored result.

Each stream of the frame carries:

- its unit;
- where it came from (`source`): a stream's reference URI, or
  `result:<tag>@<run_id>`;
- a general-store stream's label (`description`).

`orch.streams(source)`, `orch.find_streams(text)` and `orch.datasets()` list
what is stored.

### Units

Every unit is stored twice:

- **`source_unit`**: the text it was given as (`"m^3/hr"`, `"gal/min"`);
- **`unit`**: its QUDT key (`M3-PER-HR`), when one is found.

Not every Pyomo or pint unit is in QUDT. When there's no QUDT key, the unit is
kept as text only, with a warning.

Reading a stream gives the unit as it was written, when that's a Pyomo unit
and the same as its QUDT key. Failing that it gives the QUDT key's Pyomo unit,
and failing that the text as written. The QUDT key takes precedence over the
text because Acquirium converts a stream's values into its property's unit.

### Where the general store lives

On Acquirium, the general store is Acquirium's own: streams are registered
with `register_streams`, labelled, and linked to a plant property when
`property_uris=` names one. The memory and files backends keep a general
store of their own, with the same names and units but no plant graph, so the
`sparql` selector needs Acquirium.

## Specs and their files

A spec is any JSON object. Storing it as data, not as a live model, means it
can be rebuilt in another process, on a Ray worker, or later on.

A flex-pse flowsheet can point at files, such as a tariff or a
demand-response events file. `store_model_spec` stores those files with the
spec. Its hash, `spec_hash`, covers their contents too, so two specs that
reference different tariffs never look the same.

- `store_model_spec(tag, spec, base_dir=...)` reads the referenced files from
  disk.
- `store_model_spec(tag, spec, files={"tariff.csv": data})` takes their bytes
  instead and never reads the disk. A host application that received the files
  over HTTP uses this. The stored spec and its `spec_hash` are the same as
  from disk.
- `model_spec(tag, with_files=True).files` gives the files back.

## Export and import

A study, or a single result, exports to a folder of JSON files that need no
database to read:

```
flex-orch --data-dir .flexorch export my_study export/my_study [--compress]
flex-orch --data-dir .flexorch import export/my_study --name copy
```

```python
orch.export_study("exports/example_a")
orch.import_study("exports/example_a", name="example_a_copy")

from flexorchestrator.archive import load_result
res = load_result("exports/example_a/results/base.json")
```

The export is written to a temporary folder and then renamed, so a failed
export never leaves a half-written folder behind. Import checks every
checksum and the schema version before it stores anything. Each file's format
has a JSON Schema in `docs/schemas/`.

## Checking a store

`flex-orch verify` reports each study's counts, tags and value hashes, along
with any problems:

- a tag stored twice;
- a run still marked `running`;
- an item whose values can't be read back.

Save its output before a restore or a move. Afterwards, compare against it:

```
flex-orch verify > before.json
# ... restore, migrate or move the store ...
flex-orch verify --against before.json
```

`--against` exits 1 on any difference in the succeeded runs, their tags or
their values. `verify` also exits 1 whenever the store has a problem.
