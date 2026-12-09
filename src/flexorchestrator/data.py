"""Datasets: tables of measured data stored with a study.

A dataset ``name`` is one run of ``<s>::data`` carrying ``{flexorch_kind:
"data", flexorch_tag: name}``:

- each column is a timeseries input labelled ``<name>/<column>``, so two
  datasets can both have a ``flow`` column, declared with its QUDT unit (when
  one is found) and the metadata ``dataset``, ``column`` and ``source_unit``
  (the unit as the user wrote it);
- quality flags (flex-signal's ``Flag`` bits) are stored sparse, as the
  timeseries ``<name>/<column>__flags``: only at the column's gaps and at
  values that carry a flag, ``0`` being read for every other row. The flag
  row at a gap keeps that row's timestamp, which has no value sample. A
  column with no gaps and no flags has no flags series; a full-length flags
  series (older datasets) reads back the same;
- the ``manifest`` JSON lists the columns in order, their units (``units``,
  the QUDT keys, and ``source_units``, as written), the row count,
  the time range, the columns with stored flags (``flags``) and, under
  ``signal``, each stream's flex-signal metadata and the frame's provenance
  (``{"streams": {column: StreamMeta}, "history": [...]}``, the layout
  flex-signal's Parquet files use).

A dataset is stored from, and read back as, a :class:`~flexsignal.SignalFrame`,
so its flags, metadata and history come back as they went in. Only the units
are declared with the study, so they stay with the dataset's name; everything
else belongs to each stored run.

Units are found the way the exporter finds them (pint's parts, verified with
the backend's resolver), and failing that by the resolver's own text lookup,
which understands spellings like ``m3/day``. A unit the resolver can't place is
stored as text only, with a warning; without a resolver (the memory backend)
every unit is stored as text only. A dataset read back has each stream's unit
by :func:`~flexorchestrator.export.units.stored_unit`: the text as written when
it's a Pyomo unit, else the QUDT key's Pyomo unit, else the text.
"""

import json
import math
import warnings
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

import numpy as np
import pandas as pd
from flexsignal import SignalFrame
from flexsignal.core.flags import FLAG_DTYPE, Flag

from flexorchestrator.backend.base import StorageBackend, align, recording, to_rows
from flexorchestrator.errors import StorageError, UnitError
from flexorchestrator.export.units import UnitMapper, local_name, stored_unit
from flexorchestrator.signals import FLAGS_SUFFIX, reraised

DATA_KIND = "data"
MANIFEST = "manifest"
"""str: The label of a dataset's JSON manifest."""


@dataclass(frozen=True)
class StoredData:
    """What :meth:`~flexorchestrator.Orchestrator.store_data` stored.

    Attributes:
        name: The dataset's name.
        run_id: The backend run.
        columns: The column names, in order.
        rows: The number of rows.
        units: ``{column: QUDT key or None}``.
        flags: The columns whose quality flags were stored.
        source_units: ``{column: unit as written, or None}``.
    """

    name: str
    run_id: str
    columns: list[str]
    rows: int
    units: dict[str, str | None]
    flags: list[str]
    source_units: dict[str, str | None] = field(default_factory=dict)


def column_label(name: str, column: str) -> str:
    """Return the variable label of a dataset column."""
    return f"{name}/{column}"


def flags_label(name: str, column: str) -> str:
    """Return the variable label of a dataset column's quality flags."""
    return f"{name}/{column}{FLAGS_SUFFIX}"


def qudt_unit(text: str | None, mapper: UnitMapper) -> str | None:
    """Return the verified QUDT key for a unit as a user wrote it, or ``None``.

    Without a resolver no key can be verified, so the answer is ``None``.
    """
    if text is None:
        return None
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        try:
            mapping = mapper.map(text)
        except UnitError:
            mapping = None
    if mapping is not None and mapping.verified:
        return mapping.qudt
    found = mapper.resolve(text)
    return local_name(found) if found else None


def store(
    backend: StorageBackend,
    study: str,
    name: str,
    signal: SignalFrame,
    mapper: UnitMapper,
    metadata: Mapping[str, Any],
) -> StoredData:
    """Declare and record one dataset as a run of ``study``.

    Everything is checked and declared before the run starts.

    Args:
        backend: The store.
        study: The ``<s>::data`` study.
        name: The dataset's name.
        signal: The data, its streams' units as the user wrote them.
        mapper: Finds each unit's QUDT key.
        metadata: The run metadata.

    Returns:
        What was stored.

    Raises:
        StorageError: If the table is empty, its provenance isn't JSON, or a
            column is already declared with other units: a dataset name keeps
            its columns' units for the life of the study, even after the
            dataset is replaced.
    """
    if not len(signal) or not signal.columns:
        raise StorageError(f"Dataset {name!r} has no rows or no columns.")
    units = signal.units
    meta = {column: item.model_dump() for column, item in signal.meta.items()}
    history = list(signal.history)
    try:
        json.dumps([meta, history])
    except (TypeError, ValueError) as exc:
        raise StorageError(
            f"Dataset {name!r}'s metadata or history isn't JSON ({exc})."
        ) from None
    timestamps = list(signal.index.to_pydatetime())
    values = signal.values
    columns = {
        column: [None if math.isnan(v) else float(v) for v in values[column]]
        for column in signal.columns
    }
    flag_rows = _flag_rows(signal)
    flagged = list(flag_rows)
    keys = {column: qudt_unit(units.get(column), mapper) for column in columns}
    for column, key in keys.items():
        # Without a resolver no unit can be verified, so there is nothing to warn about.
        if key is None and units.get(column) is not None and mapper.resolver:
            warnings.warn(
                f"No QUDT unit for {units[column]!r} (column {column!r}); storing "
                "it with its unit text only.",
                stacklevel=3,
            )
        label = column_label(name, column)
        declared = backend.variable(study, label)
        _check_unit(declared, name, column, key, units)
        if declared is None:
            backend.declare(
                study,
                label,
                role="input",
                kind="timeseries",
                unit=key,
                metadata={
                    "dataset": name,
                    "column": column,
                    "source_unit": units.get(column),
                },
            )
    for column in flagged:
        backend.declare(
            study,
            flags_label(name, column),
            role="input",
            kind="timeseries",
            metadata={"dataset": name, "column": column, "flags": True},
        )
    backend.declare(study, MANIFEST, role="input", kind="json")
    manifest = {
        "name": name,
        "columns": list(columns),
        "units": keys,
        "source_units": {column: units.get(column) for column in columns},
        "rows": len(timestamps),
        "start": min(timestamps).isoformat(),
        "end": max(timestamps).isoformat(),
        "flags": flagged,
        "signal": {"streams": meta, "history": history},
    }
    values: dict[str, Any] = {MANIFEST: manifest}
    for column, column_values in columns.items():
        values[column_label(name, column)] = to_rows(timestamps, column_values)
    for column, rows in flag_rows.items():
        bits = [float(b) for b in signal.flags[column].to_numpy()[rows]]
        values[flags_label(name, column)] = to_rows([timestamps[i] for i in rows], bits)
    # One call: Acquirium records every column in as few requests as it can.
    with recording(backend, study, metadata) as run_id:
        backend.record_many(run_id, values)
    return StoredData(
        name,
        run_id,
        list(columns),
        len(timestamps),
        keys,
        flagged,
        {column: units.get(column) for column in columns},
    )


def _flag_rows(signal: SignalFrame) -> dict[str, np.ndarray]:
    """Return ``{column: row positions}`` of the flags to store, sparse.

    A column's flags are stored at its gaps and wherever a value carries a
    flag; :func:`read` takes ``0`` for every other row. A gap keeps a flag row
    even when it's only ``MISSING``: a timeseries has no sample at a gap, so
    the flag row is what keeps the row's timestamp when the column is read
    on its own.
    """
    keep = signal.values.isna().to_numpy() | (signal.flags.to_numpy() != 0)
    return {
        column: np.flatnonzero(keep[:, i])
        for i, column in enumerate(signal.columns)
        if keep[:, i].any()
    }


def _check_unit(
    declared: Any,
    name: str,
    column: str,
    key: str | None,
    units: Mapping[str, str | None],
) -> None:
    """Refuse a column whose earlier declaration has another unit.

    The same QUDT key spelled another way (``m3/day`` read back as
    ``meter**3/day``) is the same unit.
    """
    if declared is None:
        return
    before = declared.metadata.get("source_unit")
    if (declared.unit, before) == (key, units.get(column)):
        return
    if key is not None and declared.unit == key:
        return
    raise StorageError(
        f"Column {column!r} of dataset {name!r} was stored in this study with "
        f"unit {before!r}, not {units.get(column)!r}. A dataset name keeps its "
        "columns' units for the life of the study, even after the dataset is "
        "replaced. Store the data under another name, or delete the study."
    )


def read(
    backend: StorageBackend,
    study: str,
    run_id: str,
    name: str,
    columns: list[str] | None,
) -> SignalFrame:
    """Read a dataset back as a SignalFrame, its columns aligned on their timestamps.

    Each stream's unit is :func:`~flexorchestrator.export.units.stored_unit`
    of its QUDT key and the unit as written.

    Args:
        backend: The store.
        study: The ``<s>::data`` study.
        run_id: The dataset's run.
        name: The dataset's name.
        columns: The columns to read, in order; every column if ``None``.

    Returns:
        The values, flags, stream metadata and history.

    Raises:
        StorageError: If ``columns`` names a column the dataset doesn't have.
    """
    [manifest] = backend.records(study, run_id, labels=[MANIFEST])
    info = manifest.value
    stored = info["columns"]
    wanted = stored if columns is None else list(columns)
    missing = [c for c in wanted if c not in stored]
    if missing:
        raise StorageError(
            f"Dataset {name!r} has no column {missing[0]!r}; it has {stored}."
        )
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
        np.where(values.isna().to_numpy(), int(Flag.MISSING), 0).astype(FLAG_DTYPE),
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
    signal = info.get("signal") or {}
    streams = signal.get("streams") or {}
    keys, texts = info.get("units", {}), info.get("source_units", {})
    meta = {
        c: {**streams.get(c, {}), "units": stored_unit(keys.get(c), texts.get(c))}
        for c in wanted
    }
    with reraised(StorageError, f"Dataset {name!r}: "):
        return SignalFrame(values, flags, meta, signal.get("history", ()))
