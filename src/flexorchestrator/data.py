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
from datetime import UTC, datetime
from typing import Any

import numpy as np
import pandas as pd
from flexsignal import SignalFrame
from flexsignal.core.flags import FLAG_DTYPE, Flag

from flexorchestrator.backend.base import (
    OVERLAPS,
    Overlap,
    StorageBackend,
    align_series,
    read_series,
    recording,
    to_rows,
)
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
        rows: The number of rows (after an append, the dataset's total).
        units: ``{column: QUDT key or None}``.
        flags: The columns whose quality flags were stored.
        source_units: ``{column: unit as written, or None}``.
        appended: How many new rows an append added (0 for a store).
        replaced: How many stored rows an append replaced (``overlap="replace"``).
        skipped: How many rows an append left out because they were already
            stored (``overlap="keep"``).
    """

    name: str
    run_id: str
    columns: list[str]
    rows: int
    units: dict[str, str | None]
    flags: list[str]
    source_units: dict[str, str | None] = field(default_factory=dict)
    appended: int = 0
    replaced: int = 0
    skipped: int = 0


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
    # Each column goes to the backend as arrays without its gaps (a Series):
    # no Python object per sample.
    index = signal.index
    stamps = index.tz_convert("UTC").tz_localize(None).as_unit("us").to_numpy()
    columns = {
        column: signal.values[column].to_numpy(dtype="float64")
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
        "rows": len(index),
        "start": index.min().to_pydatetime().isoformat(),
        "end": index.max().to_pydatetime().isoformat(),
        "flags": flagged,
        "signal": {"streams": meta, "history": history},
    }
    values: dict[str, Any] = {MANIFEST: manifest}
    for column, column_values in columns.items():
        held = ~np.isnan(column_values)
        values[column_label(name, column)] = (stamps[held], column_values[held])
    for column, rows in flag_rows.items():
        bits = signal.flags[column].to_numpy()[rows].astype("float64")
        values[flags_label(name, column)] = (stamps[rows], bits)
    # One call: Acquirium records every column in as few requests as it can.
    with recording(backend, study, metadata) as run_id:
        backend.record_many(run_id, values)
    return StoredData(
        name,
        run_id,
        list(columns),
        len(index),
        keys,
        flagged,
        {column: units.get(column) for column in columns},
    )


def append(
    backend: StorageBackend,
    study: str,
    run_id: str,
    name: str,
    signal: SignalFrame,
    *,
    overlap: Overlap = "keep",
) -> StoredData:
    """Add rows to a stored dataset, in its run.

    Overlap is a row whose timestamp the dataset already has; rows before,
    after or between the stored ones are simply added. At an overlapping row:

    - ``"keep"`` (the default) keeps the stored row and leaves the new one
      out, so appending the same data again changes nothing;
    - ``"replace"`` writes the new row's values and flags over the stored
      ones, for the columns the new frame has (a NaN there becomes a gap);
    - ``"error"`` raises, and nothing is written.

    Args:
        backend: The store.
        study: The ``<s>::data`` study.
        run_id: The dataset's run.
        name: The dataset's name.
        signal: The rows to add: some or all of the dataset's columns. A
            column it doesn't have is a gap at its new rows.
        overlap: What to do at a timestamp the dataset has.

    Returns:
        The dataset after the append, with how many rows were added, replaced
        and skipped.

    Raises:
        StorageError: If ``signal`` has a column the dataset doesn't, a unit or
            stream metadata other than the stored one, or (``"error"``) a
            stored timestamp; or the backend can't extend a run (Acquirium).
    """
    if overlap not in OVERLAPS:
        raise ValueError(f"overlap must be one of {OVERLAPS}, not {overlap!r}.")
    [manifest] = backend.records(study, run_id, labels=[MANIFEST])
    info = manifest.value
    stored = info["columns"]
    extra = [c for c in signal.columns if c not in stored]
    if extra:
        raise StorageError(
            f"Dataset {name!r} has no column {extra[0]!r} (it has {stored}); "
            "store it again with replace=True to add a column."
        )
    keys, texts = info.get("units", {}), info.get("source_units", {})
    streams = (info.get("signal") or {}).get("streams") or {}
    meta = _merged_meta(name, signal, streams, keys, texts)
    new = list(signal.index.to_pydatetime())
    start = datetime.fromisoformat(info["start"])
    end = datetime.fromisoformat(info["end"])
    shared: set[datetime] = set()
    if new and min(new) <= end and max(new) >= start:
        # Only an append into the stored range needs the stored stamps.
        held = read(backend, study, run_id, name, None)
        shared = set(held.index.to_pydatetime()) & set(new)
    if shared and overlap == "error":
        first, last = min(shared), max(shared)
        raise StorageError(
            f"{len(shared)} row(s) of dataset {name!r} are already stored, from "
            f"{first.isoformat()} to {last.isoformat()}; nothing was written. "
            "Pass overlap='keep' or 'replace'."
        )
    skipped = 0
    if shared and overlap == "keep":
        mask = ~signal.index.isin(list(shared))
        skipped = int((~mask).sum())
        signal = SignalFrame(
            signal.values.loc[mask],
            signal.flags.loc[mask],
            signal.meta,
            signal.history,
        )
        new = list(signal.index.to_pydatetime())
        shared = set()
    added = [t for t in new if t not in shared]
    values: dict[str, Any] = {}
    drop: dict[str, list[datetime]] = {}
    flagged = list(info.get("flags", []))
    if len(signal):
        timestamps = new
        flag_rows = _flag_rows(signal)
        for column in signal.columns:
            series = signal.values[column]
            values[column_label(name, column)] = to_rows(
                timestamps, [None if math.isnan(v) else float(v) for v in series]
            )
            gaps = [t for t, v in zip(timestamps, series, strict=True) if math.isnan(v)]
            replaced_gaps = [t for t in gaps if t in shared]
            if replaced_gaps:
                drop[column_label(name, column)] = replaced_gaps
            if shared and column in flagged:
                drop[flags_label(name, column)] = sorted(shared)
            rows = flag_rows.get(column)
            if rows is not None:
                bits = [float(b) for b in signal.flags[column].to_numpy()[rows]]
                values[flags_label(name, column)] = to_rows(
                    [timestamps[i] for i in rows], bits
                )
        # A column the new rows don't have is a gap there: its flag row keeps
        # the row's timestamp when that column is read on its own.
        fresh = sorted(set(added))
        for column in stored:
            if column not in signal.columns and fresh:
                values[flags_label(name, column)] = to_rows(
                    fresh, [float(Flag.MISSING)] * len(fresh)
                )
    newly_flagged = [
        c for c in stored if c not in flagged and flags_label(name, c) in values
    ]
    for column in newly_flagged:
        backend.declare(
            study,
            flags_label(name, column),
            role="input",
            kind="timeseries",
            metadata={"dataset": name, "column": column, "flags": True},
        )
    flagged = [c for c in stored if c in flagged or c in newly_flagged]
    history = list((info.get("signal") or {}).get("history") or [])
    if added or shared:
        history.append(
            {
                "step": "append",
                "rows": len(added),
                "replaced": len(shared),
                "start": min(new).isoformat(),
                "end": max(new).isoformat(),
                "overlap": overlap,
                "at": datetime.now(UTC).isoformat(),
            }
        )
    history.extend(h for h in signal.history if h not in history)
    if added:
        start = min(start, min(added))
        end = max(end, max(added))
    info = {
        **info,
        "rows": info["rows"] + len(added),
        "start": start.isoformat(),
        "end": end.isoformat(),
        "flags": flagged,
        "signal": {"streams": meta, "history": history},
    }
    try:
        json.dumps(history)
    except (TypeError, ValueError) as exc:
        raise StorageError(
            f"Dataset {name!r}'s new history isn't JSON ({exc})."
        ) from None
    values[MANIFEST] = info
    backend.extend_run(run_id, values, drop=drop)
    return StoredData(
        name,
        run_id,
        list(stored),
        info["rows"],
        dict(keys),
        flagged,
        {c: texts.get(c) for c in stored},
        appended=len(added),
        replaced=len(shared),
        skipped=skipped,
    )


def _merged_meta(
    name: str,
    signal: SignalFrame,
    streams: Mapping[str, Any],
    keys: Mapping[str, str | None],
    texts: Mapping[str, str | None],
) -> dict[str, Any]:
    """Return the stored stream metadata, filled in from the new frame's.

    A field both have must agree; units must be the stored unit, as written
    or as read back.

    Raises:
        StorageError: For a unit or field that differs.
    """
    merged = {c: dict(m) for c, m in streams.items()}
    for column in signal.columns:
        item = signal.meta[column].model_dump()
        unit = item.pop("units")
        allowed = {texts.get(column), stored_unit(keys.get(column), texts.get(column))}
        if unit is not None and unit not in allowed:
            raise StorageError(
                f"Column {column!r} of dataset {name!r} is stored in "
                f"{texts.get(column)!r}, not {unit!r}; convert it first."
            )
        before = merged.setdefault(column, {})
        for key, value in item.items():
            if value is None:
                continue
            if before.get(key) not in (None, value):
                raise StorageError(
                    f"Column {column!r} of dataset {name!r} has {key} "
                    f"{before[key]!r}, not {value!r}."
                )
            before[key] = value
    return merged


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
    # Arrays all the way: no Python object per sample (a year of five-minute
    # data is 105,120 rows a column).
    by_column = {
        labels[label]: arrays
        for label, arrays in read_series(backend, study, run_id, list(labels)).items()
    }
    stamps, aligned = align_series(by_column, list(labels.values()))
    index = pd.DatetimeIndex(stamps).tz_localize("UTC").rename("time")
    values = pd.DataFrame({c: aligned[c] for c in wanted}, index=index)
    # A gap is MISSING; a stored flag, where there is one, wins.
    bits = np.where(np.isnan(values.to_numpy()), int(Flag.MISSING), 0)
    for column in flagged:
        stored_bits = aligned[column + FLAGS_SUFFIX]
        i = wanted.index(column)
        bits[:, i] = np.where(
            np.isnan(stored_bits), bits[:, i], np.rint(np.nan_to_num(stored_bits))
        )
    flags = pd.DataFrame(bits.astype(FLAG_DTYPE), index=index, columns=wanted)
    signal = info.get("signal") or {}
    streams = signal.get("streams") or {}
    keys, texts = info.get("units", {}), info.get("source_units", {})
    meta = {
        c: {**streams.get(c, {}), "units": stored_unit(keys.get(c), texts.get(c))}
        for c in wanted
    }
    with reraised(StorageError, f"Dataset {name!r}: "):
        return SignalFrame(values, flags, meta, signal.get("history", ()))
