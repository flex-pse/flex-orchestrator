"""Stored data: datasets, results and general-store streams, read one way.

:func:`read` reads what a :class:`~flexorchestrator.fitting.Selector` names
and gives it back as a :class:`~flexsignal.SignalFrame`.
:meth:`~flexorchestrator.Orchestrator.get_data`, fits and model inputs all
read through it, so a selector reads the same data wherever it's used.

Every stream of the frame is labelled:

- ``units``: its Pyomo unit, by
  :func:`~flexorchestrator.export.units.stored_unit`;
- ``source``: where a stream or result came from: its reference URI, or
  ``result:<tag>@<run_id>``;
- ``description``: a general-store stream's label (``"Feed flow"``);
- ``timestamp``: what its stamps mark.

A dataset comes back with the flags, stream metadata and history it was
stored with (its run is in the provenance); a stream or result has
``MISSING`` flags where it has no value.

:func:`store_streams` writes the other way, into the general store: a
stream per column, its samples and its unit, and nothing else.
"""

import math
import re
import warnings
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

import numpy as np
import pandas as pd
from flexsignal import SignalFrame
from flexsignal.core.flags import Flag
from flexsignal.core.meta import DEFAULT_TIMESTAMP, TimestampMark

from flexorchestrator import data as datasets
from flexorchestrator.backend.base import Overlap, to_utc
from flexorchestrator.errors import StorageError, UnitError
from flexorchestrator.export.units import (
    UnitMapper,
    conversion_factor,
    pyomo_unit_of,
    stored_unit,
)
from flexorchestrator.fitting.models import Selector, Window
from flexorchestrator.signals import as_signal, signal_frame, window

# SPARQL Update keywords; a selector's query may only read.
_UPDATE = re.compile(
    r"\b(INSERT|DELETE|LOAD|CLEAR|DROP|CREATE|ADD|MOVE|COPY)\b", re.IGNORECASE
)


@dataclass
class Selected:
    """The data one selector read, and what it resolved to.

    Attributes:
        signal: The data: values on a UTC index, flags and stream metadata.
        provenance: What the selector resolved to: ``kind``, the dataset or
            result and its run, or the streams' ``refs``; and the ``rows``,
            ``columns``, ``units`` and ``timestamp`` read.
    """

    signal: SignalFrame
    provenance: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_frame(
        cls,
        frame: pd.DataFrame,
        units: dict[str, str | None] | None = None,
        provenance: dict[str, Any] | None = None,
        timestamp: TimestampMark = DEFAULT_TIMESTAMP,
    ) -> "Selected":
        """Build one from float columns on a UTC index."""
        return cls(signal_frame(frame, units or {}, timestamp), dict(provenance or {}))

    @property
    def frame(self) -> pd.DataFrame:
        """The values, a float column per stream on a UTC index named ``time``."""
        return self.signal.to_pandas()

    @property
    def units(self) -> dict[str, str | None]:
        """``{column: Pyomo unit or None}``."""
        return {column: meta.units for column, meta in self.signal.meta.items()}

    @property
    def timestamp(self) -> TimestampMark:
        """The first stream's timestamp mark (what its stamps mark), ``end`` if none."""
        marks = [m.timestamp for m in self.signal.meta.values() if m.timestamp]
        return marks[0] if marks else DEFAULT_TIMESTAMP


def read(
    orch: Any,
    selector: Selector,
    window: Window | None = None,
    *,
    restamp: bool = True,
) -> Selected:
    """Read what ``selector`` names from the orchestrator's store.

    Args:
        orch: The orchestrator; its selected study is the default for a
            ``dataset`` and the only one for a ``result``.
        selector: What to read.
        window: Another window to read within (a fit's, say), intersected with
            the selector's ``start`` and ``end``.
        restamp: Mark every stream with the selector's ``timestamp``. Without
            it, a dataset keeps the marks it was stored with and a result is
            marked ``start``.

    Returns:
        The data and its provenance. It may have no rows.

    Raises:
        TagNotFoundError: If the dataset or result doesn't exist.
        StorageError: If the selector matches no stream, or names a column, a
            key or a unit that doesn't fit the data.
    """
    start, end = bounds(selector, window)
    if selector.kind == "dataset":
        found = _dataset(orch, selector, start, end)
    elif selector.kind == "result":
        found = _result(orch, selector, start, end)
    else:
        found = _streams(orch, selector, start, end)
    found = _rename(found, selector)
    found = _convert(found, selector)
    if restamp:
        found.signal = _restamp(found.signal, selector.timestamp or DEFAULT_TIMESTAMP)
    found.provenance.update(
        {
            "rows": len(found.signal),
            "columns": list(found.signal.columns),
            "units": found.units,
            "timestamp": found.timestamp,
        }
    )
    return found


def bounds(selector: Selector, window: Window | None) -> tuple[Any, Any]:
    """The latest start and the earliest end of a selector and a window (UTC)."""
    starts = [w for w in (selector.start, window and window.start) if w is not None]
    ends = [w for w in (selector.end, window and window.end) if w is not None]
    start = max((to_utc(w) for w in starts), default=None)
    end = min((to_utc(w) for w in ends), default=None)
    return start, end


def describe(selector: Selector) -> str:
    """A selector in brief, for messages: ``{'dataset': 'ro'}``."""
    return f"{{{selector.kind!r}: {getattr(selector, selector.kind)!r}}}"


def _dataset(orch: Any, selector: Selector, start: Any, end: Any) -> Selected:
    from flexorchestrator.orchestrator import LEDGERS

    study = selector.study or orch.study
    name = selector.dataset
    run = orch._latest(name, datasets.DATA_KIND, study)
    ledger = orch._ledger(study, LEDGERS[datasets.DATA_KIND])
    signal = datasets.read(orch.backend, ledger, run.run_id, name, selector.columns)
    return Selected(
        window(signal, start, end),
        {"kind": "dataset", "study": study, "dataset": name, "run_id": run.run_id},
    )


def _result(orch: Any, selector: Selector, start: Any, end: Any) -> Selected:
    handle = orch.result(selector.result)
    table = handle.to_frame("pandas")
    missing = [key for key in selector.keys if key not in table.columns]
    if missing:
        raise StorageError(
            f"Result {selector.result!r} has no timeseries {missing}; it has "
            f"{list(table.columns)}."
        )
    frame = table[list(selector.keys)]
    if start is not None:
        frame = frame[frame.index >= start]
    if end is not None:
        frame = frame[frame.index <= end]
    units = handle.units
    label = f"result:{selector.result}@{handle.run_id}"
    signal = SignalFrame(
        _floats(frame),
        meta={
            key: {"units": units.get(key), "source": label, "timestamp": "start"}
            for key in selector.keys
        },
    )
    return Selected(
        signal, {"kind": "result", "result": selector.result, "run_id": handle.run_id}
    )


def _streams(orch: Any, selector: Selector, start: Any, end: Any) -> Selected:
    backend = orch.backend
    provenance: dict[str, Any] = {"kind": selector.kind}
    if selector.kind == "ref_uris":
        refs = list(dict.fromkeys(selector.ref_uris))
    elif selector.kind == "streams":
        named = {
            backend.stream_ref(s.source_id, s.stream_name): s for s in selector.streams
        }
        refs = list(named)
    elif selector.kind == "resolve":
        found = backend.find_streams(selector.resolve)
        if len(found) != 1:
            labels = [f"{f['label']} ({f['ref']})" for f in found]
            raise StorageError(
                f"resolve {selector.resolve!r} matched "
                + (f"{len(found)} streams: {labels}" if found else "no stream")
                + "; it must match exactly one. Use ref_uris to name streams."
            )
        refs = [found[0]["ref"]]
        provenance.update({"text": selector.resolve, "label": found[0]["label"]})
    else:
        query = selector.sparql
        if _UPDATE.search(query) or not re.search(r"\bSELECT\b", query, re.I):
            raise StorageError(
                "A sparql selector must be a read-only SELECT query; updates are "
                "refused."
            )
        rows = backend.sparql_select(query)["rows"]
        refs = list(dict.fromkeys(row[0] for row in rows if row and row[0]))
        provenance["query"] = query
        if not refs:
            raise StorageError("The sparql selector's query returned no stream refs.")
    info = backend.stream_info(refs)
    if selector.kind == "streams":
        for ref, stream in named.items():
            if info[ref]["stream_name"] is None:
                raise StorageError(
                    f"There's no stream {stream.stream_name!r} from source "
                    f"{stream.source_id!r}."
                )
    columns, meta = {}, {}
    for ref in refs:
        found = info[ref]
        name = found["stream_name"] or ref.rsplit("#", 1)[-1].rsplit("/", 1)[-1]
        if name in columns:
            raise StorageError(
                f"Two streams are both named {name!r}; rename them by ref URI."
            )
        rows = backend.stream_rows(ref, start, end)
        columns[name] = pd.Series(
            [value for _, value in rows],
            index=pd.DatetimeIndex([when for when, _ in rows], tz="UTC"),
            dtype="float64",
        )
        meta[name] = {
            "units": stored_unit(found["unit"], found.get("source_unit")),
            "source": ref,
            "description": found.get("label"),
        }
        provenance.setdefault("refs", {})[name] = ref
    frame = pd.DataFrame(columns).sort_index()
    return Selected(SignalFrame(_floats(frame), meta=meta), provenance)


def _rename(found: Selected, selector: Selector) -> Selected:
    mapping = dict(selector.rename)
    if not mapping:
        return found
    signal = found.signal
    columns = list(signal.columns)
    if "*" in mapping:
        if len(mapping) != 1 or len(columns) != 1:
            raise StorageError(
                f"rename {{'*': ...}} needs a selector with one column; "
                f"{describe(selector)} has {columns}."
            )
        mapping = {columns[0]: mapping["*"]}
    unknown = [c for c in mapping if c not in columns]
    if unknown:
        raise StorageError(
            f"rename names columns the selector doesn't have: {unknown}."
        )
    found.signal = SignalFrame(
        signal.values.rename(columns=mapping),
        signal.flags.rename(columns=mapping),
        {mapping.get(c, c): m for c, m in signal.meta.items()},
        signal.history,
    )
    if "refs" in found.provenance:
        found.provenance["refs"] = {
            mapping.get(c, c): r for c, r in found.provenance["refs"].items()
        }
    return found


def _convert(found: Selected, selector: Selector) -> Selected:
    if selector.units is None:
        return found
    signal = found.signal
    targets = (
        dict.fromkeys(signal.columns, selector.units)
        if isinstance(selector.units, str)
        else dict(selector.units)
    )
    unknown = [c for c in targets if c not in signal.columns]
    if unknown:
        raise StorageError(
            f"units= names columns the selector doesn't have: {unknown}."
        )
    values, meta = signal.values.copy(), dict(signal.meta)
    for column, target in targets.items():
        to = pyomo_unit_of(target)
        have = meta[column].units
        if to is None:
            raise StorageError(f"Can't read unit {target!r} for column {column!r}.")
        if have is None:
            raise StorageError(
                f"Column {column!r} has no stored unit, so it can't be converted "
                f"to {target!r}."
            )
        try:
            factor = conversion_factor(have, to)
        except UnitError as exc:
            raise StorageError(f"Column {column!r}: {exc}") from exc
        values[column] = values[column] * factor
        meta[column] = meta[column].model_copy(update={"units": to})
    found.signal = signal.evolve(values=values, meta=meta)
    return found


def _restamp(signal: SignalFrame, timestamp: TimestampMark) -> SignalFrame:
    return _with_meta(signal, {c: {"timestamp": timestamp} for c in signal.columns})


def _with_meta(signal: SignalFrame, updates: dict[str, dict[str, Any]]) -> SignalFrame:
    meta = {c: m.model_copy(update=updates.get(c, {})) for c, m in signal.meta.items()}
    return signal.evolve(meta=meta)


def _floats(frame: pd.DataFrame) -> pd.DataFrame:
    frame = frame.astype("float64")
    index = pd.DatetimeIndex(frame.index)
    # An empty frame's index has no time zone; any other is UTC already.
    index = index.tz_localize("UTC") if index.tz is None else index.tz_convert("UTC")
    frame.index = index.rename("time")
    return frame


@dataclass(frozen=True)
class StoredStreams:
    """What :meth:`~flexorchestrator.Orchestrator.store_streams` wrote.

    Attributes:
        source_id: The datasource.
        refs: ``{column: the stream's reference URI}``.
        rows: ``{column: samples written}``; a missing value is no sample.
        units: ``{column: QUDT key or None}``.
        source_units: ``{column: unit as given, or None}``.
        skipped: ``{column: samples left out}``, already stored
            (``overlap="keep"``).
    """

    source_id: str
    refs: dict[str, str]
    rows: dict[str, int]
    units: dict[str, str | None]
    source_units: dict[str, str | None]
    skipped: dict[str, int] = field(default_factory=dict)


def store_streams(
    backend: Any,
    mapper: UnitMapper,
    source: str,
    data: Any,
    *,
    units: Mapping[str, str | None] | None = None,
    labels: Mapping[str, str] | None = None,
    property_uris: Mapping[str, str] | None = None,
    time_column: str | None = None,
    replace: bool = False,
    overlap: Overlap = "keep",
) -> StoredStreams:
    """Write each column of ``data`` as a stream of ``source`` in the general store.

    See :meth:`~flexorchestrator.Orchestrator.store_streams`.

    Raises:
        StorageError: If the table can't be stored, it has no columns or no
            values, or ``labels`` or ``property_uris`` name a column it
            doesn't have.
    """
    signal = as_signal(data, units, time_column)
    columns = list(signal.columns)
    if not columns or not signal.values.notna().any().any():
        raise StorageError(f"Streams of {source!r}: the table has no values to store.")
    labels, property_uris = dict(labels or {}), dict(property_uris or {})
    for given, what in ((labels, "labels"), (property_uris, "property_uris")):
        unknown = sorted(set(given) - set(columns))
        if unknown:
            raise StorageError(
                f"{what}= names columns the table doesn't have: {unknown}."
            )
    kept = signal.flags.to_numpy() & np.uint16(0xFFFF ^ int(Flag.MISSING))
    if kept.any():
        warnings.warn(
            "A stream keeps values and a unit only; this SignalFrame's quality "
            "flags and history aren't stored. Store cleaned data with store_data.",
            stacklevel=3,
        )
    texts = signal.units
    keys = {c: datasets.qudt_unit(texts.get(c), mapper) for c in columns}
    for column, key in keys.items():
        if key is None and texts.get(column) is not None and mapper.resolver:
            warnings.warn(
                f"No QUDT unit for {texts[column]!r} (stream {column!r}); storing it "
                "with its unit text only.",
                stacklevel=3,
            )
    refs = backend.register_streams(
        source,
        [
            {
                "stream_name": column,
                "label": labels.get(column),
                "property_uri": property_uris.get(column),
                "unit": keys[column],
                "source_unit": texts.get(column),
            }
            for column in columns
        ],
    )
    stamps = list(signal.index.to_pydatetime())
    values = signal.values
    rows = {
        column: [
            (when, float(value))
            for when, value in zip(stamps, values[column], strict=True)
            if not math.isnan(value)
        ]
        for column in columns
    }
    written = backend.write_stream_rows(source, rows, replace=replace, overlap=overlap)
    return StoredStreams(
        source,
        {column: refs[column] for column in columns},
        {column: written.get(column, 0) for column in columns},
        keys,
        {column: texts.get(column) for column in columns},
        {column: len(rows[column]) - written.get(column, 0) for column in columns},
    )
