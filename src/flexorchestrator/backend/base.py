"""The storage contract every backend implements.

It mirrors Acquirium's study API, so the memory backend behaves like
Acquirium and the same contract tests run against both:

- a **study** holds variable declarations and runs; defining one is
  idempotent, as in Acquirium;
- a **variable** is declared once per study with a role, kind, unit and
  metadata, and keeps them: a later declaration of the same label with another
  shape is an error;
- a **run** starts with its metadata (which can't change afterwards), records
  values for declared variables, and ends ``succeeded`` or ``failed``;
- finished runs, and whole studies, can be **deleted** (never a running one);
- a **table** variable records a whole polars DataFrame (Acquirium stores it
  as Parquet), and a timeseries sample always has a value: a missing value is
  no sample;
- a **timeseries** is recorded as rows (:data:`Row`) or, much faster for long
  series, as a :data:`Series` of two arrays; either reads back as rows from
  ``StorageBackend.records`` and as arrays from
  ``StorageBackend.series``;
- a **file** variable records a :class:`FileValue`, bytes with a file name
  (an Acquirium artifact, stored once per content hash).

Timestamps are timezone-aware UTC datetimes on the way out; naive datetimes
going in are taken as UTC.
"""

from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal, Protocol

import numpy as np
import pandas as pd

from flexorchestrator.errors import StorageError

Role = Literal["input", "output"]
VariableKind = Literal["timeseries", "scalar", "json", "table", "file"]
RunStatus = Literal["running", "succeeded", "failed"]
Overlap = Literal["keep", "replace", "error"]
"""What a write does at a stamp already stored: keep it, replace it, or raise."""
OVERLAPS = ("keep", "replace", "error")
Row = tuple[datetime, float]
"""One timeseries sample, ``(timestamp, value)``."""

Series = tuple[np.ndarray, np.ndarray]
"""A timeseries as arrays, ``(stamps, values)``, in time order: the stamps are
``datetime64[us]`` in UTC (without a time zone), the values ``float64``."""


@dataclass(frozen=True)
class Variable:
    """A declared variable.

    Attributes:
        label: The variable's label, unique within its study.
        role: ``"input"`` or ``"output"``.
        kind: ``"timeseries"``, ``"scalar"``, ``"json"``, ``"table"`` or
            ``"file"``.
        unit: The QUDT unit key, or ``None``.
        metadata: Everything else declared with it.
    """

    label: str
    role: Role
    kind: VariableKind
    unit: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class FileValue:
    """The value of a ``file`` variable.

    Attributes:
        name: The file name (no directory).
        data: The file's bytes.
    """

    name: str
    data: bytes = field(repr=False)


@dataclass(frozen=True)
class Run:
    """One run of a study.

    Attributes:
        run_id: The backend's id for the run.
        status: ``"running"``, ``"succeeded"`` or ``"failed"``.
        metadata: The metadata the run started with.
        started_at: When it started (UTC).
        error: ``{"type", "message"}`` for a failed run.
    """

    run_id: str
    status: RunStatus
    metadata: dict[str, Any]
    started_at: datetime | None = None
    error: Any = None


@dataclass(frozen=True)
class Record:
    """One value a run recorded.

    Attributes:
        label: The variable's label.
        kind: The variable's kind.
        value: The value of a scalar or JSON variable, the polars DataFrame
            of a table, or the :class:`FileValue` of a file.
        rows: The samples of a timeseries, in time order.
    """

    label: str
    kind: VariableKind
    value: Any = None
    rows: list[Row] | None = None


class StorageBackend(Protocol):
    """What the orchestrator needs from a store.

    Attributes:
        resolve_unit: Looks a unit up in QUDT (see
            :data:`flexorchestrator.export.units.Resolver`), or ``None`` if the
            backend has no unit vocabulary.
    """

    resolve_unit: Callable[[str], Mapping[str, Any] | None] | None

    def define_study(self, name: str) -> None:
        """Create the study if it doesn't exist (idempotent)."""

    def has_study(self, name: str) -> bool:
        """Return whether the study exists."""

    def studies(self) -> list[str]:
        """Return the names of every study, sorted."""

    def variable(self, study: str, label: str) -> Variable | None:
        """Return the declaration of ``label``, or ``None``."""

    def declare(
        self,
        study: str,
        label: str,
        *,
        role: Role,
        kind: VariableKind,
        unit: str | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> Variable:
        """Declare a variable, or return it if declared the same way.

        Raises:
            StorageError: If ``label`` is declared with another role, kind,
                unit or metadata, or the backend rejects the unit.
        """

    def start_run(self, study: str, metadata: Mapping[str, Any]) -> str:
        """Start a run and return its id."""

    def record(self, run_id: str, label: str, value: Any) -> None:
        """Record a value in a running run.

        ``value`` is a list of :data:`~flexorchestrator.backend.base.Row` for a
        timeseries (every row with a number), a number or ``None`` for a scalar, any
        JSON value for a JSON variable, a polars DataFrame for a table, and a
        :class:`FileValue` for a file.

        Raises:
            StorageError: If the run isn't running, ``label`` isn't declared, or
                the value doesn't fit the variable's kind.
        """

    def record_many(self, run_id: str, values: Mapping[str, Any]) -> None:
        """Record several values in a running run: ``{label: value}``, in order.

        The same as :meth:`record` for each, but a backend sends them together:
        Acquirium records them in as few requests as it can, which matters for
        a run with many variables (a wide dataset, a result with many series).

        Raises:
            StorageError: As :meth:`record`, for any of them; a label that isn't
                declared is caught before anything is recorded.
        """

    def extend_run(
        self,
        run_id: str,
        values: Mapping[str, Any],
        *,
        drop: Mapping[str, Sequence[datetime]] | None = None,
    ) -> None:
        """Add to a run that succeeded: how a stored dataset grows.

        For a timeseries, the stamps in ``drop[label]`` are removed first, then
        ``values[label]``'s samples are added; a stamp the series has takes the
        new value. A timeseries the run hasn't recorded starts empty. Any other
        kind is recorded again, replacing its value. Labels new to the run
        follow those it has.

        Raises:
            StorageError: If the run didn't succeed (a running one records with
                :meth:`record_many`), a label isn't declared, or a value doesn't
                fit; then nothing is changed.
        """

    def finish_run(self, run_id: str) -> None:
        """Mark a running run ``succeeded``."""

    def fail_run(self, run_id: str, error: BaseException) -> None:
        """Mark a running run ``failed``, recording ``error``."""

    def runs(
        self,
        study: str,
        *,
        status: RunStatus | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> list[Run]:
        """Return the study's runs, oldest first.

        Args:
            study: The study.
            status: Only runs with this status.
            metadata: Only runs whose metadata has these exact values.
        """

    def variables(self, study: str) -> list[Variable]:
        """Return every variable declared in the study."""

    def delete_runs(self, study: str, run_ids: Sequence[str]) -> None:
        """Delete finished runs and everything they recorded.

        Raises:
            StorageError: If a run doesn't exist in the study or is still
                running; then nothing is deleted.
        """

    def delete_study(self, name: str) -> None:
        """Delete a study, its declarations and every run.

        Raises:
            StorageError: If the study doesn't exist or has a running run.
        """

    def records(
        self, study: str, run_id: str, labels: Sequence[str] | None = None
    ) -> list[Record]:
        """Return what a run recorded, in the order it was recorded.

        Args:
            study: The study.
            run_id: The run.
            labels: Only these labels; a backend then reads only their data.
        """

    def series(
        self, study: str, run_id: str, labels: Sequence[str]
    ) -> dict[str, Series]:
        """Return a run's timeseries ``labels`` as arrays, for fast reads.

        The samples are the same as :meth:`records` gives, without a Python
        object per sample. ``series_from_records`` does it for a backend
        with no faster way.

        Args:
            study: The study.
            run_id: The run.
            labels: The timeseries to read; one the run didn't record, or that
                isn't a timeseries, is left out.

        Returns:
            ``{label: (stamps, values)}``; see ``Series``.

        Raises:
            StorageError: If the study has no such run.
        """


STREAM_FIELDS = (
    "source_id",
    "stream_name",
    "label",
    "property_uri",
    "unit",
    "source_unit",
)
"""tuple[str, ...]: What :meth:`StreamStore.stream_info` tells about a stream."""


class StreamStore(Protocol):
    """The general store: streams outside the experiment ledger.

    A plant historian's streams, say, or raw data a user loads with
    :meth:`~flexorchestrator.Orchestrator.store_streams`. Each stream is named
    by its ``source_id`` (the datasource) and its ``stream_name`` within it,
    has a ``label`` (``"Feed flow"``), may measure a ``property_uri``, and
    keeps its unit twice: ``unit``, the QUDT key, when it has one, and
    ``source_unit``, as it was given. A stream's samples are numbers; it has
    no flags or history.

    Every backend has one: Acquirium's general store, or one in the memory or
    files backend (:class:`~flexorchestrator.backend.streams.LocalStreams`),
    which has no SPARQL.
    """

    def stream_ref(self, source_id: str, stream_name: str) -> str:
        """Return the reference URI of ``source_id``'s stream ``stream_name``.

        It's derived from the two names, so the stream needn't exist.
        """

    def register_streams(
        self, source_id: str, streams: Sequence[Mapping[str, Any]]
    ) -> dict[str, str]:
        """Declare streams of ``source_id``; return ``{stream_name: ref}``.

        Each item has ``stream_name`` and, optionally, ``label`` (by default
        the stream name), ``property_uri``, ``unit`` (a QUDT key) and
        ``source_unit``. Registering a stream again updates its label and
        property.

        Raises:
            StorageError: If a stream is registered again with a unit it can't
                be converted to.
        """

    def write_stream_rows(
        self,
        source_id: str,
        rows: Mapping[str, Sequence[Row]],
        *,
        replace: bool = False,
        overlap: Overlap = "keep",
    ) -> dict[str, int]:
        """Write samples to registered streams; return ``{stream_name: written}``.

        At a stamp a stream already has, ``overlap`` decides: ``"keep"`` the
        stored sample (so a batch sent twice, by a driver that reconnected,
        say, adds nothing the second time), ``"replace"`` it, or raise
        (``"error"``) before anything is written. With ``replace``, each
        stream named keeps exactly the samples given.

        Raises:
            StorageError: If a stream isn't registered, a sample isn't a number,
                or ``overlap="error"`` and a stamp is already stored.
        """

    def stream_rows(self, ref: str, start: Any = None, end: Any = None) -> list[Row]:
        """Return a stream's samples between ``start`` and ``end``, oldest first."""

    def stream_end(self, ref: str) -> datetime | None:
        """Return the time of a stream's newest sample, or ``None`` if it has none.

        A driver feeding live data picks up from here after a restart.
        """

    def drop_stream_rows(self, ref: str, before: datetime) -> int:
        """Delete a stream's samples older than ``before``; return how many.

        For raw data past its use: with TimescaleDB, whole chunks go at once.
        """

    def stream_info(self, refs: Sequence[str]) -> dict[str, dict[str, Any]]:
        """Return ``{ref: {field: value}}`` for :data:`STREAM_FIELDS`.

        ``unit`` is a QUDT key, the unit :meth:`stream_rows` gives values in.
        A stream the store doesn't have gets ``None`` for every field.
        """

    def stream_refs(self, source_id: str) -> list[str]:
        """Return the reference URIs of every stream of ``source_id``."""

    def find_streams(self, text: str) -> list[dict[str, Any]]:
        """Return ``[{"ref", "label", "property_uri"}]`` for streams matching ``text``.

        A label equal to ``text`` (ignoring case) wins; failing that, every
        label containing all of its words. Sorted by label.
        """

    def sparql_select(self, query: str) -> dict[str, Any]:
        """Run a read-only SPARQL query; return ``{"columns", "rows"}``.

        Raises:
            StorageError: If the store has no SPARQL (memory and files).
        """


def to_utc(when: Any) -> datetime:
    """Return ``when`` as a timezone-aware UTC datetime.

    Args:
        when: A ``datetime`` (or a pandas ``Timestamp``); naive means UTC.

    Returns:
        The UTC datetime.

    Raises:
        StorageError: If ``when`` isn't a datetime.

    Example:
        >>> to_utc(datetime(2025, 7, 8)).isoformat()
        '2025-07-08T00:00:00+00:00'
    """
    # Already UTC: what pandas gives for a UTC index, so the usual case.
    if type(when) is datetime and when.tzinfo is UTC:
        return when
    if hasattr(when, "to_pydatetime"):
        when = when.to_pydatetime()
    if not isinstance(when, datetime):
        raise StorageError(
            f"Timeseries timestamps must be datetimes, not {type(when).__name__} "
            f"({when!r})."
        )
    if when.tzinfo is None:
        return when.replace(tzinfo=UTC)
    return when.astimezone(UTC)


def to_rows(timestamps: Sequence[Any], values: Sequence[float | None]) -> list[Row]:
    """Pair timestamps with values as UTC samples.

    Each sample is a :data:`~flexorchestrator.backend.base.Row`.

    A missing value (``None``) is left out: a timeseries has no sample there.

    Raises:
        StorageError: If a timestamp isn't a datetime.
    """
    return [
        (to_utc(when), value)
        for when, value in zip(timestamps, values, strict=True)
        if value is not None
    ]


def align(
    by_column: Mapping[str, Mapping[datetime, Any]], columns: Sequence[str]
) -> tuple[list[datetime], dict[str, list[Any]]]:
    """Put columns of ``{time: value}`` on the sorted union of their timestamps.

    Args:
        by_column: ``{column: {time: value}}``.
        columns: The columns to return, in order; one missing from
            ``by_column`` is all ``None``.

    Returns:
        ``(timestamps, {column: values})``, ``None`` where a column has no value.

    Example:
        >>> t1, t2 = datetime(2025, 1, 1, 1), datetime(2025, 1, 1, 2)
        >>> align({"a": {t2: 2.0}, "b": {t1: 1.0}}, ["a", "b"])[1]
        {'a': [None, 2.0], 'b': [1.0, None]}
    """
    timestamps = sorted({when for values in by_column.values() for when in values})
    return timestamps, {
        column: [by_column.get(column, {}).get(when) for when in timestamps]
        for column in columns
    }


_NO_STAMPS = np.array([], dtype="datetime64[us]")


def rows_to_series(rows: Sequence[Row]) -> Series:
    """Return samples as a :data:`Series`; naive stamps are taken as UTC.

    Example:
        >>> stamps, values = rows_to_series([(datetime(2025, 1, 1, tzinfo=UTC), 1.0)])
        >>> str(stamps[0]), values.tolist()
        ('2025-01-01T00:00:00.000000', [1.0])
    """
    if not rows:
        return _NO_STAMPS, np.array([], dtype="float64")
    when, values = zip(*rows, strict=True)
    stamps = pd.DatetimeIndex(when)
    if stamps.tz is not None:
        stamps = stamps.tz_convert("UTC").tz_localize(None)
    return stamps.as_unit("us").to_numpy(), np.array(values, dtype="float64")


def is_series(value: Any) -> bool:
    """Whether a timeseries value is a :data:`Series` (two arrays), not rows."""
    return (
        isinstance(value, tuple)
        and len(value) == 2
        and all(isinstance(part, np.ndarray) for part in value)
    )


def checked_series(label: str, series: Series) -> Series:
    """Check a :data:`Series` to store; return it in time order.

    A stamp given twice keeps its last value, as rows written to Postgres do.

    Raises:
        StorageError: If the stamps aren't datetimes, the two arrays differ in
            length, or a value is missing (NaN) or infinite.
    """
    stamps, values = series
    if stamps.dtype.kind != "M":
        raise StorageError(f"Timeseries {label!r} needs datetime64 stamps.")
    if len(stamps) != len(values):
        raise StorageError(f"Timeseries {label!r} has more stamps than values.")
    if np.isnat(stamps).any():
        raise StorageError(f"Timeseries {label!r} has a missing timestamp.")
    try:
        values = values.astype("float64")
    except (TypeError, ValueError):
        raise StorageError(
            f"Timeseries {label!r} has a value that isn't a number."
        ) from None
    if np.isnan(values).any():
        raise StorageError(f"Timeseries {label!r} has a row without a value.")
    if np.isinf(values).any():
        raise StorageError(f"Can't store an infinite value in timeseries {label!r}.")
    stamps = stamps.astype("datetime64[us]")
    if not len(stamps):
        return stamps, values
    order = np.argsort(stamps, kind="stable")
    stamps, values = stamps[order], values[order]
    last = np.append(stamps[1:] != stamps[:-1], True)
    return stamps[last], values[last]


def series_to_rows(series: Series) -> list[Row]:
    """Return a :data:`Series` as samples, with timezone-aware UTC stamps."""
    stamps, values = series
    when = pd.DatetimeIndex(stamps).tz_localize("UTC").to_pydatetime()
    return list(zip(when.tolist(), values.tolist(), strict=True))


def polars_series(stamps: Any, values: Any) -> Series:
    """Return a polars Datetime column and a numeric column as a :data:`Series`.

    A column with a time zone is converted to UTC; one without is taken as UTC.
    """
    import polars as pl

    if getattr(stamps.dtype, "time_zone", None) is not None:
        stamps = stamps.dt.convert_time_zone("UTC").dt.replace_time_zone(None)
    stamps = stamps.cast(pl.Datetime("us")).to_numpy()
    return stamps, values.cast(pl.Float64).to_numpy()


def series_from_records(
    backend: "StorageBackend", study: str, run_id: str, labels: Sequence[str]
) -> dict[str, Series]:
    """``StorageBackend.series`` from ``StorageBackend.records``."""
    return {
        r.label: rows_to_series(r.rows or [])
        for r in backend.records(study, run_id, labels=labels)
        if r.kind == "timeseries"
    }


def read_series(
    backend: Any, study: str, run_id: str, labels: Sequence[str]
) -> dict[str, Series]:
    """Call ``backend.series``, or build it from records for a backend without."""
    if hasattr(backend, "series"):
        return backend.series(study, run_id, labels)
    return series_from_records(backend, study, run_id, labels)


def align_series(
    by_column: Mapping[str, Series], columns: Sequence[str]
) -> tuple[np.ndarray, dict[str, np.ndarray]]:
    """Put columns of arrays on the sorted union of their stamps, as ``align`` does.

    Args:
        by_column: ``{column: (stamps, values)}``.
        columns: The columns to return, in order; one missing from
            ``by_column`` is all NaN.

    Returns:
        ``(stamps, {column: values})``, NaN where a column has no sample.

    Example:
        >>> t = np.array(["2025-01-01T01", "2025-01-01T02"], dtype="datetime64[us]")
        >>> by = {"a": (t[1:], np.array([2.0])), "b": (t[:1], np.array([1.0]))}
        >>> stamps, out = align_series(by, ["a", "b", "c"])
        >>> out["a"].tolist(), out["b"].tolist(), out["c"].tolist()
        ([nan, 2.0], [1.0, nan], [nan, nan])
    """
    parts = [stamps for stamps, _ in by_column.values()]
    stamps = np.unique(np.concatenate(parts)) if parts else _NO_STAMPS
    aligned = {}
    for column in columns:
        out = np.full(len(stamps), np.nan)
        if column in by_column:
            when, values = by_column[column]
            out[np.searchsorted(stamps, when)] = values
        aligned[column] = out
    return stamps.astype("datetime64[us]"), aligned


def qudt_key(uri: str) -> str:
    """Return the QUDT key a unit URI ends in (its last path part).

    Example:
        >>> qudt_key("http://qudt.org/vocab/unit/KiloW-HR")
        'KiloW-HR'
    """
    return uri.rsplit("/", 1)[-1]


@contextmanager
def recording(
    backend: StorageBackend, study: str, metadata: Mapping[str, Any]
) -> Iterator[str]:
    """Start a run, yield its id, and finish it; fail it if the block raises.

    Args:
        backend: The store.
        study: The study the run belongs to; its variables must be declared.
        metadata: The run metadata.

    Yields:
        The run id, for :meth:`StorageBackend.record`.

    Example:
        >>> from flexorchestrator.backend import MemoryBackend
        >>> backend = MemoryBackend()
        >>> backend.define_study("s")
        >>> _ = backend.declare("s", "x", role="output", kind="scalar")
        >>> with recording(backend, "s", {}) as run_id:
        ...     backend.record(run_id, "x", 1.0)
        >>> backend.runs("s")[0].status
        'succeeded'
    """
    run_id = backend.start_run(study, metadata)
    try:
        yield run_id
    except BaseException as exc:
        backend.fail_run(run_id, exc)
        raise
    backend.finish_run(run_id)
