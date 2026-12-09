"""The bridge to flex-signal, which holds the orchestrator's tables of data.

Stored data goes in and comes out as a :class:`~flexsignal.SignalFrame`: its
values, per-sample quality flags, per-stream metadata (units, what the stamps
mark, ...) and provenance. polars and pandas tables are converted at the edges
(:func:`as_signal`, :func:`to_frame`), and :func:`window` cuts one to a time
range.

flex-signal also lines stored data up with a model's time steps
(:func:`flexsignal.handoff.to_grid`) and prepares it for a regressor
(:func:`flexsignal.handoff.fit_data`); a selector's data
(:func:`flexorchestrator.access.read`) is already the SignalFrame those take.
:func:`reraised` turns flex-signal's errors into the orchestrator's own.
"""

import math
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from typing import Any

import numpy as np
import pandas as pd
from flexsignal import SignalError, SignalFrame
from flexsignal.core.frame import FLAGS_SUFFIX
from flexsignal.core.meta import TimestampMark

from flexorchestrator import frames
from flexorchestrator.backend.base import to_utc
from flexorchestrator.errors import FlexOrchestratorError, StorageError

__all__ = [
    "FLAGS_SUFFIX",
    "as_signal",
    "reraised",
    "signal_frame",
    "to_frame",
    "window",
]


def signal_frame(
    frame: pd.DataFrame,
    units: Mapping[str, str | None],
    timestamp: TimestampMark,
) -> SignalFrame:
    """Return selected data as a SignalFrame, every stream with one ``timestamp``.

    Args:
        frame: Float columns on a tz-aware (UTC) index.
        units: ``{column: unit or None}``.
        timestamp: What the stamps mark, ``"end"`` or ``"start"``.
    """
    return SignalFrame.from_frame(
        frame,
        units={c: u for c, u in units.items() if u and c in frame.columns},
        timestamp=timestamp,
    )


def as_signal(
    df: Any,
    units: Mapping[str, str | None] | None = None,
    time_column: str | None = None,
) -> SignalFrame:
    """Return a table to store as a SignalFrame.

    Args:
        df: A SignalFrame, or a polars or pandas DataFrame of numeric columns
            (naive timestamps are taken as UTC).
        units: ``{column: unit}``; these replace the units a SignalFrame's
            streams carry.
        time_column: A DataFrame's datetime column (see
            :func:`~flexorchestrator.frames.to_columns`).

    Raises:
        StorageError: If the table can't be a SignalFrame, ``units`` names a
            column it doesn't have, or a column's name ends in ``__flags``
            (the suffix of a stored column's flags).
        TypeError: If ``time_column`` is given with a SignalFrame.
    """
    if isinstance(df, SignalFrame):
        if time_column is not None:
            raise TypeError("A SignalFrame has its time index; drop time_column=.")
        signal = df
    else:
        timestamps, columns = frames.to_columns(df, time_column)
        values = pd.DataFrame(
            {
                c: np.array([math.nan if v is None else v for v in vs], dtype="float64")
                for c, vs in columns.items()
            },
            index=pd.DatetimeIndex(timestamps),
        )
        with reraised(StorageError):
            signal = SignalFrame(values)
    reserved = [c for c in signal.columns if c.endswith(FLAGS_SUFFIX)]
    if reserved:
        raise StorageError(
            f"Column names can't end in {FLAGS_SUFFIX!r}, which marks a column's "
            f"stored flags: rename {reserved}."
        )
    units = dict(units or {})
    unknown = sorted(set(units) - set(signal.columns))
    if unknown:
        raise StorageError(f"units= names columns the table doesn't have: {unknown}.")
    if not units:
        return signal
    meta = {
        column: (
            item.model_copy(update={"units": units[column]})
            if column in units
            else item
        )
        for column, item in signal.meta.items()
    }
    return signal.evolve(meta=meta)


def window(signal: SignalFrame, start: Any = None, end: Any = None) -> SignalFrame:
    """Return the rows at or after ``start`` and at or before ``end`` (naive is UTC)."""
    if start is None and end is None:
        return signal
    keep = np.ones(len(signal), dtype=bool)
    if start is not None:
        keep &= signal.index >= pd.Timestamp(to_utc(start))
    if end is not None:
        keep &= signal.index <= pd.Timestamp(to_utc(end))
    return signal.evolve(values=signal.values[keep], flags=signal.flags[keep])


def to_frame(signal: SignalFrame, frame: frames.FrameKind) -> Any:
    """Return ``signal`` as ``frame``: itself, or its values as polars or pandas.

    polars gets a ``time`` column first, pandas a UTC index named ``time``;
    missing values are null (polars) or NaN (pandas).
    """
    if frames.check_frame(frame) == "signal":
        return signal
    if frame == "pandas":
        return signal.to_pandas()
    values = signal.values
    return frames.from_columns(
        list(signal.index.to_pydatetime()),
        {c: [None if math.isnan(v) else v for v in values[c]] for c in values},
        "polars",
    )


@contextmanager
def reraised(error: type[FlexOrchestratorError], prefix: str = "") -> Iterator[None]:
    """Raise flex-signal's errors as ``error``, the message after ``prefix``."""
    try:
        yield
    except SignalError as exc:
        raise error(f"{prefix}{exc}") from exc
