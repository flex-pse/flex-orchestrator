"""Prepare selected data for a regressor, with flex-signal's ``fit_data``.

X and y must share one index, and time-series regressors need it regular and
gap-free. A fitted surrogate reads that index as flex-pse reads its time
steps: each row is the period that starts at its label (an ARIMA surrogate's
``history`` is dated so). :func:`flexsignal.handoff.fit_data` does this: it
labels each selector's samples by the start of the period they describe (its
``timestamp``), joins them, keeps the rows in ``prep``'s ``[start, end)``, and
deals with gaps. Every step is recorded with the fit, as is a sha256 of the
prepared data: the same data gives the same hash on every run.
"""

from dataclasses import dataclass, field
from typing import Any

import pandas as pd
from flexsignal.handoff import FitData, FitPrep, data_hash, fit_data
from flexsignal.handoff import split_holdout as _split_holdout

from flexorchestrator.errors import FitError
from flexorchestrator.fitting.models import Window
from flexorchestrator.fitting.selectors import Selected
from flexorchestrator.signals import reraised

__all__ = ["Prepared", "data_hash", "prepare", "read_window", "split_holdout"]


@dataclass
class Prepared(FitData):
    """Data ready to fit: flex-signal's ``FitData``, and where it came from.

    Attributes:
        provenance: Each selector's provenance, ``{"X": [...], "y": [...]}``.
    """

    provenance: dict[str, list[dict[str, Any]]] = field(default_factory=dict)


def read_window(prep: FitPrep) -> Window | None:
    """The samples to read for ``prep``: those stamped in ``[start, end]``.

    ``prep`` keeps the rows *labelled* in ``[start, end)``. An end-stamped
    sample is labelled a period before its stamp, so the last row's sample is
    stamped ``end`` itself; one stamped ``start`` labels a row before
    ``start``, which ``fit_data`` drops.
    """
    if prep.start is None and prep.end is None:
        return None
    return Window(start=prep.start, end=prep.end)


def prepare(xs: list[Selected], ys: list[Selected], prep: FitPrep) -> Prepared:
    """Join the selectors' data and prepare it as ``prep`` says.

    Raises:
        FitError: If two selectors give the same column, ``y`` isn't one
            column, there are too many rows, or gaps remain that ``prep``
            doesn't allow (see :func:`flexsignal.handoff.fit_data`).
    """
    with reraised(FitError):
        found = fit_data(
            [p.signal for p in xs],
            [p.signal for p in ys],
            prep,
        )
    return Prepared(
        **vars(found),
        provenance={"X": [p.provenance for p in xs], "y": [p.provenance for p in ys]},
    )


def split_holdout(
    X: pd.DataFrame, y: pd.DataFrame, holdout: str
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Split off the last ``holdout`` (a pandas offset) as test rows.

    Returns:
        ``(X_train, y_train, X_test, y_test)``.

    Raises:
        FitError: If the offset doesn't parse, or either side would be empty.
    """
    with reraised(FitError):
        return _split_holdout(X, y, holdout)
