"""The flex-pse regression hooks for ``fit_surrogate``.

:func:`get_regressor` resolves a ``SurrogateType`` name to flex-pse's
regressor class (``multilinear``: ``LinearRegressor``, ``constant_intensity``:
``ConstantIntensityRegressor``). Neither regressor has ``predict``, so
:func:`predict_surrogate` evaluates their surrogate specs for holdout metrics
and fitted series.
"""

from importlib.metadata import PackageNotFoundError, version
from typing import Any

import pandas as pd
from flexparameterize.regression import get_regressor as _get_regressor

from flexorchestrator.errors import FitError


def get_regressor(name: str) -> type:
    """Return the flex-pse regressor class for a ``SurrogateType`` name.

    Args:
        name: A flex-pse ``SurrogateType``, e.g. ``"multilinear"``.

    Returns:
        The regressor class.

    Raises:
        NotImplementedError: If the installed flex-pse reserves the type but
            doesn't fit it yet; the message names the installed version.
        FitError: If ``name`` isn't a surrogate type.

    Example:
        >>> get_regressor("multilinear").__name__  # doctest: +SKIP
        'LinearRegressor'
    """
    try:
        return _get_regressor(name)
    except NotImplementedError as exc:
        raise NotImplementedError(
            f"{exc} (installed flex-pse {_flexpse_version()})"
        ) from None
    except Exception as exc:
        raise FitError(str(exc)) from exc


def predict_surrogate(spec: dict[str, Any], X: pd.DataFrame) -> list[float]:
    """Evaluate a ``multilinear`` or ``constant_intensity`` surrogate spec on ``X``.

    ``multilinear`` is its ``intercept`` plus each term's parameter times the
    term, a ``*``-separated product of input columns; ``constant_intensity`` is
    its ``energy_intensity`` times the one input. Values are in the units the
    spec was fitted in, which are ``X``'s.

    Args:
        spec: The surrogate spec as JSON, schema 0.2.0: ``surrogate_type``,
            ``config`` (a ``multilinear`` spec's ``terms``) and ``parameters``
            (``{name: {"value": ..., "fixed": ...}}``).
        X: The inputs, a column per input variable.

    Returns:
        One predicted value per row of ``X``.

    Raises:
        FitError: For another surrogate type, a term ``X`` doesn't have or the
            spec has no parameter for, or a ``constant_intensity`` spec without
            ``energy_intensity`` and exactly one input column.
    """
    kind = spec.get("surrogate_type")
    values = {
        name: float(parameter["value"])
        for name, parameter in spec.get("parameters", {}).items()
    }
    if kind == "constant_intensity":
        if "energy_intensity" not in values or X.shape[1] != 1:
            raise FitError(
                "A constant_intensity fit has an energy_intensity and one input "
                "column."
            )
        return [float(v) * values["energy_intensity"] for v in X.iloc[:, 0]]
    if kind != "multilinear":
        raise FitError(
            f"Can't evaluate a {kind!r} surrogate; only multilinear and "
            "constant_intensity are evaluated here."
        )
    total = pd.Series(values.get("intercept", 0.0), index=X.index)
    for term in spec.get("config", {}).get("terms", []):
        if term not in values:
            raise FitError(f"The surrogate's term {term!r} has no parameter.")
        coefficient = values[term]
        product = pd.Series(1.0, index=X.index)
        for factor in term.split("*"):
            if factor not in X.columns:
                raise FitError(
                    f"The surrogate's term {term!r} needs column {factor!r}."
                )
            product = product * X[factor]
        total = total + coefficient * product
    return [float(v) for v in total]


def _flexpse_version() -> str:
    try:
        return version("flex-pse")
    except PackageNotFoundError:  # pragma: no cover - flex-pse is installed here
        return "unknown"
