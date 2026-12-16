"""Turn ``model_inputs`` entries into build overrides.

Runs in the main process, which holds the store; the values it returns are
plain data a Ray worker builds with. Each entry's selector is loaded with the
fit selectors (``fitting.selectors.load``, as a SignalFrame with its stored
flags) over the window flex-signal's
:func:`~flexsignal.handoff.data_window` names, then
:func:`flexsignal.handoff.to_grid` lines it up with the model's time steps:

1. its UTC timestamps go to the entry's ``timezone`` and lose it, since the
   model's time steps are the facility's naive wall clock;
2. the data is shifted by ``data_years`` and ``offset`` onto the model's
   horizon;
3. it is resampled onto the model's time steps and its gaps filled;
4. or, with ``reduce``, the horizon's data becomes one number.

A model with several time blocks (a design study's horizons, or blocks that
each hold one) lines each path up with the nearest time block above it, and
sets a path under none in every one (:func:`flexsignal.handoff.targets`).
Each time block's scope is read over its own dates and gets its own
provenance record.
"""

import copy
import json
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

import pandas as pd
from flexsignal import SignalError
from flexsignal.handoff import data_window, grids_of, targets, to_grid, values_hash

from flexorchestrator.access import describe
from flexorchestrator.errors import FitError, ModelInputError
from flexorchestrator.fitting import selectors
from flexorchestrator.fitting.models import Selector, Window
from flexorchestrator.inputs.models import ALIGNMENT, ModelInput
from flexorchestrator.signals import reraised


@dataclass
class Resolved:
    """What a list of entries set.

    Attributes:
        values: ``{model path: value}``, for the build hook: a list with one
            number per time point (or one number, for ``reduce``), as
            ``{"value", "units"}`` when the data has a unit.
        provenance: Per entry (and, in a model with several time blocks, per
            scope): the entry as sent, what its selector resolved to, the
            window read, how many steps were filled, and the values' hash.
        requested: ``{model path: the path its entry named}``. They differ
            where a path under no time block is set in every scope.
    """

    values: dict[str, Any] = field(default_factory=dict)
    provenance: list[dict[str, Any]] = field(default_factory=list)
    requested: dict[str, str] = field(default_factory=dict)


def resolve(
    orch: Any,
    inputs: Sequence[ModelInput],
    grid: Any,
    swept: Sequence[ModelInput] = (),
    cache: dict | None = None,
) -> Resolved:
    """Resolve a task's entries against its model's time steps.

    Args:
        orch: The orchestrator, with the task's study selected.
        inputs: The study's (or one build's) entries.
        grid: What the ``time_grid`` hook gave: the model's time steps,
            ``{scope: time steps}`` for a model with several time blocks, or
            ``None`` for a model without a time axis, which takes only
            ``reduce`` entries.
        swept: Entries from a sweep or case; one replaces an ``inputs`` entry
            that sets the same path.
        cache: Selector data read so far, reused for an entry that reads the
            same data (a study passes one for all its tasks).

    Raises:
        ModelInputError: If an entry's data can't be read or lined up, or two
            entries of one list set the same path.
    """
    with reraised(ModelInputError):
        grids = grids_of(grid)
    base, swept_found = (
        _layer(orch, inputs, grids, cache),
        _layer(orch, swept, grids, cache),
    )
    values = {**base.values, **swept_found.values}
    kept = []
    for record in base.provenance:
        paths = [p for p in record["paths"] if p not in swept_found.values]
        if paths:
            kept.append({**record, "paths": paths})
    requested = {**base.requested, **swept_found.requested}
    return Resolved(values, kept + swept_found.provenance, requested)


def _layer(
    orch: Any,
    inputs: Sequence[ModelInput],
    grids: dict[str, pd.DatetimeIndex | None],
    cache: dict | None,
) -> Resolved:
    found = Resolved()
    for entry in inputs:
        values, records, requested = _entry(orch, entry, grids, cache)
        twice = sorted(set(values) & set(found.values))
        if twice:
            raise ModelInputError(
                f"Two model_inputs entries both set {twice}; each path takes one."
            )
        found.values.update(values)
        found.provenance.extend(records)
        found.requested.update(requested)
    return found


def _entry(
    orch: Any,
    entry: ModelInput,
    grids: dict[str, pd.DatetimeIndex | None],
    cache: dict | None,
) -> tuple[dict[str, Any], list[dict[str, Any]], dict[str, str]]:
    """Resolve one entry: its values, a record per scope, and what it named."""
    selector = Selector(**entry.model_dump(exclude=set(ALIGNMENT)))
    options = entry.grid_options()
    scopes = list(grids)
    loaded: dict[str, Any] = {}
    columns = _named_columns(entry)
    if columns is None:
        # The data names its columns: read it over the first time axis it has
        # data for (an entry for 2035 has none over 2030's dates).
        columns = _probe(orch, entry, selector, grids, cache, loaded)
    # The columns, renamed to paths, say which scopes the entry sets.
    plan: dict[str, list[tuple[str, str]]] = {}
    for column in columns:
        with reraised(ModelInputError, f"Model input {describe(entry)}: "):
            found_targets = targets(column, scopes)
        for scope, target in found_targets:
            plan.setdefault(scope, []).append((column, target))
    values: dict[str, Any] = {}
    records, requested = [], {}
    for scope, columns in plan.items():
        if scope not in loaded:
            loaded[scope] = _read(orch, entry, selector, grids[scope], cache)
        data = loaded[scope]
        lined = _to_grid(entry, data, grids[scope], options, [c for c, _ in columns])
        overrides = lined.to_overrides()
        found = {target: overrides[column] for column, target in columns}
        requested.update({target: column for column, target in columns})
        record = {
            "input": entry.model_dump(mode="json", exclude_defaults=True),
            "resolved": _plain(data.provenance),
            "paths": list(found),
        }
        if scope:
            record["scope"] = scope
        record["window"] = lined.window
        record["timestamp"] = entry.timestamp
        record["timezone"] = entry.timezone
        record["filled"] = {
            target: lined.filled[column]
            for column, target in columns
            if column in lined.filled
        }
        record["data_hash"] = values_hash(found)
        values.update(found)
        records.append(record)
    return values, records, requested


def _to_grid(
    entry: ModelInput,
    data: selectors.Selected,
    grid: pd.DatetimeIndex | None,
    options: Any,
    columns: list[str],
) -> Any:
    """Line an entry's columns up with one time axis (flex-signal's ``to_grid``)."""
    try:
        return to_grid(data.signal, grid, options, columns=columns)
    except SignalError as exc:
        column = f" ({exc.field!r})" if exc.field else ""
        raise ModelInputError(
            f"Model input {describe(entry)}{column}: {exc.message}"
        ) from exc


def _named_columns(entry: ModelInput) -> list[str] | None:
    """The paths an entry sets, when it names its columns; ``None`` otherwise."""
    if entry.columns is None or "*" in entry.rename:
        return None
    return [entry.rename.get(column, column) for column in entry.columns]


def _probe(
    orch: Any,
    entry: ModelInput,
    selector: Selector,
    grids: dict[str, pd.DatetimeIndex | None],
    cache: dict | None,
    loaded: dict[str, Any],
) -> list[str]:
    """Read the entry over each time axis until one has data; its columns."""
    error = None
    for scope, grid in grids.items():
        try:
            loaded[scope] = _read(orch, entry, selector, grid, cache)
        except ModelInputError as exc:
            error = error or exc
            continue
        return list(loaded[scope].signal.columns)
    raise error


def _read(
    orch: Any,
    entry: ModelInput,
    selector: Selector,
    grid: pd.DatetimeIndex | None,
    cache: dict | None,
) -> selectors.Selected:
    """Load an entry's data for one time axis: the window ``to_grid`` reads."""
    if grid is None and entry.reduce is None:
        raise ModelInputError(
            f"Model input {describe(entry)} gives a series, but the model has "
            "no time axis (its time_grid hook returned None); set reduce."
        )
    with reraised(ModelInputError, f"Model input {describe(entry)}: "):
        bounds = data_window(grid, entry.grid_options())
    window = None
    if bounds is not None:
        window = Window(start=bounds[0].to_pydatetime(), end=bounds[1].to_pydatetime())
    return _load(orch, selector, window, cache)


def _load(
    orch: Any, selector: Selector, window: Window | None, cache: dict | None
) -> Any:
    key = (
        orch.study,
        json.dumps(selector.model_dump(mode="json"), sort_keys=True),
        window and (window.start, window.end),
    )
    if cache is not None and key in cache:
        return copy.deepcopy(cache[key])
    try:
        found = selectors.load(orch, selector, window)
    except FitError as exc:
        raise ModelInputError(f"Model input: {exc}") from exc
    if cache is not None:
        cache[key] = copy.deepcopy(found)
    return found


def _plain(value: Any) -> Any:
    return json.loads(json.dumps(value, default=str))
