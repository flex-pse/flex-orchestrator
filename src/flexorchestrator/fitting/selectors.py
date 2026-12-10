"""Load fit data from what a :class:`~flexorchestrator.fitting.Selector` names.

A thin layer over :func:`flexorchestrator.access.read`, which
:meth:`~flexorchestrator.Orchestrator.get_data` uses too: it marks every
stream with the selector's ``timestamp``, refuses data with no rows, and
raises :class:`~flexorchestrator.errors.FitError`.
"""

from typing import Any

from flexorchestrator import access
from flexorchestrator.access import Selected
from flexorchestrator.errors import FitError, StorageError, TagNotFoundError
from flexorchestrator.fitting.models import Selector, Window

__all__ = ["Selected", "load"]


def load(orch: Any, selector: Selector, window: Window | None = None) -> Selected:
    """Load one selector's data from the orchestrator's store.

    Args:
        orch: The orchestrator; its selected study is the default for
            ``dataset`` and the only one for ``result``.
        selector: What to load.
        window: The fit's window, intersected with the selector's own.

    Raises:
        FitError: If the source doesn't exist or matches nothing, a unit
            doesn't convert, or a ``rename`` doesn't fit the columns.
    """
    try:
        found = access.read(orch, selector, window)
    except (TagNotFoundError, StorageError) as exc:
        raise FitError(f"Selector {access.describe(selector)}: {exc}") from exc
    if not len(found.signal):
        start, end = access.bounds(selector, window)
        raise FitError(
            f"Selector {access.describe(selector)} matched no rows"
            + (f" between {start} and {end}" if start or end else "")
            + "."
        )
    return found
