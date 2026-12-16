"""Validators for flex-pse specs (see :func:`flexorchestrator.specs.validate_spec`)."""

from flexcore.config.io import MIGRATIONS, load_spec
from flexcore.config.schema import SurrogateSpec
from flexcore.config.spec import SCHEMA_VERSION, FlowsheetSpec
from flexcore.exceptions import FlexConfigError
from pydantic import ValidationError

from flexorchestrator.errors import SpecError


def validate_model_spec(spec: dict) -> dict:
    """Check a flowsheet spec against flex-pse's schema, and normalise it.

    The check is of the spec alone. The files it references (tariffs, price
    and demand-response ``$source`` files) aren't opened here: the orchestrator
    reads them when it stores the spec, and refers to them by their stored
    names after that, so they needn't exist where this runs. flex-pse checks
    them when it builds the model from the spec's folder.

    Args:
        spec: A ``FlowsheetSpec`` as JSON.

    Returns:
        The validated spec as JSON, with defaults written out and any older
        schema migrated by flex-pse. Fields are written under their aliases
        (``{"$source": ...}``), the form flex-pse itself writes.

    Raises:
        SpecError: If flex-pse rejects it; the message names the bad field.
    """
    try:
        return _load(spec).model_dump(mode="json", by_alias=True)
    except FlexConfigError as exc:
        raise SpecError(f"Invalid flex-pse flowsheet spec: {exc}") from exc


def _load(spec: dict) -> FlowsheetSpec:
    """flex-pse's ``load_spec``, without the check that referenced files exist."""
    data = dict(spec)
    version = data.get("schema_version")
    while version != SCHEMA_VERSION and version in MIGRATIONS:
        data = MIGRATIONS[version](data)
        version = data.get("schema_version")
    if version != SCHEMA_VERSION:
        # A missing, malformed or too-new version: flex-pse's message says which.
        return load_spec(data)
    try:
        return FlowsheetSpec.model_validate(data)
    except ValidationError as exc:
        raise FlexConfigError(str(exc)) from exc


def validate_surrogate_spec(spec: dict) -> dict:
    """Check a surrogate spec against flex-pse's ``SurrogateSpec`` and normalise it.

    Args:
        spec: A ``SurrogateSpec`` as JSON.

    Returns:
        The validated spec as JSON, with defaults written out.

    Raises:
        SpecError: If it doesn't validate.
    """
    try:
        return SurrogateSpec.model_validate(spec).model_dump(mode="json", by_alias=True)
    except ValidationError as exc:
        raise SpecError(f"Invalid flex-pse surrogate spec: {exc}") from exc
