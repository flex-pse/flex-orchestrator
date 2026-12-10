"""The Acquirium backend: the storage contract on Acquirium's study API.

This is the only module that talks to Acquirium. It takes a
connected client, so how the client was started (a local server, a Postgres
one, or a remote server) doesn't matter here.

Acquirium allows one active run per ``Study`` object, so each run gets its own
``Study`` handle, kept until the run ends. Declarations and reads go through
one cached handle per study. Units are declared as QUDT URIs, so Acquirium
doesn't look the unit text up again for every stream it registers.
"""

from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

import polars as pl
import requests
from acquirium.ExperimentValues import artifact_entry, recording_entries
from rdflib import URIRef

from flexorchestrator.backend.base import (
    OVERLAPS,
    STREAM_FIELDS,
    FileValue,
    Overlap,
    Record,
    Role,
    Row,
    Run,
    RunStatus,
    Series,
    Variable,
    VariableKind,
    checked_series,
    is_series,
    polars_series,
    qudt_key,
    series_to_rows,
    to_rows,
    to_utc,
)
from flexorchestrator.backend.streams import overlap_error
from flexorchestrator.errors import StorageError

QUDT_UNIT = "http://qudt.org/vocab/unit/"
BATCH_SAMPLES = 250_000
"""int: The most timeseries samples
:meth:`~flexorchestrator.backend.AcquiriumBackend.record_many` sends in one
request (a single variable with more goes alone)."""
SOURCE_UNIT = "urn:flexorch:sourceUnit"
"""str: The predicate a stream's ``source_unit`` is written with, on its reference."""
_EPOCH = datetime.min.replace(tzinfo=UTC)


class AcquiriumBackend:
    """Stores studies, variables and runs in Acquirium.

    Args:
        acquirium: A connected Acquirium client, e.g. from
            ``acquirium.init(data_dir=...)``.

    Attributes:
        acquirium: The client.
        resolve_unit: Acquirium's QUDT lookup, so the exporter verifies every
            unit key against the store's own vocabulary.

    Example:
        >>> import acquirium as aq  # doctest: +SKIP
        >>> backend = AcquiriumBackend(aq.init(data_dir=".flexorch"))  # doctest: +SKIP
    """

    def __init__(self, acquirium: Any) -> None:
        """Wrap a connected Acquirium client."""
        self.acquirium = acquirium
        self.resolve_unit: Callable[[str], Mapping[str, Any]] = (
            acquirium.client.resolve_unit
        )
        self._studies: dict[str, Any] = {}
        self._active: dict[str, Any] = {}

    def define_study(self, name: str) -> None:
        """Create the study if it doesn't exist."""
        self._studies[name] = _call(self.acquirium.study.define, name)

    def has_study(self, name: str) -> bool:
        """Return whether the study exists."""
        if name in self._studies:
            return True
        try:
            self._studies[name] = self.acquirium.study.get(name)
        except requests.HTTPError as exc:
            if exc.response is not None and exc.response.status_code == 404:
                return False
            raise StorageError(f"Acquirium: {exc}") from exc
        except (requests.RequestException, ValueError, RuntimeError) as exc:
            raise StorageError(f"Acquirium: {exc}") from exc
        return True

    def studies(self) -> list[str]:
        """Return the names of every study, sorted."""
        items = _call(self.acquirium.client.list_experiment_studies)
        return sorted(item["name"] for item in items)

    def variable(self, study: str, label: str) -> Variable | None:
        """Return the declaration of ``label``, or ``None``."""
        found = self._study(study).variables.get(label)
        return None if found is None else _variable(found)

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
            StorageError: If ``label`` is declared differently, or Acquirium
                can't resolve ``unit``.
        """
        builder = getattr(self._study(study), role)(label)
        metadata = {k: v for k, v in (metadata or {}).items() if v is not None}
        if kind in ("json", "table", "file"):
            if unit is not None:
                raise StorageError(f"A {kind} variable ({label!r}) can't have a unit.")
            declared = _call(getattr(builder, kind), **metadata)
        else:
            declared = _call(getattr(builder, kind), unit=_unit_uri(unit), **metadata)
        return _variable(declared)

    def start_run(self, study: str, metadata: Mapping[str, Any]) -> str:
        """Start a run and return its id."""
        handle = _call(self.acquirium.study.get, study)
        run = _call(handle.start, dict(metadata))
        self._active[run.run_id] = run
        return run.run_id

    def record(self, run_id: str, label: str, value: Any) -> None:
        """Record a value in a running run.

        Raises:
            StorageError: If the run isn't running here, ``label`` isn't
                declared, or Acquirium rejects the value.
        """
        run = self._running(run_id)
        variable = run.study.variables.get(label)
        if variable is None:
            raise StorageError(f"Variable {label!r} isn't declared.")
        if variable.kind == "table" and not isinstance(value, pl.DataFrame):
            raise StorageError(f"Table {label!r} records a polars DataFrame.")
        if variable.kind == "file":
            if not isinstance(value, FileValue):
                raise StorageError(f"File {label!r} records a FileValue.")
            # Bytes go straight to the server; no local file is involved.
            _call(
                run.study.client.attach_experiment_bytes,
                run_id,
                variable.variable_id,
                value.data,
                filename=value.name,
            )
            return
        _call(variable.record, value)

    def record_many(self, run_id: str, values: Mapping[str, Any]) -> None:
        """Record several values in a running run, in as few requests as it can.

        Each request is a graph update on the server, whose cost grows with
        the store, so one request per value made a wide dataset slow. Values
        are sent together, a request at a time of up to
        :data:`~flexorchestrator.backend.acquirium.BATCH_SAMPLES` samples; one
        variable's samples are never split.

        Raises:
            StorageError: If the run isn't running here, a label isn't
                declared, a value has the wrong type (all checked before
                anything is sent), or Acquirium rejects the batch.
        """
        run = self._running(run_id)
        entries = []
        for label, value in values.items():
            variable = run.study.variables.get(label)
            if variable is None:
                raise StorageError(f"Variable {label!r} isn't declared.")
            if variable.kind == "table" and not isinstance(value, pl.DataFrame):
                raise StorageError(f"Table {label!r} records a polars DataFrame.")
            if variable.kind == "timeseries" and is_series(value):
                value = series_to_rows(checked_series(label, value))
            if variable.kind == "file":
                if not isinstance(value, FileValue):
                    raise StorageError(f"File {label!r} records a FileValue.")
                entries.append(
                    artifact_entry(
                        variable.variable_id, value.data, filename=value.name
                    )
                )
                continue
            entries.extend(_call(recording_entries, variable, value))
        for batch in _batches(entries):
            _call(run.study.client.record_experiment_batch, run_id, batch)

    def extend_run(
        self,
        run_id: str,
        values: Mapping[str, Any],
        *,
        drop: Mapping[str, Sequence[datetime]] | None = None,
    ) -> None:
        """Refuse: an Acquirium run can't be written after it finished.

        Raises:
            StorageError: Always; re-store the dataset with ``replace=True``.
        """
        raise StorageError(
            "Acquirium can't add to a finished run, so a dataset there can't be "
            "appended to; store it again with replace=True, or use the files or "
            "Postgres backend."
        )

    def finish_run(self, run_id: str) -> None:
        """Mark a running run ``succeeded``."""
        _call(self._running(run_id).finish)
        del self._active[run_id]

    def fail_run(self, run_id: str, error: BaseException) -> None:
        """Mark a running run ``failed``."""
        _call(self._running(run_id).fail, error)
        del self._active[run_id]

    def runs(
        self,
        study: str,
        *,
        status: RunStatus | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> list[Run]:
        """Return the study's runs, oldest first."""
        # metadata= is an exact-match filter in SQL; **attrs would need the graph.
        selected = self._study(study).experiments.where(
            status=status, metadata=dict(metadata) if metadata else None
        )
        found = [
            Run(r.run_id, r.status, dict(r.metadata), r.started_at, r.error)
            for r in _call(selected.all)
        ]
        # A run without a start time (not expected from Acquirium) sorts last.
        return sorted(
            found, key=lambda run: (run.started_at is None, run.started_at or _EPOCH)
        )

    def variables(self, study: str) -> list[Variable]:
        """Return every variable declared in the study."""
        # A fresh handle loads every declaration, including ones made elsewhere.
        handle = _call(self.acquirium.study.get, study)
        self._studies[study] = handle
        return [_variable(v) for v in handle.variables.all()]

    def delete_runs(self, study: str, run_ids: Sequence[str]) -> None:
        """Delete finished runs and everything they recorded."""
        if not run_ids:
            return
        handle = self._study(study)
        found = {r.run_id for r in _call(handle.experiments.all)}
        missing = [run_id for run_id in run_ids if run_id not in found]
        if missing:
            raise StorageError(f"Study {study!r} has no run {missing[0]!r}.")
        _call(handle.client.delete_experiments, list(dict.fromkeys(run_ids)))

    def delete_study(self, name: str) -> None:
        """Delete a study, its declarations and every run."""
        _call(self._study(name).delete)
        del self._studies[name]

    def records(
        self, study: str, run_id: str, labels: Sequence[str] | None = None
    ) -> list[Record]:
        """Return what a run recorded, in the order it was recorded."""
        handle = self._study(study)
        try:
            run = handle.experiments.get(run_id)
        except (KeyError, requests.HTTPError) as exc:
            raise StorageError(f"Study {study!r} has no run {run_id!r}.") from exc
        found = []
        for observation in _call(run.observations().all):
            variable = observation.variable
            if labels is not None and variable.label not in labels:
                continue
            if variable.kind == "timeseries":
                frame = _call(handle.client.timeseries_df, observation.stream_uri)
                rows = series_to_rows(polars_series(frame["ts"], frame["value"]))
                found.append(Record(variable.label, "timeseries", rows=rows))
            elif variable.kind == "table":
                frame = _call(observation.dataframe)
                found.append(Record(variable.label, "table", frame))
            elif variable.kind == "file":
                data = _call(observation.read_bytes)
                found.append(
                    Record(
                        variable.label, "file", FileValue(observation.filename, data)
                    )
                )
            else:
                found.append(Record(variable.label, variable.kind, observation.value))
        return found

    def series(
        self, study: str, run_id: str, labels: Sequence[str]
    ) -> dict[str, Series]:
        """Return a run's timeseries ``labels`` as arrays (see ``Series``).

        Each stream is fetched as a polars frame and kept as arrays.
        """
        handle = self._study(study)
        try:
            run = handle.experiments.get(run_id)
        except (KeyError, requests.HTTPError) as exc:
            raise StorageError(f"Study {study!r} has no run {run_id!r}.") from exc
        wanted, found = set(labels), {}
        for observation in _call(run.observations().all):
            variable = observation.variable
            if variable.label in wanted and variable.kind == "timeseries":
                frame = _call(handle.client.timeseries_df, observation.stream_uri)
                found[variable.label] = polars_series(frame["ts"], frame["value"])
        return found

    # The general store: streams outside the experiment ledger.

    def stream_ref(self, source_id: str, stream_name: str) -> str:
        """Return the reference URI of ``source_id``'s stream ``stream_name``.

        Acquirium derives it from the two names, so this doesn't check that the
        stream exists; :meth:`stream_info` gives a missing stream no name.
        """
        return str(self.acquirium.reference_uri(source_id, stream_name))

    def register_streams(
        self, source_id: str, streams: Sequence[Mapping[str, Any]]
    ) -> dict[str, str]:
        """Register streams with Acquirium's ``register_streams``.

        ``unit`` goes as a QUDT URI, so Acquirium doesn't match the text again;
        ``source_unit`` is written on each stream's reference node (not its
        property, which other streams may share). A stream without a
        ``property_uri`` gets a disconnected point carrying its label; one
        registered again with a ``property_uri`` is connected to it.

        Raises:
            StorageError: If Acquirium refuses a stream: a unit that doesn't
                convert to its property's, say.
        """
        items = []
        for stream in streams:
            item = {
                "source_id": source_id,
                "stream_name": stream["stream_name"],
                "unit": _unit_uri(stream.get("unit")),
                "value_kind": "numeric",
            }
            # Without a label Acquirium keeps the one it has, or names a new
            # point after the stream.
            if stream.get("label"):
                item["label"] = stream["label"]
            if stream.get("property_uri"):
                item["property_uri"] = stream["property_uri"]
            if stream.get("source_unit"):
                item["properties"] = {URIRef(SOURCE_UNIT): stream["source_unit"]}
            items.append(item)
        _call(self.acquirium.register_streams, items)
        return {
            item["stream_name"]: self.stream_ref(source_id, item["stream_name"])
            for item in items
        }

    def write_stream_rows(
        self,
        source_id: str,
        rows: Mapping[str, Sequence[Row]],
        *,
        replace: bool = False,
        overlap: Overlap = "keep",
    ) -> dict[str, int]:
        """Insert samples: one batch, or stream by stream to ``replace`` them.

        Acquirium's batch insert replaces a stored stamp, so ``"keep"`` and
        ``"error"`` first read each stream's stored stamps in the new samples'
        time range.
        """
        if overlap not in OVERLAPS:
            raise ValueError(f"overlap must be one of {OVERLAPS}, not {overlap!r}.")
        plain = {
            name: dict((to_utc(when), float(value)) for when, value in samples)
            for name, samples in rows.items()
        }
        if replace:
            for name, samples in plain.items():
                _call(
                    self.acquirium.insert_timeseries,
                    source_id,
                    name,
                    list(samples.items()),
                    replace=True,
                )
            return {name: len(samples) for name, samples in plain.items()}
        if overlap != "replace":
            held = {
                name: {
                    t
                    for t, _ in self.stream_rows(
                        self.stream_ref(source_id, name), min(samples), max(samples)
                    )
                }
                for name, samples in plain.items()
                if samples
            }
            shared = sorted(
                t for name, ts in held.items() for t in ts & set(plain[name])
            )
            if shared and overlap == "error":
                raise overlap_error(source_id, len(shared), shared[0], shared[-1])
            plain = {
                name: {t: v for t, v in samples.items() if t not in held.get(name, ())}
                for name, samples in plain.items()
            }
        batch = {
            name: list(samples.items()) for name, samples in plain.items() if samples
        }
        if batch:
            _call(self.acquirium.insert_timeseries_batch, source_id, batch)
        return {name: len(samples) for name, samples in plain.items()}

    def stream_end(self, ref: str) -> datetime | None:
        """Return the time of a stream's newest sample, or ``None``."""
        rows = self.stream_rows(ref)
        return rows[-1][0] if rows else None

    def drop_stream_rows(self, ref: str, before: datetime) -> int:
        """Refuse: Acquirium's client can't delete part of a stream.

        Raises:
            StorageError: Always.
        """
        raise StorageError(
            "Acquirium can't delete part of a stream; use the files or Postgres "
            "backend to drop old samples."
        )

    def stream_rows(self, ref: str, start: Any = None, end: Any = None) -> list[Row]:
        """Return a stream's samples, oldest first, as UTC ``(time, value)`` rows.

        Read through Acquirium's query API, so the values are in the unit
        :meth:`stream_info` reports (Acquirium converts a stream stored in
        another unit than its property's).

        Args:
            ref: The stream's reference URI.
            start: Only samples at or after this datetime.
            end: Only samples at or before this datetime.
        """
        frame = _call(
            self.acquirium.query().measurement(stream=ref).dataframe,
            "narrow",
            start=None if start is None else to_utc(start),
            end=None if end is None else to_utc(end),
        )
        if frame.is_empty():
            return []
        return to_rows(frame["time"].to_list(), frame["value_numeric"].to_list())

    def sparql_select(self, query: str) -> dict[str, Any]:
        """Run a read-only SPARQL query; return ``{"columns", "rows"}``.

        Only for the ``sparql`` selector, whose query the user writes; the
        other stream lookups go through Acquirium's query API.
        """
        result = _call(self.acquirium.client.sparql_query, query)
        return {"columns": list(result["columns"]), "rows": list(result["rows"])}

    def stream_info(self, refs: Sequence[str]) -> dict[str, dict[str, Any]]:
        """Return each stream's source, name, label, property and units.

        The label and ``unit`` are its property's: ``unit`` is a QUDT key, the
        one :meth:`stream_rows` gives values in, or ``None``. ``source_unit``
        is the unit it was registered with by :meth:`register_streams`. A
        stream Acquirium doesn't have gets ``None`` for every field.
        """
        info = {ref: dict.fromkeys(STREAM_FIELDS) for ref in refs}
        if not refs:
            return info
        for row in self._measurements(stream=list(info)):
            found = info.get(row["stream_uri"])
            if found is None:  # a stream of a matched property that wasn't asked for
                continue
            for field, key in (
                ("source_id", "source_id"),
                ("stream_name", "stream_name"),
                ("label", "property_label"),
                ("property_uri", "property_uri"),
            ):
                found[field] = found[field] or row.get(key)
            if row["unit"] and not found["unit"]:
                found["unit"] = qudt_key(row["unit"])
        for ref, unit in self._source_units(list(info)).items():
            info[ref]["source_unit"] = unit
        return info

    def stream_refs(self, source_id: str) -> list[str]:
        """Return the reference URIs of every stream of ``source_id``, by name."""
        rows = [r for r in self._measurements() if r.get("source_id") == source_id]
        named = {r["stream_uri"]: r["stream_name"] or "" for r in rows}
        return sorted(named, key=lambda ref: (named[ref], ref))

    def find_streams(self, text: str) -> list[dict[str, Any]]:
        """Find the streams whose property's label matches ``text``.

        A label equal to ``text`` (ignoring case) wins; failing that, every
        label containing all of its words. With no label match, ``text`` is
        resolved to a property with Acquirium's ``resolve`` and that property's
        streams are returned.

        Returns:
            ``[{"ref", "label", "property_uri"}]``, sorted by label.
        """
        rows = [
            {
                "ref": row["stream_uri"],
                "label": row["property_label"],
                "property_uri": row["property_uri"],
            }
            for row in self._measurements()
            if row["property_label"]
        ]
        wanted = text.strip().lower()
        exact = [r for r in rows if r["label"].strip().lower() == wanted]
        words = wanted.split()
        matched = exact or [
            r for r in rows if words and all(w in r["label"].lower() for w in words)
        ]
        if not matched:
            concept = _call(self.acquirium.client.resolve, text)
            if concept is not None:
                matched = [
                    {"ref": row["stream_uri"], "label": text, "property_uri": concept}
                    for row in self._measurements(uri=concept)
                ]
        return sorted(matched, key=lambda r: (r["label"], r["ref"]))

    def _source_units(self, refs: Sequence[str]) -> dict[str, str]:
        """The ``source_unit`` written on each stream's reference node, if any."""
        if not refs:
            return {}
        values = " ".join(f"<{ref}>" for ref in refs)
        found = self.sparql_select(
            f"SELECT ?ref ?unit WHERE {{ VALUES ?ref {{ {values} }} "
            f"?ref <{SOURCE_UNIT}> ?unit }}"
        )
        return {ref: unit for ref, unit in found["rows"]}

    def _measurements(self, **match: Any) -> list[dict[str, Any]]:
        """Acquirium's measurement properties matching ``match``, one row per stream.

        Each row has ``stream_uri``, ``stream_name``, ``property_uri``,
        ``property_label`` and ``unit`` (a URI). Reading this doesn't fetch
        stream statistics.
        """
        data = _call(self.acquirium.query().measurement(**match).data)
        return _call(data.metadata, include_stream_uris=True).to_dicts()

    def _study(self, name: str) -> Any:
        if name not in self._studies:
            self._studies[name] = _call(self.acquirium.study.get, name)
        return self._studies[name]

    def _running(self, run_id: str) -> Any:
        try:
            return self._active[run_id]
        except KeyError:
            raise StorageError(
                f"Run {run_id!r} isn't running in this session."
            ) from None


def _unit_uri(unit: str | None) -> str | None:
    # A QUDT URI passes through Acquirium's unit resolution; a bare key would be
    # looked up again for every stream it registers.
    if unit is None or "://" in unit:
        return unit
    return f"{QUDT_UNIT}{unit}"


_DECLARATION_FIELDS = (
    "quantity_kind",
    "source_path",
    "description",
    "source_unit",
    "media_type",
    "codec",
)
"""tuple[str, ...]: Metadata keys Acquirium keeps as declaration fields, not
in ``metadata``; they're put back, so a variable reads as it was declared."""


def _variable(declared: Any) -> Variable:
    metadata = dict(declared.metadata)
    for name in _DECLARATION_FIELDS:
        value = getattr(declared, name, None)
        if value is not None:
            metadata.setdefault(name, value)
    unit = declared.unit
    if unit is not None and unit.startswith(QUDT_UNIT):
        unit = unit[len(QUDT_UNIT) :]
    metadata.pop("observed", None)
    return Variable(declared.label, declared.role, declared.kind, unit, metadata)


def _batches(entries: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
    """Group recording entries into requests of up to ``BATCH_SAMPLES`` samples."""
    batches: list[list[dict[str, Any]]] = []
    size = 0
    for entry in entries:
        samples = len(entry.get("samples") or ()) or 1
        if batches and size + samples <= BATCH_SAMPLES:
            batches[-1].append(entry)
            size += samples
        else:
            batches.append([entry])
            size = samples
    return batches


def _call(fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    """Call into Acquirium, turning its HTTP and value errors into StorageError."""
    try:
        return fn(*args, **kwargs)
    except requests.HTTPError as exc:
        detail = exc.response.text if exc.response is not None else str(exc)
        raise StorageError(f"Acquirium: {detail}") from exc
    except (requests.RequestException, ValueError, RuntimeError) as exc:
        raise StorageError(f"Acquirium: {exc}") from exc
