"""A general store held by the memory and files backends.

It follows the :class:`~flexorchestrator.backend.base.StreamStore` contract
the way Acquirium's general store does, so the same tests run on all three:
streams named by ``source_id`` and ``stream_name``, each with a label, an
optional property, a QUDT ``unit`` and a ``source_unit``, and numeric samples.
It has no plant graph, so no SPARQL, and finding a stream matches labels only.

With a folder (the files backend), every change is on disk when the call
returns::

    streams/
      streams.json        # every stream: its ref and fields
      <hash>.parquet      # one stream's samples, (time, value)
"""

import hashlib
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote

import polars as pl

from flexorchestrator.backend.base import (
    OVERLAPS,
    STREAM_FIELDS,
    Overlap,
    Row,
    to_utc,
)
from flexorchestrator.errors import StorageError

PREFIX = "urn:flexorch:stream:"
"""str: How a local stream's reference URI starts."""
_SAMPLES = {"time": pl.Datetime("us", "UTC"), "value": pl.Float64}


class LocalStreams:
    """Streams and their samples, in memory or in a folder.

    Args:
        path: The folder to keep them in; in memory only if ``None``.
        write_json: Writes a JSON file safely (the files backend's).
        atomic: Writes any file safely, ``atomic(target, write)``.
        load_json: Reads a JSON file.
    """

    def __init__(
        self,
        path: Path | None = None,
        *,
        write_json: Callable[[Path, Any], None] | None = None,
        atomic: Callable[[Path, Callable[[Path], Any]], None] | None = None,
        load_json: Callable[[Path], dict[str, Any]] | None = None,
    ) -> None:
        """Open the store, reading the folder if there is one."""
        self._path = path
        self._write_json, self._atomic = write_json, atomic
        self._streams: dict[str, dict[str, Any]] = {}
        self._rows: dict[str, dict[datetime, float]] = {}
        if path is not None and (path / "streams.json").exists():
            for item in load_json(path / "streams.json")["streams"]:
                ref = item.pop("ref")
                self._streams[ref] = item
                samples = path / f"{_digest(ref)}.parquet"
                frame = pl.read_parquet(samples) if samples.exists() else None
                self._rows[ref] = (
                    {}
                    if frame is None
                    else {
                        t.astimezone(UTC): v
                        for t, v in zip(frame["time"], frame["value"], strict=True)
                    }
                )

    def stream_ref(self, source_id: str, stream_name: str) -> str:
        """Return ``urn:flexorch:stream:<source_id>/<stream_name>`` (each quoted)."""
        return local_ref(source_id, stream_name)

    def register_streams(
        self, source_id: str, streams: Sequence[Mapping[str, Any]]
    ) -> dict[str, str]:
        """Declare streams (see ``StreamStore.register_streams``).

        Raises:
            StorageError: If a stream with samples is registered again with
                another unit: its samples are in the unit it has.
        """
        found: dict[str, dict[str, Any]] = {}
        for item in streams:
            name = item["stream_name"]
            ref = self.stream_ref(source_id, name)
            before = self._streams.get(ref)
            unit = (item.get("unit"), item.get("source_unit"))
            if before and self._rows.get(ref) and unit != _units(before):
                raise StorageError(
                    f"Stream {name!r} of source {source_id!r} has samples in "
                    f"{_units(before)[1] or _units(before)[0]!r}; it can't be "
                    f"registered again in {unit[1] or unit[0]!r}."
                )
            found[ref] = {
                "source_id": source_id,
                "stream_name": name,
                "label": item.get("label") or (before or {}).get("label") or name,
                "property_uri": item.get("property_uri")
                or (before or {}).get("property_uri"),
                "unit": unit[0],
                "source_unit": unit[1],
            }
        for ref, info in found.items():
            self._streams[ref] = info
            self._rows.setdefault(ref, {})
        self._save_index()
        return {info["stream_name"]: ref for ref, info in found.items()}

    def write_stream_rows(
        self,
        source_id: str,
        rows: Mapping[str, Sequence[Row]],
        *,
        replace: bool = False,
        overlap: Overlap = "keep",
    ) -> dict[str, int]:
        """Write samples (see ``StreamStore.write_stream_rows``).

        Raises:
            StorageError: If a stream isn't registered, a sample isn't a number,
                or ``overlap="error"`` and a stamp is already stored; then
                nothing is written.
        """
        if overlap not in OVERLAPS:
            raise ValueError(f"overlap must be one of {OVERLAPS}, not {overlap!r}.")
        incoming: dict[str, dict[datetime, float]] = {}
        for name, samples in rows.items():
            ref = self.stream_ref(source_id, name)
            if ref not in self._streams:
                raise StorageError(
                    f"Stream {name!r} of source {source_id!r} isn't registered."
                )
            incoming[name] = {}
            for when, value in samples:
                if not isinstance(value, int | float) or value != value:
                    raise StorageError(
                        f"Stream {name!r} has a sample that isn't a number: {value!r}."
                    )
                incoming[name][to_utc(when)] = float(value)
        if overlap == "error" and not replace:
            shared = sorted(
                t
                for name, new in incoming.items()
                for t in new
                if t in self._rows[self.stream_ref(source_id, name)]
            )
            if shared:
                raise overlap_error(source_id, len(shared), shared[0], shared[-1])
        written: dict[str, int] = {}
        for name, new in incoming.items():
            ref = self.stream_ref(source_id, name)
            held = self._rows[ref]
            if replace:
                self._rows[ref] = dict(new)
                written[name] = len(new)
            elif overlap == "keep":
                fresh = {t: v for t, v in new.items() if t not in held}
                self._rows[ref] = {**held, **fresh}
                written[name] = len(fresh)
            else:
                self._rows[ref] = {**held, **new}
                written[name] = len(new)
            self._save_rows(ref)
        return written

    def stream_end(self, ref: str) -> datetime | None:
        """Return the time of the stream's newest sample, or ``None``."""
        return max(self._rows.get(ref) or {}, default=None)

    def drop_stream_rows(self, ref: str, before: datetime) -> int:
        """Delete the stream's samples older than ``before``; return how many."""
        cut = to_utc(before)
        held = self._rows.get(ref) or {}
        kept = {t: v for t, v in held.items() if t >= cut}
        if len(kept) == len(held):
            return 0
        self._rows[ref] = kept
        self._save_rows(ref)
        return len(held) - len(kept)

    def stream_rows(self, ref: str, start: Any = None, end: Any = None) -> list[Row]:
        """Return a stream's samples between ``start`` and ``end``, oldest first."""
        start = None if start is None else to_utc(start)
        end = None if end is None else to_utc(end)
        return sorted(
            (when, value)
            for when, value in self._rows.get(ref, {}).items()
            if (start is None or when >= start) and (end is None or when <= end)
        )

    def stream_info(self, refs: Sequence[str]) -> dict[str, dict[str, Any]]:
        """Return each stream's fields; ``None`` for every field of one not stored."""
        blank = dict.fromkeys(STREAM_FIELDS)
        return {ref: dict(self._streams.get(ref, blank)) for ref in refs}

    def stream_refs(self, source_id: str) -> list[str]:
        """Return the reference URIs of ``source_id``'s streams, by stream name."""
        return [
            ref
            for ref, info in sorted(
                self._streams.items(), key=lambda item: item[1]["stream_name"]
            )
            if info["source_id"] == source_id
        ]

    def find_streams(self, text: str) -> list[dict[str, Any]]:
        """Return the streams whose label matches ``text`` (exactly, else by word)."""
        rows = [
            {"ref": ref, "label": info["label"], "property_uri": info["property_uri"]}
            for ref, info in self._streams.items()
        ]
        wanted = text.strip().lower()
        exact = [r for r in rows if r["label"].strip().lower() == wanted]
        words = wanted.split()
        matched = exact or [
            r for r in rows if words and all(w in r["label"].lower() for w in words)
        ]
        return sorted(matched, key=lambda r: (r["label"], r["ref"]))

    def sparql_select(self, query: str) -> dict[str, Any]:
        """Refuse: there's no plant graph to query."""
        raise StorageError(
            "This backend's general store has no SPARQL; a sparql selector needs "
            "the Acquirium backend."
        )

    def _save_index(self) -> None:
        if self._path is None:
            return
        self._path.mkdir(parents=True, exist_ok=True)
        self._write_json(
            self._path / "streams.json",
            {"streams": [{"ref": r, **info} for r, info in self._streams.items()]},
        )

    def _save_rows(self, ref: str) -> None:
        if self._path is None:
            return
        samples = sorted(self._rows[ref].items())
        frame = pl.DataFrame(
            {"time": [t for t, _ in samples], "value": [v for _, v in samples]},
            schema=_SAMPLES,
        )
        self._atomic(self._path / f"{_digest(ref)}.parquet", frame.write_parquet)


def overlap_error(source_id: str, count: int, first: Any, last: Any) -> StorageError:
    """The error a stream write with ``overlap="error"`` raises at stored stamps."""
    return StorageError(
        f"{count} sample(s) of source {source_id!r} are already stored, from "
        f"{first.isoformat()} to {last.isoformat()}; nothing was written. Pass "
        "overlap='keep' or 'replace'."
    )


def local_ref(source_id: str, stream_name: str) -> str:
    """Return a stream's reference URI: ``urn:flexorch:stream:<source>/<name>``.

    Both names are percent-quoted, so either may hold ``/``.

    Example:
        >>> local_ref("plant 1", "FT/101")
        'urn:flexorch:stream:plant%201/FT%2F101'
    """
    return f"{PREFIX}{quote(source_id, safe='')}/{quote(stream_name, safe='')}"


def parse_ref(ref: str) -> tuple[str, str] | None:
    """Return ``(source_id, stream_name)`` of a :func:`local_ref`, or ``None``.

    Example:
        >>> parse_ref("urn:flexorch:stream:plant%201/FT%2F101")
        ('plant 1', 'FT/101')
        >>> parse_ref("http://example.org/x") is None
        True
    """
    if not ref.startswith(PREFIX) or ref.count("/") != 1:
        return None
    source, name = ref[len(PREFIX) :].split("/")
    return unquote(source), unquote(name)


def _units(info: Mapping[str, Any]) -> tuple[Any, Any]:
    return info.get("unit"), info.get("source_unit")


def _digest(ref: str) -> str:
    return hashlib.sha256(ref.encode()).hexdigest()[:16]
