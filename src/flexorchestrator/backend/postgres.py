"""A backend on Postgres, with TimescaleDB for the general store when it's there.

It follows the :class:`~flexorchestrator.backend.base.StorageBackend` and
:class:`~flexorchestrator.backend.base.StreamStore` contracts the way the files
backend does, so the same contract tests run on it. It has no unit vocabulary
(units are stored as text, like the memory and files backends), no plant graph
and no SPARQL: it's a fast, plain store that many processes can share.

Everything lives in one schema (``flexorch`` by default), so a database can
hold several stores::

    meta           (key, value)                       # schema_version
    study          (id, name)
    variable       (id, study_id, label, role, kind, unit, metadata)
    run            (id, run_id, study_id, status, metadata, started_at, error)
    record         (run_pk, variable_id, n, value, name, data)
    sample         (run_pk, variable_id, t, v)        # a run's timeseries
    source         (id, name)                         # the general store
    stream         (id, source_id, stream_name, label, property_uri, unit,
                    source_unit)
    stream_sample  (stream_id, t, v)                  # a hypertable with TimescaleDB

``record`` holds one row per value a run recorded, in order (``n``): a scalar
or JSON value inline, a table's Parquet bytes or a file's bytes in ``data``. A
timeseries' samples go to ``sample``, one row each, keyed by run, variable and
time. Deleting a run or a study deletes everything it recorded.

Every write is one transaction and samples go in by binary ``COPY``, so a
run's values are all there or none are. With the ``timescaledb`` extension,
``stream_sample`` is a hypertable chunked by 7 days of time, so writing live
data stays fast as it grows and reads of recent data skip old chunks; those
features are Apache-2.0. Compression (``compress_after``) is TimescaleDB's
TSL feature, free to self-host but not to resell as a hosted database, so it's
off unless asked for. Without the extension the same tables are plain ones.

Credentials never come from code: the URL may not hold a password, which
comes from ``FLEXORCH_DB_PASSWORD_FILE``, ``FLEXORCH_DB_PASSWORD``, or libpq's
``PGPASSWORD`` and ``~/.pgpass`` (see :mod:`flexorchestrator.connection`).
Before 0.1 the schema has no migrations: a store of another version raises.
"""

import io
import json
import math
import uuid
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any

import numpy as np
import polars as pl
import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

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
    rows_to_series,
    series_to_rows,
    to_utc,
)
from flexorchestrator.backend.streams import local_ref, overlap_error, parse_ref
from flexorchestrator.credentials import (
    DBCredentials,
    credentials_from_env,
    postgres_dsn,
    redact,
)
from flexorchestrator.errors import DBAuthError, StorageError

SCHEMA_VERSION = 1
"""int: The version of the tables this backend writes."""
DEFAULT_SCHEMA = "flexorch"
"""str: The schema a store lives in unless another is named."""
CHUNK = "7 days"
"""str: The time span of one ``stream_sample`` chunk with TimescaleDB."""

_TABLES = """
CREATE TABLE meta (key text PRIMARY KEY, value text NOT NULL);
CREATE TABLE study (id serial PRIMARY KEY, name text NOT NULL UNIQUE);
CREATE TABLE variable (
    id serial PRIMARY KEY,
    study_id int NOT NULL REFERENCES study (id) ON DELETE CASCADE,
    label text NOT NULL,
    role text NOT NULL,
    kind text NOT NULL,
    unit text,
    metadata jsonb NOT NULL,
    UNIQUE (study_id, label)
);
CREATE TABLE run (
    id bigserial PRIMARY KEY,
    run_id text NOT NULL UNIQUE,
    study_id int NOT NULL REFERENCES study (id) ON DELETE CASCADE,
    status text NOT NULL,
    metadata jsonb NOT NULL,
    started_at timestamptz,
    finished_at timestamptz,
    error jsonb
);
CREATE INDEX run_by_study ON run (study_id, id);
CREATE TABLE record (
    run_pk bigint NOT NULL REFERENCES run (id) ON DELETE CASCADE,
    variable_id int NOT NULL REFERENCES variable (id) ON DELETE CASCADE,
    n int NOT NULL,
    value jsonb,
    name text,
    data bytea,
    PRIMARY KEY (run_pk, variable_id)
);
CREATE TABLE sample (
    run_pk bigint NOT NULL,
    variable_id int NOT NULL,
    t timestamptz NOT NULL,
    v float8 NOT NULL,
    PRIMARY KEY (run_pk, variable_id, t)
);
CREATE TABLE source (id serial PRIMARY KEY, name text NOT NULL UNIQUE);
CREATE TABLE stream (
    id serial PRIMARY KEY,
    source_id int NOT NULL REFERENCES source (id) ON DELETE CASCADE,
    stream_name text NOT NULL,
    label text NOT NULL,
    property_uri text,
    unit text,
    source_unit text,
    UNIQUE (source_id, stream_name)
);
CREATE TABLE stream_sample (
    stream_id int NOT NULL,
    t timestamptz NOT NULL,
    v float8 NOT NULL,
    PRIMARY KEY (stream_id, t)
);
"""


class PostgresBackend:
    """Studies, runs and the general store in a Postgres schema.

    The backend is safe to share between threads: each call takes a
    connection from a small pool. Each process opens its own.

    Args:
        url: A Postgres URL or conninfo string, **without a password**.
        schema: The schema the store lives in; created if it doesn't exist.
        credentials: An explicit login, for developers and tests; scripts use
            the environment (see the module docstring).
        compress_after: With TimescaleDB, compress ``stream_sample`` chunks
            older than this (``"30 days"``). TimescaleDB's TSL feature; ``None``
            (the default) leaves data uncompressed.
        pool_size: The most connections the backend opens at once.
        environ: Where ``FLEXORCH_DB_*`` are read from; ``os.environ`` by
            default.

    Attributes:
        target: Where the store is, safe to log: ``user@host:port/db``.
        schema: The schema.
        timescale: The TimescaleDB version, or ``None`` on plain Postgres.
        resolve_unit: Always ``None``: there is no unit vocabulary.

    Raises:
        ValueError: If ``url`` holds a password or isn't a Postgres URL.
        DBAuthError: If Postgres refuses the login.
        StorageError: If Postgres can't be reached, the schema holds a store
            of another version, or ``compress_after`` is given without
            TimescaleDB.

    Example:
        >>> url = "postgresql://flexorch@127.0.0.1/flexorch"
        >>> backend = PostgresBackend(url)  # doctest: +SKIP
    """

    resolve_unit = None

    def __init__(
        self,
        url: str,
        *,
        schema: str = DEFAULT_SCHEMA,
        credentials: DBCredentials | None = None,
        compress_after: str | None = None,
        pool_size: int = 4,
        environ: Mapping[str, str] | None = None,
    ) -> None:
        """Connect, and create the schema and its tables if they're missing."""
        login = (
            credentials if credentials is not None else credentials_from_env(environ)
        )
        dsn = postgres_dsn(url, login.user)
        self.target = redact(dsn)
        self.schema = schema
        secret = login.password.get_secret_value() if login.password else None
        self._secret = secret
        kwargs: dict[str, Any] = {"autocommit": True, "connect_timeout": 10}
        if secret is not None:
            kwargs["password"] = secret
        self.timescale = self._setup(dsn, kwargs, compress_after)
        self._pool = ConnectionPool(
            dsn,
            kwargs=kwargs,
            min_size=1,
            max_size=max(1, pool_size),
            configure=self._configure,
            open=False,
            name=f"flexorch:{schema}",
        )
        self._pool.open(wait=True, timeout=30)

    def __repr__(self) -> str:
        """Return where the store is, without any secret."""
        return f"PostgresBackend({self.target!r}, schema={self.schema!r})"

    def close(self) -> None:
        """Close the backend's connections."""
        self._pool.close()

    def __enter__(self) -> "PostgresBackend":
        """Use the backend in a ``with`` block, closing it at the end."""
        return self

    def __exit__(self, *exc: Any) -> None:
        """Close the backend's connections."""
        self.close()

    def drop_schema(self) -> None:
        """Delete the whole store: its schema and everything in it.

        For tests and throwaway stores; nothing asks for confirmation.
        """
        with self._cursor() as cur:
            cur.execute(
                sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(
                    sql.Identifier(self.schema)
                )
            )
        self.close()

    # Studies and variables.

    def define_study(self, name: str) -> None:
        """Create the study if it doesn't exist."""
        with self._cursor() as cur:
            cur.execute(
                "INSERT INTO study (name) VALUES (%s) ON CONFLICT DO NOTHING", (name,)
            )

    def has_study(self, name: str) -> bool:
        """Return whether the study exists."""
        with self._cursor() as cur:
            cur.execute("SELECT 1 FROM study WHERE name = %s", (name,))
            return cur.fetchone() is not None

    def studies(self) -> list[str]:
        """Return the names of every study, sorted."""
        with self._cursor() as cur:
            cur.execute('SELECT name FROM study ORDER BY name COLLATE "C"')
            return [name for (name,) in cur.fetchall()]

    def variable(self, study: str, label: str) -> Variable | None:
        """Return the declaration of ``label``, or ``None``.

        Raises:
            StorageError: If the study doesn't exist.
        """
        with self._cursor() as cur:
            cur.execute(
                "SELECT s.id, v.label, v.role, v.kind, v.unit, v.metadata"
                " FROM study s LEFT JOIN variable v"
                " ON v.study_id = s.id AND v.label = %s WHERE s.name = %s",
                (label, study),
            )
            row = cur.fetchone()
        if row is None:
            raise _no_study(study)
        return None if row[1] is None else Variable(*row[1:])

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
            StorageError: If ``label`` is declared differently, a JSON, table
                or file variable is given a unit, or the metadata isn't JSON.
        """
        if kind in ("json", "table", "file") and unit is not None:
            raise StorageError(f"A {kind} variable ({label!r}) can't have a unit.")
        # Like Acquirium, None-valued metadata isn't kept.
        kept = _json({k: v for k, v in (metadata or {}).items() if v is not None})
        wanted = Variable(label, role, kind, unit, kept)
        with self._cursor() as cur:
            study_id = self._study_id(cur, study)
            cur.execute(
                "INSERT INTO variable (study_id, label, role, kind, unit, metadata)"
                " VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
                (study_id, label, role, kind, unit, Jsonb(kept)),
            )
            if cur.rowcount:
                return wanted
            cur.execute(
                "SELECT label, role, kind, unit, metadata FROM variable"
                " WHERE study_id = %s AND label = %s",
                (study_id, label),
            )
            found = Variable(*cur.fetchone())
        if found != wanted:
            raise StorageError(
                f"Variable {label!r} in study {study!r} was already declared "
                "differently."
            )
        return found

    def variables(self, study: str) -> list[Variable]:
        """Return every variable declared in the study, in declaration order."""
        with self._cursor() as cur:
            study_id = self._study_id(cur, study)
            cur.execute(
                "SELECT label, role, kind, unit, metadata FROM variable"
                " WHERE study_id = %s ORDER BY id",
                (study_id,),
            )
            return [Variable(*row) for row in cur.fetchall()]

    # Runs.

    def start_run(self, study: str, metadata: Mapping[str, Any]) -> str:
        """Start a run and return its id.

        Raises:
            StorageError: If the study doesn't exist or the metadata isn't JSON.
        """
        run_id = str(uuid.uuid4())
        kept = _json(dict(metadata))
        with self._cursor() as cur:
            study_id = self._study_id(cur, study)
            cur.execute(
                "INSERT INTO run (run_id, study_id, status, metadata, started_at)"
                " VALUES (%s, %s, 'running', %s, %s)",
                (run_id, study_id, Jsonb(kept), datetime.now(UTC)),
            )
        return run_id

    def record(self, run_id: str, label: str, value: Any) -> None:
        """Record a value in a running run (see :meth:`record_many`)."""
        self.record_many(run_id, {label: value})

    def record_many(self, run_id: str, values: Mapping[str, Any]) -> None:
        """Record several values in a running run, in order, in one transaction.

        A label recorded again replaces its value and keeps its place.

        Raises:
            StorageError: If the run isn't running, a label isn't declared (then
                nothing is recorded), or a value doesn't fit its kind: a
                timeseries row without a number, a table that isn't a polars
                DataFrame, a file that isn't a FileValue, or a value that isn't
                JSON (NaN included).
        """
        with self._transaction() as cur:
            run_pk, study_id = self._running(cur, run_id)
            declared = self._declared(cur, study_id, list(values))
            missing = [label for label in values if label not in declared]
            if missing:
                raise StorageError(f"Variable {missing[0]!r} isn't declared.")
            cur.execute(
                "SELECT variable_id, n FROM record WHERE run_pk = %s", (run_pk,)
            )
            placed = dict(cur.fetchall())
            samples = [
                (declared[label][0], _sample_arrays(label, value))
                for label, value in values.items()
                if declared[label][1] == "timeseries"
            ]
            self._write_records(cur, run_pk, declared, placed, values)
            if samples:
                cur.execute(
                    "DELETE FROM sample WHERE run_pk = %s AND variable_id = ANY(%s)",
                    (run_pk, [variable_id for variable_id, _ in samples]),
                )
                _copy_series(
                    cur,
                    "COPY sample (run_pk, variable_id, t, v)"
                    " FROM STDIN (FORMAT BINARY)",
                    [
                        ((("i8", run_pk), ("i4", variable_id)), arrays)
                        for variable_id, arrays in samples
                    ],
                )

    def extend_run(
        self,
        run_id: str,
        values: Mapping[str, Any],
        *,
        drop: Mapping[str, Sequence[datetime]] | None = None,
    ) -> None:
        """Add to a run that succeeded, in one transaction.

        See ``StorageBackend.extend_run``: timeseries samples are added (a stamp
        the series has takes the new value) after ``drop``'s stamps are
        removed; anything else is recorded again.

        Raises:
            StorageError: If the run didn't succeed, a label isn't declared, or
                a value doesn't fit; then nothing is changed.
        """
        drop = drop or {}
        labels = list(dict.fromkeys([*values, *drop]))
        with self._transaction() as cur:
            cur.execute(
                "SELECT id, study_id, status FROM run WHERE run_id = %s FOR UPDATE",
                (run_id,),
            )
            row = cur.fetchone()
            if row is None or row[2] != "succeeded":
                raise StorageError(
                    f"Run {run_id!r} didn't succeed; it can't be extended."
                )
            run_pk, study_id, _ = row
            declared = self._declared(cur, study_id, labels)
            missing = [label for label in labels if label not in declared]
            if missing:
                raise StorageError(f"Variable {missing[0]!r} isn't declared.")
            series = {
                label: _sample_arrays(label, values.get(label, []))
                for label in labels
                if declared[label][1] == "timeseries"
            }
            others = {
                label: value
                for label, value in values.items()
                if declared[label][1] != "timeseries"
            }
            cur.execute(
                "SELECT variable_id, n FROM record WHERE run_pk = %s", (run_pk,)
            )
            placed = dict(cur.fetchall())
            new = []
            for label in series:
                variable_id = declared[label][0]
                if variable_id not in placed:
                    placed[variable_id] = len(placed)
                    new.append((run_pk, variable_id, placed[variable_id]))
            if new:
                cur.executemany(
                    "INSERT INTO record (run_pk, variable_id, n) VALUES (%s, %s, %s)",
                    new,
                )
            for label, stamps in drop.items():
                if declared[label][1] == "timeseries" and stamps:
                    cur.execute(
                        "DELETE FROM sample WHERE run_pk = %s AND variable_id = %s"
                        " AND t = ANY(%s)",
                        (run_pk, declared[label][0], [to_utc(t) for t in stamps]),
                    )
            if any(len(stamps) for stamps, _ in series.values()):
                cur.execute(
                    "CREATE TEMP TABLE incoming (variable_id int, t timestamptz,"
                    " v float8) ON COMMIT DROP"
                )
                _copy_series(
                    cur,
                    "COPY incoming (variable_id, t, v) FROM STDIN (FORMAT BINARY)",
                    [
                        ((("i4", declared[label][0]),), arrays)
                        for label, arrays in series.items()
                    ],
                )
                cur.execute(
                    "INSERT INTO sample (run_pk, variable_id, t, v)"
                    " SELECT %s, variable_id, t, v FROM incoming"
                    " ON CONFLICT (run_pk, variable_id, t)"
                    " DO UPDATE SET v = EXCLUDED.v",
                    (run_pk,),
                )
            if others:
                self._write_records(cur, run_pk, declared, placed, others)

    def finish_run(self, run_id: str) -> None:
        """Mark a running run ``succeeded``."""
        self._end(run_id, "succeeded", None)

    def fail_run(self, run_id: str, error: BaseException) -> None:
        """Mark a running run ``failed``, recording ``error``."""
        self._end(
            run_id, "failed", {"type": type(error).__name__, "message": str(error)}
        )

    def runs(
        self,
        study: str,
        *,
        status: RunStatus | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> list[Run]:
        """Return the study's runs, oldest first."""
        wanted = _json(dict(metadata or {}))
        query = [
            "SELECT run_id, status, metadata, started_at, error FROM run"
            " WHERE study_id = %s"
        ]
        with self._cursor() as cur:
            params: list[Any] = [self._study_id(cur, study)]
            if status is not None:
                query.append("AND status = %s")
                params.append(status)
            for key, value in wanted.items():
                query.append("AND metadata -> %s = %s")
                params.extend([key, Jsonb(value)])
            query.append("ORDER BY id")
            cur.execute(" ".join(query), params)
            return [Run(*row) for row in cur.fetchall()]

    def delete_runs(self, study: str, run_ids: Sequence[str]) -> None:
        """Delete finished runs and everything they recorded.

        Raises:
            StorageError: If a run doesn't exist in the study or is still
                running; then nothing is deleted.
        """
        wanted = list(dict.fromkeys(run_ids))
        if not wanted:
            return
        with self._transaction() as cur:
            cur.execute(
                "SELECT r.run_id, r.id, r.status FROM run r JOIN study s"
                " ON s.id = r.study_id WHERE s.name = %s AND r.run_id = ANY(%s)"
                " FOR UPDATE OF r",
                (study, wanted),
            )
            found = {run_id: (pk, status) for run_id, pk, status in cur.fetchall()}
            for run_id in wanted:
                if run_id not in found:
                    raise StorageError(f"Study {study!r} has no run {run_id!r}.")
                if found[run_id][1] == "running":
                    raise StorageError(f"Run {run_id!r} is still running.")
            pks = [pk for pk, _ in found.values()]
            cur.execute("DELETE FROM sample WHERE run_pk = ANY(%s)", (pks,))
            cur.execute("DELETE FROM run WHERE id = ANY(%s)", (pks,))

    def delete_study(self, name: str) -> None:
        """Delete a study, its declarations and every run.

        Raises:
            StorageError: If the study doesn't exist or has a running run.
        """
        with self._transaction() as cur:
            cur.execute("SELECT id FROM study WHERE name = %s FOR UPDATE", (name,))
            row = cur.fetchone()
            if row is None:
                raise _no_study(name)
            cur.execute(
                "SELECT 1 FROM run WHERE study_id = %s AND status = 'running'", row
            )
            if cur.fetchone() is not None:
                raise StorageError(f"Study {name!r} has a run that is still running.")
            cur.execute(
                "DELETE FROM sample WHERE run_pk IN"
                " (SELECT id FROM run WHERE study_id = %s)",
                row,
            )
            cur.execute("DELETE FROM study WHERE id = %s", row)

    def records(
        self, study: str, run_id: str, labels: Sequence[str] | None = None
    ) -> list[Record]:
        """Return what a run recorded, in the order it was recorded.

        Raises:
            StorageError: If the study has no such run.
        """
        with self._cursor() as cur:
            run_pk = self._run_pk(cur, study, run_id)
            query = (
                "SELECT v.id, v.label, v.kind, rec.value, rec.name, rec.data"
                " FROM record rec JOIN variable v ON v.id = rec.variable_id"
                " WHERE rec.run_pk = %s"
            )
            params: list[Any] = [run_pk]
            if labels is not None:
                query += " AND v.label = ANY(%s)"
                params.append(list(labels))
            cur.execute(query + " ORDER BY rec.n", params)
            found = cur.fetchall()
            ids = [vid for vid, _, kind, *_ in found if kind == "timeseries"]
            arrays = _sample_series(cur, run_pk, ids)
        rows = {vid: series_to_rows(arrays[vid]) for vid in ids}
        return [_record(item, rows) for item in found]

    def series(
        self, study: str, run_id: str, labels: Sequence[str]
    ) -> dict[str, Series]:
        """Return a run's timeseries ``labels`` as arrays (see ``Series``).

        Each variable's samples come packed in one row and are decoded with
        numpy, with no Python object per sample.

        Raises:
            StorageError: If the study has no such run.
        """
        with self._cursor() as cur:
            run_pk = self._run_pk(cur, study, run_id)
            cur.execute(
                "SELECT v.id, v.label FROM record rec"
                " JOIN variable v ON v.id = rec.variable_id"
                " WHERE rec.run_pk = %s AND v.kind = 'timeseries'"
                " AND v.label = ANY(%s)",
                (run_pk, list(labels)),
            )
            ids = dict(cur.fetchall())
            arrays = _sample_series(cur, run_pk, list(ids))
        return {label: arrays[vid] for vid, label in ids.items()}

    @staticmethod
    def _run_pk(cur: Any, study: str, run_id: str) -> int:
        cur.execute(
            "SELECT r.id FROM run r JOIN study s ON s.id = r.study_id"
            " WHERE s.name = %s AND r.run_id = %s",
            (study, run_id),
        )
        row = cur.fetchone()
        if row is None:
            raise StorageError(f"Study {study!r} has no run {run_id!r}.")
        return int(row[0])

    # The general store.

    def stream_ref(self, source_id: str, stream_name: str) -> str:
        """Return the reference URI of ``source_id``'s stream ``stream_name``."""
        return local_ref(source_id, stream_name)

    def register_streams(
        self, source_id: str, streams: Sequence[Mapping[str, Any]]
    ) -> dict[str, str]:
        """Declare streams of ``source_id``; return ``{stream_name: ref}``.

        Registering a stream again updates its label and property, and its
        unit while it has no samples.

        Raises:
            StorageError: If a stream with samples is registered again with
                another unit: its samples are in the unit it has.
        """
        with self._transaction() as cur:
            cur.execute(
                "INSERT INTO source (name) VALUES (%s) ON CONFLICT DO NOTHING",
                (source_id,),
            )
            cur.execute("SELECT id FROM source WHERE name = %s", (source_id,))
            (source_pk,) = cur.fetchone()
            # One query for every stream, so a live driver's batch of many
            # streams costs a few round trips, not two per stream.
            cur.execute(
                "SELECT stream_name, id, label, property_uri, unit, source_unit,"
                " EXISTS (SELECT 1 FROM stream_sample s WHERE s.stream_id = st.id)"
                " FROM stream st WHERE source_id = %s AND stream_name = ANY(%s)"
                " FOR UPDATE",
                (source_pk, [item["stream_name"] for item in streams]),
            )
            stored = {row[0]: row[1:] for row in cur.fetchall()}
            changed = []
            for item in streams:
                name = item["stream_name"]
                unit = (item.get("unit"), item.get("source_unit"))
                before = stored.get(name)
                if before is not None and unit != tuple(before[3:5]) and before[5]:
                    had = before[4] or before[3]
                    raise StorageError(
                        f"Stream {name!r} of source {source_id!r} has samples "
                        f"in {had!r}; it can't be registered again in "
                        f"{unit[1] or unit[0]!r}."
                    )
                label = item.get("label") or (before[1] if before else None) or name
                prop = item.get("property_uri") or (before[2] if before else None)
                if before is None or (label, prop, *unit) != tuple(before[1:5]):
                    changed.append((source_pk, name, label, prop, *unit))
            if changed:
                cur.executemany(
                    "INSERT INTO stream (source_id, stream_name, label, property_uri,"
                    " unit, source_unit) VALUES (%s, %s, %s, %s, %s, %s)"
                    " ON CONFLICT (source_id, stream_name) DO UPDATE SET"
                    " label = EXCLUDED.label, property_uri = EXCLUDED.property_uri,"
                    " unit = EXCLUDED.unit, source_unit = EXCLUDED.source_unit",
                    changed,
                )
        return {
            item["stream_name"]: local_ref(source_id, item["stream_name"])
            for item in streams
        }

    def write_stream_rows(
        self,
        source_id: str,
        rows: Mapping[str, Sequence[Row]],
        *,
        replace: bool = False,
        overlap: Overlap = "keep",
    ) -> dict[str, int]:
        """Write samples to registered streams, in one transaction.

        The samples go by binary ``COPY`` into a temporary table, then into
        ``stream_sample``, leaving out stamps already stored (``"keep"``) or
        deleting them first (``"replace"``), so a driver can send a batch again
        after a reconnect.

        Args:
            source_id: The datasource.
            rows: ``{stream_name: samples}``.
            replace: Each stream named keeps exactly the samples given.
            overlap: At a stamp a stream already has: ``"keep"`` the stored
                sample, ``"replace"`` it, or raise (``"error"``).

        Returns:
            ``{stream_name: samples written}``; with ``"keep"``, those not
            already stored.

        Raises:
            StorageError: If a stream isn't registered, a sample isn't a number,
                or ``overlap="error"`` and a stamp is already stored (then
                nothing is written).
        """
        if overlap not in OVERLAPS:
            raise ValueError(f"overlap must be one of {OVERLAPS}, not {overlap!r}.")
        incoming: dict[str, dict[datetime, float]] = {}
        for name, samples in rows.items():
            incoming[name] = {}
            for when, value in samples:
                if not isinstance(value, int | float) or value != value:
                    raise StorageError(
                        f"Stream {name!r} has a sample that isn't a number: {value!r}."
                    )
                incoming[name][to_utc(when)] = float(value)
        if not incoming:
            return {}
        with self._transaction() as cur:
            ids = self._stream_ids(cur, source_id, list(incoming))
            for name in incoming:
                if name not in ids:
                    raise StorageError(
                        f"Stream {name!r} of source {source_id!r} isn't registered."
                    )
            # The lock keeps two writers of one source from racing between
            # finding what's stored and writing the rest.
            cur.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                (f"flexorch-streams/{self.schema}/{source_id}",),
            )
            if replace:
                cur.execute(
                    "DELETE FROM stream_sample WHERE stream_id = ANY(%s)",
                    (list(ids.values()),),
                )
            if replace or self._after_ends(cur, ids, incoming):
                # Nothing stored can overlap: what a live driver sends almost
                # always. The samples go by COPY straight into stream_sample.
                _copy(
                    cur,
                    "COPY stream_sample (stream_id, t, v) FROM STDIN (FORMAT BINARY)",
                    ["int4", "timestamptz", "float8"],
                    (
                        (ids[name], when, value)
                        for name, samples in incoming.items()
                        for when, value in samples.items()
                    ),
                )
                return {name: len(samples) for name, samples in incoming.items()}
            cur.execute(
                "CREATE TEMP TABLE incoming (stream_id int, t timestamptz, v float8)"
                " ON COMMIT DROP"
            )
            _copy(
                cur,
                "COPY incoming (stream_id, t, v) FROM STDIN (FORMAT BINARY)",
                ["int4", "timestamptz", "float8"],
                (
                    (ids[name], when, value)
                    for name, samples in incoming.items()
                    for when, value in samples.items()
                ),
            )
            # ON CONFLICT costs ~25 µs a row, so stored stamps are found with a
            # join and the rest go in by a plain INSERT, about 4x faster. The
            # planner needs the temporary table's row count for the join.
            cur.execute("ANALYZE incoming")
            stored = (
                "SELECT 1 FROM stream_sample s WHERE s.stream_id = i.stream_id"
                " AND s.t = i.t AND s.t >= (SELECT min(t) FROM incoming)"
                " AND s.t <= (SELECT max(t) FROM incoming)"
            )
            if overlap == "replace":
                cur.execute(
                    "DELETE FROM stream_sample s USING incoming i"
                    " WHERE s.stream_id = i.stream_id AND s.t = i.t"
                )
            elif overlap == "error":
                cur.execute(
                    "SELECT count(*), min(i.t), max(i.t) FROM incoming i"
                    f" WHERE EXISTS ({stored})"
                )
                count, first, last = cur.fetchone()
                if count:
                    raise overlap_error(source_id, count, first, last)
            keep = f" WHERE NOT EXISTS ({stored})" if overlap == "keep" else ""
            cur.execute(
                "WITH written AS (INSERT INTO stream_sample (stream_id, t, v)"
                f" SELECT stream_id, t, v FROM incoming i{keep}"
                " RETURNING stream_id)"
                " SELECT stream_id, count(*) FROM written GROUP BY stream_id"
            )
            counts = dict(cur.fetchall())
        return {name: counts.get(ids[name], 0) for name in incoming}

    @staticmethod
    def _after_ends(
        cur: Any,
        ids: Mapping[str, int],
        incoming: Mapping[str, Mapping[datetime, float]],
    ) -> bool:
        """Whether every stream's new samples all come after its newest stored one."""
        firsts = {
            ids[name]: min(samples) for name, samples in incoming.items() if samples
        }
        if not firsts:
            return True
        # One index lookup per stream: the newest stamp of (stream_id, t).
        cur.execute(
            "SELECT bool_and(e.t IS NULL OR e.t < f.first)"
            " FROM unnest(%s::int[], %s::timestamptz[]) AS f(id, first)"
            " LEFT JOIN LATERAL (SELECT t FROM stream_sample s WHERE s.stream_id = f.id"
            " ORDER BY t DESC LIMIT 1) e ON true",
            (list(firsts), list(firsts.values())),
        )
        return bool(cur.fetchone()[0])

    def drop_stream_rows(self, ref: str, before: datetime) -> int:
        """Delete a stream's samples older than ``before``; return how many.

        One stream's rows go by ``DELETE``. To free whole TimescaleDB chunks
        across every stream at once, use ``drop_chunks`` on ``stream_sample``.
        """
        names = parse_ref(ref)
        if names is None:
            return 0
        with self._cursor() as cur:
            cur.execute(
                "DELETE FROM stream_sample WHERE stream_id = (SELECT st.id FROM"
                " stream st JOIN source so ON so.id = st.source_id"
                " WHERE so.name = %s AND st.stream_name = %s) AND t < %s",
                (*names, to_utc(before)),
            )
            return cur.rowcount

    def stream_rows(self, ref: str, start: Any = None, end: Any = None) -> list[Row]:
        """Return a stream's samples between ``start`` and ``end``, oldest first."""
        names = parse_ref(ref)
        if names is None:
            return []
        query = (
            "SELECT ss.t, ss.v FROM stream_sample ss"
            " WHERE ss.stream_id = (SELECT st.id FROM stream st JOIN source so"
            " ON so.id = st.source_id WHERE so.name = %s AND st.stream_name = %s)"
        )
        params: list[Any] = list(names)
        if start is not None:
            query += " AND ss.t >= %s"
            params.append(to_utc(start))
        if end is not None:
            query += " AND ss.t <= %s"
            params.append(to_utc(end))
        with self._cursor() as cur:
            cur.execute(query + " ORDER BY ss.t", params, binary=True)
            return cur.fetchall()

    def stream_end(self, ref: str) -> datetime | None:
        """Return the time of a stream's newest sample, or ``None``.

        A driver feeding live data starts again from here after a restart.
        """
        names = parse_ref(ref)
        if names is None:
            return None
        with self._cursor() as cur:
            cur.execute(
                "SELECT max(ss.t) FROM stream_sample ss JOIN stream st"
                " ON st.id = ss.stream_id JOIN source so ON so.id = st.source_id"
                " WHERE so.name = %s AND st.stream_name = %s",
                names,
            )
            return cur.fetchone()[0]

    def stream_info(self, refs: Sequence[str]) -> dict[str, dict[str, Any]]:
        """Return each stream's fields; ``None`` for every field of one not stored."""
        blank = dict.fromkeys(STREAM_FIELDS)
        found = {ref: dict(blank) for ref in refs}
        pairs = [names for names in map(parse_ref, refs) if names is not None]
        if not pairs:
            return found
        with self._cursor() as cur:
            cur.execute(
                "SELECT so.name, st.stream_name, st.label, st.property_uri, st.unit,"
                " st.source_unit FROM stream st JOIN source so ON so.id = st.source_id"
                " JOIN unnest(%s::text[], %s::text[]) AS w (source, name)"
                " ON w.source = so.name AND w.name = st.stream_name",
                ([s for s, _ in pairs], [n for _, n in pairs]),
            )
            for row in cur.fetchall():
                ref = local_ref(row[0], row[1])
                if ref in found:
                    found[ref] = dict(zip(STREAM_FIELDS, row, strict=True))
        return found

    def stream_refs(self, source_id: str) -> list[str]:
        """Return the reference URIs of ``source_id``'s streams, by stream name."""
        with self._cursor() as cur:
            cur.execute(
                "SELECT st.stream_name FROM stream st JOIN source so"
                " ON so.id = st.source_id WHERE so.name = %s",
                (source_id,),
            )
            names = sorted(name for (name,) in cur.fetchall())
        return [local_ref(source_id, name) for name in names]

    def find_streams(self, text: str) -> list[dict[str, Any]]:
        """Return the streams whose label matches ``text`` (exactly, else by word)."""
        wanted = text.strip().lower()
        words = wanted.split()
        if not words:
            return []
        patterns = ["%" + _escape_like(word) + "%" for word in words]
        with self._cursor() as cur:
            cur.execute(
                "SELECT so.name, st.stream_name, st.label, st.property_uri"
                " FROM stream st JOIN source so ON so.id = st.source_id"
                " WHERE st.label ILIKE ALL(%s)",
                (patterns,),
            )
            rows = [
                {"ref": local_ref(s, n), "label": label, "property_uri": prop}
                for s, n, label, prop in cur.fetchall()
                if all(word in label.lower() for word in words)
            ]
        exact = [r for r in rows if r["label"].strip().lower() == wanted]
        return sorted(exact or rows, key=lambda r: (r["label"], r["ref"]))

    def sparql_select(self, query: str) -> dict[str, Any]:
        """Refuse: there's no plant graph to query."""
        raise StorageError(
            "This backend's general store has no SPARQL; a sparql selector needs "
            "the Acquirium backend."
        )

    # Connections.

    def _setup(
        self, dsn: str, kwargs: Mapping[str, Any], compress_after: str | None
    ) -> str | None:
        """Check the login, create the schema if needed; return Timescale's version."""
        try:
            conn = psycopg.connect(dsn, **kwargs)
        except psycopg.OperationalError as exc:
            message = _scrub(str(exc).strip(), self._secret)
            if "authentication" in message.lower() or "password" in message.lower():
                raise DBAuthError(
                    f"Postgres refused the login for {self.target}: {message} Set "
                    "the password with FLEXORCH_DB_PASSWORD_FILE, "
                    "FLEXORCH_DB_PASSWORD, PGPASSWORD or ~/.pgpass."
                ) from None
            raise StorageError(
                f"Can't reach Postgres at {self.target}: {message}"
            ) from None
        schema = sql.Identifier(self.schema)
        with conn, conn.transaction():
            # One process creates a store at a time.
            conn.execute(
                "SELECT pg_advisory_xact_lock(hashtext(%s))",
                (f"flexorch:{self.schema}",),
            )
            timescale = _timescale(conn)
            conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(schema))
            conn.execute(sql.SQL("SET LOCAL search_path TO {}, public").format(schema))
            exists = conn.execute(
                "SELECT to_regclass(%s)", (f"{_quote(self.schema)}.meta",)
            ).fetchone()[0]
            if exists is None:
                conn.execute(_TABLES)
                conn.execute(
                    "INSERT INTO meta VALUES ('schema_version', %s)",
                    (str(SCHEMA_VERSION),),
                )
                if timescale:
                    conn.execute(
                        "SELECT create_hypertable(%s::regclass,"
                        f" by_range('t', INTERVAL '{CHUNK}'))",
                        (f"{_quote(self.schema)}.stream_sample",),
                    )
            else:
                row = conn.execute(
                    "SELECT value FROM meta WHERE key = 'schema_version'"
                ).fetchone()
                if row is None or int(row[0]) != SCHEMA_VERSION:
                    raise StorageError(
                        f"Schema {self.schema!r} at {self.target} holds a store of "
                        f"version {row[0] if row else None!r}; this backend writes "
                        f"version {SCHEMA_VERSION}. Before 0.1 there are no "
                        "migrations: use another schema, or drop this one."
                    )
            if compress_after is not None:
                if not timescale:
                    raise StorageError(
                        "compress_after needs TimescaleDB, which this Postgres "
                        f"({self.target}) doesn't have."
                    )
                _compress(conn, self.schema, compress_after)
        return timescale

    def _configure(self, conn: psycopg.Connection) -> None:
        conn.execute(
            sql.SQL("SET search_path TO {}, public").format(sql.Identifier(self.schema))
        )
        conn.execute("SET TIME ZONE 'UTC'")

    @contextmanager
    def _cursor(self) -> Iterator[psycopg.Cursor]:
        """A cursor on a pooled connection, one statement at a time."""
        try:
            with self._pool.connection() as conn, conn.cursor() as cur:
                yield cur
        except psycopg.Error as exc:
            raise StorageError(
                f"Postgres at {self.target}: {_scrub(str(exc).strip(), self._secret)}"
            ) from None

    @contextmanager
    def _transaction(self) -> Iterator[psycopg.Cursor]:
        """A cursor in one transaction: everything in it is kept, or nothing."""
        try:
            with (
                self._pool.connection() as conn,
                conn.transaction(),
                conn.cursor() as cur,
            ):
                yield cur
        except psycopg.Error as exc:
            raise StorageError(
                f"Postgres at {self.target}: {_scrub(str(exc).strip(), self._secret)}"
            ) from None

    def _study_id(self, cur: psycopg.Cursor, name: str) -> int:
        cur.execute("SELECT id FROM study WHERE name = %s", (name,))
        row = cur.fetchone()
        if row is None:
            raise _no_study(name)
        return row[0]

    def _running(self, cur: psycopg.Cursor, run_id: str) -> tuple[int, int]:
        cur.execute(
            "SELECT id, study_id, status FROM run WHERE run_id = %s FOR UPDATE",
            (run_id,),
        )
        row = cur.fetchone()
        if row is None or row[2] != "running":
            raise StorageError(f"Run {run_id!r} isn't running.")
        return row[0], row[1]

    def _declared(
        self, cur: psycopg.Cursor, study_id: int, labels: list[str]
    ) -> dict[str, tuple[int, str]]:
        cur.execute(
            "SELECT label, id, kind FROM variable WHERE study_id = %s"
            " AND label = ANY(%s)",
            (study_id, labels),
        )
        return {label: (vid, kind) for label, vid, kind in cur.fetchall()}

    def _write_records(
        self,
        cur: psycopg.Cursor,
        run_pk: int,
        declared: Mapping[str, tuple[int, str]],
        placed: dict[int, int],
        values: Mapping[str, Any],
    ) -> None:
        """Upsert a ``record`` row per value; a new label takes the next place.

        A timeseries' row holds nothing: its samples are in ``sample``.
        """
        rows: list[tuple[Any, ...]] = []
        for label, value in values.items():
            variable_id, kind = declared[label]
            n = placed.get(variable_id)
            if n is None:
                n = placed[variable_id] = len(placed)
            if kind == "timeseries":
                rows.append((run_pk, variable_id, n, None, None, None))
            elif kind == "table":
                rows.append(
                    (run_pk, variable_id, n, None, None, _parquet(label, value))
                )
            elif kind == "file":
                if not isinstance(value, FileValue):
                    raise StorageError(f"File {label!r} records a FileValue.")
                rows.append((run_pk, variable_id, n, None, value.name, value.data))
            else:
                rows.append((run_pk, variable_id, n, Jsonb(_json(value)), None, None))
        if rows:
            cur.executemany(
                "INSERT INTO record (run_pk, variable_id, n, value, name, data)"
                " VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (run_pk, variable_id)"
                " DO UPDATE SET value = EXCLUDED.value, name = EXCLUDED.name,"
                " data = EXCLUDED.data",
                rows,
            )

    def _stream_ids(
        self, cur: psycopg.Cursor, source_id: str, names: list[str]
    ) -> dict[str, int]:
        cur.execute(
            "SELECT st.stream_name, st.id FROM stream st JOIN source so"
            " ON so.id = st.source_id WHERE so.name = %s AND st.stream_name = ANY(%s)",
            (source_id, names),
        )
        return dict(cur.fetchall())

    def _end(self, run_id: str, status: RunStatus, error: Any) -> None:
        with self._cursor() as cur:
            cur.execute(
                "UPDATE run SET status = %s, error = %s, finished_at = %s"
                " WHERE run_id = %s AND status = 'running'",
                (
                    status,
                    None if error is None else Jsonb(error),
                    datetime.now(UTC),
                    run_id,
                ),
            )
            if not cur.rowcount:
                raise StorageError(f"Run {run_id!r} isn't running.")


def _timescale(conn: psycopg.Connection) -> str | None:
    """Return TimescaleDB's version, creating the extension if it's available."""
    row = conn.execute(
        "SELECT default_version FROM pg_available_extensions WHERE name = 'timescaledb'"
    ).fetchone()
    if row is None:
        return None
    try:
        with conn.transaction():
            conn.execute("CREATE EXTENSION IF NOT EXISTS timescaledb")
    except psycopg.Error:
        return None  # not allowed to create it: plain tables
    found = conn.execute(
        "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'"
    ).fetchone()
    return found[0] if found else None


def _compress(conn: psycopg.Connection, schema: str, after: str) -> None:
    """Compress ``stream_sample`` chunks older than ``after`` (TimescaleDB, TSL)."""
    table = f"{_quote(schema)}.stream_sample"
    conn.execute(
        sql.SQL(
            "ALTER TABLE {}.stream_sample SET (timescaledb.compress,"
            " timescaledb.compress_segmentby = 'stream_id',"
            " timescaledb.compress_orderby = 't')"
        ).format(sql.Identifier(schema))
    )
    try:
        conn.execute(
            "SELECT add_compression_policy(%s::regclass, %s::interval,"
            " if_not_exists => true)",
            (table, after),
        )
    except psycopg.errors.InvalidParameterValue as exc:
        raise StorageError(f"compress_after={after!r}: {exc}") from None


_PG_EPOCH_US = 946_684_800_000_000
"""2000-01-01, Postgres' timestamp epoch, in Unix microseconds."""


def _sample_series(cur: Any, run_pk: int, ids: list[int]) -> dict[int, Series]:
    """Read the samples of variables ``ids`` as arrays.

    The server packs each variable's samples into two ``bytea``: its stamps
    (``timestamptz_send``, big-endian microseconds since 2000) and its values
    (``float8send``), so a column of any length is one row, decoded by numpy
    with no Python object per sample. One ``bytea`` holds up to 1 GB, about
    130 million samples.
    """
    found: dict[int, Series] = {
        vid: (np.array([], dtype="datetime64[us]"), np.array([], dtype="float64"))
        for vid in ids
    }
    if not ids:
        return found
    cur.execute(
        "SELECT variable_id,"
        " string_agg(timestamptz_send(t), ''::bytea ORDER BY t),"
        " string_agg(float8send(v), ''::bytea ORDER BY t)"
        " FROM sample WHERE run_pk = %s AND variable_id = ANY(%s)"
        " GROUP BY variable_id",
        (run_pk, ids),
        binary=True,
    )
    for vid, stamps, values in cur.fetchall():
        micros = np.frombuffer(stamps, dtype=">i8").astype("int64") + _PG_EPOCH_US
        found[vid] = (
            micros.astype("datetime64[us]"),
            np.frombuffer(values, dtype=">f8").astype("float64"),
        )
    return found


_COPY_HEADER = b"PGCOPY\n\xff\r\n\x00" + bytes(8)
"""Binary COPY's signature, then no flags and no header extension."""


def _copy_series(
    cur: psycopg.Cursor,
    statement: str,
    parts: Sequence[tuple[tuple[tuple[str, int], ...], Series]],
) -> None:
    """Binary-COPY samples, built with numpy rather than a row at a time.

    Each part is ``(keys, (stamps, values))``: its rows are the ``keys``
    (``("i8", run_pk)``, ``("i4", variable_id)``, ...) then a stamp and a
    value. Every field is a fixed size, so a part's rows are one structured
    array, written as its bytes.
    """
    with cur.copy(statement) as copy:
        copy.write(_COPY_HEADER)
        for keys, (stamps, values) in parts:
            fields = [("fields", ">i2")]
            for i, (kind, _) in enumerate(keys):
                fields += [(f"size{i}", ">i4"), (f"key{i}", ">" + kind)]
            fields += [("t_size", ">i4"), ("t", ">i8"), ("v_size", ">i4"), ("v", ">f8")]
            rows = np.empty(len(stamps), dtype=fields)
            rows["fields"] = len(keys) + 2
            for i, (kind, key) in enumerate(keys):
                rows[f"size{i}"] = int(kind[1:])
                rows[f"key{i}"] = key
            rows["t_size"] = 8
            rows["t"] = stamps.astype("datetime64[us]").astype("int64") - _PG_EPOCH_US
            rows["v_size"] = 8
            rows["v"] = values
            copy.write(rows.tobytes())
        copy.write(b"\xff\xff")


def _sample_arrays(label: str, value: Any) -> Series:
    """Check a timeseries' rows or ``Series``; return them as arrays."""
    if is_series(value):
        return checked_series(label, value)
    return rows_to_series(_samples(label, value))


def _copy(cur: psycopg.Cursor, statement: str, types: list[str], rows: Any) -> None:
    with cur.copy(statement) as copy:
        copy.set_types(types)
        for row in rows:
            copy.write_row(row)


def _samples(label: str, value: Any) -> list[Row]:
    """Check a timeseries' rows; a stamp given twice keeps its last value."""
    found: dict[datetime, float] = {}
    for when, sample in value:
        if sample is None:
            raise StorageError(f"Timeseries {label!r} has a row without a value.")
        try:
            number = float(sample)
        except (TypeError, ValueError):
            raise StorageError(
                f"Timeseries {label!r} has a value that isn't a number: {sample!r}."
            ) from None
        if not math.isfinite(number):
            raise StorageError(f"Can't store {sample!r} in timeseries {label!r}.")
        found[to_utc(when)] = number
    return list(found.items())


def _parquet(label: str, value: Any) -> bytes:
    if not isinstance(value, pl.DataFrame):
        raise StorageError(f"Table {label!r} records a polars DataFrame.")
    buffer = io.BytesIO()
    value.write_parquet(buffer)
    return buffer.getvalue()


def _record(item: tuple[Any, ...], rows: Mapping[int, list[Row]]) -> Record:
    vid, label, kind, value, name, data = item
    if kind == "timeseries":
        return Record(label, kind, rows=rows[vid])
    if kind == "table":
        return Record(label, kind, pl.read_parquet(io.BytesIO(data)))
    if kind == "file":
        return Record(label, kind, FileValue(name, bytes(data)))
    return Record(label, kind, value)


def _json(value: Any) -> Any:
    """Return ``value`` as it reads back from JSON (tuples become lists)."""
    try:
        return json.loads(json.dumps(value, allow_nan=False))
    except (TypeError, ValueError) as exc:
        raise StorageError(f"Can't store {value!r}: {exc}.") from None


def _no_study(name: str) -> StorageError:
    return StorageError(f"There is no study {name!r}.")


def _quote(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _escape_like(text: str) -> str:
    return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _scrub(text: str, secret: str | None) -> str:
    return text.replace(secret, "***") if secret else text
