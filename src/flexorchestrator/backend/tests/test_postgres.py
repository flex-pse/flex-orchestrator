"""What only the Postgres backend has: its schema, TimescaleDB, its login rules.

The storage contract itself runs on Postgres in ``test_contract.py``.
"""

import uuid
from datetime import UTC, datetime, timedelta

import pytest

from flexorchestrator import pg_service
from flexorchestrator.errors import StorageError

psycopg = pytest.importorskip("psycopg")
pytest.importorskip("psycopg_pool")

from flexorchestrator.backend.postgres import PostgresBackend  # noqa: E402
from flexorchestrator.connection import DBCredentials  # noqa: E402


@pytest.fixture
def pg(request, postgres_url):
    """Open a backend on a fresh schema; dropped afterwards."""
    opened = []

    def open_backend(schema=None, **kwargs):
        backend = PostgresBackend(
            postgres_url,
            schema=schema or f"t_{uuid.uuid4().hex[:12]}",
            credentials=DBCredentials(),
            pool_size=1,
            **kwargs,
        )
        opened.append(backend)
        return backend

    yield open_backend
    for backend in opened:
        try:
            backend.drop_schema()
        except StorageError:
            pass  # already dropped


@pytest.mark.unit
def test_a_password_in_the_url_is_refused():
    with pytest.raises(ValueError, match="password"):
        PostgresBackend("postgresql://flexorch:secret@127.0.0.1/flexorch")


@pytest.mark.postgres
def test_stream_samples_are_a_hypertable_with_timescale(pg):
    backend = pg()
    with backend._cursor() as cur:
        cur.execute(
            (
                "SELECT count(*) FROM timescaledb_information.hypertables"
                " WHERE hypertable_schema = %s AND hypertable_name = 'stream_sample'"
                if backend.timescale
                else "SELECT 0"
            ),
            (backend.schema,) if backend.timescale else None,
        )
        (count,) = cur.fetchone()
    assert count == (1 if backend.timescale else 0)


@pytest.mark.postgres
def test_reopening_a_store_keeps_it(pg):
    schema = f"t_{uuid.uuid4().hex[:12]}"
    first = pg(schema)
    first.define_study("s")
    first.close()
    assert pg(schema).has_study("s")


@pytest.mark.postgres
def test_a_store_of_another_version_is_refused(pg):
    backend = pg()
    with backend._cursor() as cur:
        cur.execute("UPDATE meta SET value = '99' WHERE key = 'schema_version'")
    with pytest.raises(StorageError, match="version '99'.*no migrations"):
        pg(backend.schema)


@pytest.mark.postgres
def test_compression_needs_timescale_and_is_opt_in(pg):
    plain = pg()
    if plain.timescale is None:
        with pytest.raises(StorageError, match="needs TimescaleDB"):
            pg(compress_after="30 days")
        return
    with plain._cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM timescaledb_information.jobs"
            " WHERE hypertable_schema = %s AND proc_name = 'policy_compression'",
            (plain.schema,),
        )
        assert cur.fetchone()[0] == 0  # off by default
    compressed = pg(compress_after="30 days")
    with compressed._cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM timescaledb_information.jobs"
            " WHERE hypertable_schema = %s AND proc_name = 'policy_compression'",
            (compressed.schema,),
        )
        assert cur.fetchone()[0] == 1


@pytest.mark.postgres
def test_samples_survive_compression(pg):
    """Writes and reads work on compressed chunks (TimescaleDB only)."""
    if pg().timescale is None:
        pytest.skip("plain Postgres has no compression")
    backend = pg(compress_after="1 day")
    backend.register_streams("meter", [{"stream_name": "flow"}])
    old = datetime(2024, 1, 1, tzinfo=UTC)
    rows = [(old + timedelta(minutes=i), float(i)) for i in range(2000)]
    backend.write_stream_rows("meter", {"flow": rows})
    with backend._cursor() as cur:
        cur.execute(
            "SELECT compress_chunk(c, if_not_compressed => true)"
            " FROM show_chunks(%s::regclass) c",
            (f'"{backend.schema}".stream_sample',),
        )
    ref = backend.stream_ref("meter", "flow")
    assert backend.stream_rows(ref) == rows
    backend.write_stream_rows("meter", {"flow": [(old, -1.0)]}, overlap="replace")
    assert backend.stream_rows(ref, end=old) == [(old, -1.0)]


@pytest.mark.postgres
def test_a_batch_after_the_end_and_one_into_it_both_keep_what_is_stored(pg):
    """New samples past every stream's end go straight in; the rest are checked."""
    backend = pg()
    backend.register_streams("meter", [{"stream_name": "a"}, {"stream_name": "b"}])
    t0 = datetime(2025, 1, 1, tzinfo=UTC)
    stamps = [t0 + timedelta(seconds=i) for i in range(6)]
    first = {"a": [(t, 1.0) for t in stamps[:3]], "b": [(t, 1.0) for t in stamps[:2]]}
    assert backend.write_stream_rows("meter", first) == {"a": 3, "b": 2}
    # After both ends: the direct path.
    later = {"a": [(stamps[3], 2.0)], "b": [(stamps[2], 2.0)]}
    assert backend.write_stream_rows("meter", later) == {"a": 1, "b": 1}
    # "a" overlaps and "b" doesn't: the whole batch is checked.
    mixed = {"a": [(stamps[3], 3.0), (stamps[4], 3.0)], "b": [(stamps[5], 3.0)]}
    assert backend.write_stream_rows("meter", mixed) == {"a": 1, "b": 1}
    a, b = (backend.stream_ref("meter", n) for n in "ab")
    assert backend.stream_rows(a) == [(t, 1.0) for t in stamps[:3]] + [
        (stamps[3], 2.0),
        (stamps[4], 3.0),
    ]
    assert backend.stream_rows(b) == [(stamps[0], 1.0), (stamps[1], 1.0)] + [
        (stamps[2], 2.0),
        (stamps[5], 3.0),
    ]
    with pytest.raises(StorageError, match="already stored"):
        backend.write_stream_rows("meter", mixed, overlap="error")


@pytest.mark.postgres
def test_a_write_that_fails_leaves_nothing(pg):
    backend = pg()
    backend.define_study("s")
    backend.declare("s", "a", role="output", kind="timeseries")
    backend.declare("s", "b", role="output", kind="timeseries")
    run_id = backend.start_run("s", {})
    when = datetime(2025, 1, 1, tzinfo=UTC)
    with pytest.raises(StorageError):
        backend.record_many(run_id, {"a": [(when, 1.0)], "b": [(when, "x")]})
    backend.finish_run(run_id)
    assert backend.records("s", run_id) == []


@pytest.mark.postgres
def test_the_repr_and_errors_hold_no_secret(postgres_url):
    backend = PostgresBackend(
        postgres_url,
        schema=f"t_{uuid.uuid4().hex[:12]}",
        credentials=DBCredentials(password="not-the-real-one"),
    )
    try:
        assert "not-the-real-one" not in repr(backend)
        assert "not-the-real-one" not in backend.target
    finally:
        backend.drop_schema()


# The start wrapper: what it checks before it touches Docker.


@pytest.mark.unit
def test_trust_is_only_for_a_local_server():
    with pytest.raises(StorageError, match="only for a server on 127.0.0.1"):
        pg_service.start("x", listen="0.0.0.0", trust=True)


@pytest.mark.unit
def test_a_new_server_needs_a_password(monkeypatch, tmp_path):
    blank = pg_service.PostgresServer(
        "x", "flexorch-pg-x", False, None, None, None, None, "v", False
    )
    monkeypatch.setattr(pg_service, "status", lambda name: blank)
    environ = {"PGPASSFILE": str(tmp_path / "none")}
    with pytest.raises(StorageError, match="needs a password") as caught:
        pg_service.start("x", port=55432, environ=environ)
    assert "127.0.0.1:55432:flexorch:flexorch" in str(caught.value)


@pytest.mark.unit
def test_the_password_comes_from_the_environment_or_pgpass(tmp_path):
    pgpass = tmp_path / "pgpass"
    pgpass.write_text(
        "# comment\nother:5432:flexorch:flexorch:no\n"
        "localhost:5433:*:flexorch:pa\\:ss\n",
        encoding="utf-8",
    )
    environ = {"PGPASSFILE": str(pgpass)}
    assert pg_service._password(None, environ, 5433) == "pa:ss"
    assert pg_service._password(None, environ, 5432) is None
    assert pg_service._password(None, {**environ, "PGPASSWORD": "pg"}, 5433) == "pg"
    found = {**environ, "FLEXORCH_DB_PASSWORD": "fx", "PGPASSWORD": "pg"}
    assert pg_service._password(None, found, 5433) == "fx"
    assert pg_service._password("given", found, 5433) == "given"
