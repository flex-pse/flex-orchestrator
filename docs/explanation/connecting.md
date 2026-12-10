# Connecting to a store

An {class}`~flexorchestrator.Orchestrator` works on one store. The arguments
you pass pick it:

| Store | Arguments | Notes |
| --- | --- | --- |
| files | none (the default), or a {class}`~flexorchestrator.backend.FileBackend` | A folder on disk, `.flexorch/files` by default. No server. |
| Postgres | `postgres="postgresql://flexorch@127.0.0.1:5432/flexorch"` | Our own Postgres (TimescaleDB) backend. Fast, shared by several processes, and made for data that keeps arriving. |
| local Acquirium | `data_dir=".flexorch"` | A managed Acquirium with DuckDB in `data_dir`. No credentials. |
| Acquirium on Postgres | `db="postgresql://user@host/db"`, `data_dir=...` | A managed Acquirium whose timeseries and experiment ledger live in Postgres. The graph and artifact files stay in `data_dir`, which must persist. |
| remote Acquirium | `acquirium_url="http://acquirium:8000"` | An Acquirium that is already running and holds its own database secret. |

```python
from flexorchestrator import Orchestrator

orch = Orchestrator()                                    # files, in .flexorch/files
orch = Orchestrator(postgres="postgresql://flexorch@127.0.0.1/flexorch")
orch = Orchestrator(data_dir=".flexorch")                # a local Acquirium
orch = Orchestrator(db="postgresql://flex@db/flex", data_dir="/srv/flexorch")
orch = Orchestrator(acquirium_url="http://acquirium:8000")
```

The command line takes the same choices as options: none, `--files`,
`--postgres`, `--data-dir`, `--db` or `--acquirium-url`.

## The Postgres backend

{class}`~flexorchestrator.backend.PostgresBackend` keeps every study, dataset
and general-store stream in plain Postgres tables. It needs the `postgres`
extra (`pip install "flex-orchestrator[postgres]"`, which installs psycopg).
When TimescaleDB is installed on the server, the general store's samples go
in a hypertable, which keeps writes fast as live data keeps arriving. Plain
PostgreSQL works too, without the hypertable.

`flex-orch postgres` runs a local server with Docker Compose. It uses the
pinned TimescaleDB image and keeps its data in a Docker volume:

```
export PGPASSWORD=...                      # or FLEXORCH_DB_PASSWORD(_FILE), ~/.pgpass
flex-orch postgres start [--name default] [--port 5432]
flex-orch postgres status                  # prints the URL to connect with
flex-orch postgres stop                    # the data is kept
flex-orch postgres delete --yes            # the data is removed
```

A new server's password comes from the same places as a login (below), never
from a flag. `start` listens on `127.0.0.1` unless `--listen` says otherwise.
Then:

```python
orch = Orchestrator(postgres="postgresql://flexorch@127.0.0.1:5432/flexorch")
```

`FLEXORCH_POSTGRES_URL` picks this store for the whole process. Each store is
a schema (`flexorch` by default), so one server can hold several:
`PostgresBackend(url, schema="lab_b")`. `compress_after="30 days"` turns on
TimescaleDB's native compression for older samples. That feature is under the
Timescale License, not Apache 2.0, so it stays off unless you ask for it.

## Choosing the store outside code

`FLEXORCH_ACQUIRIUM_URL` picks the remote mode for the whole process. A
container or host application sets it, and code that calls `Orchestrator()`
finds its Acquirium without any changes.

While the variable is set, the store isn't chosen in code. Passing `data_dir`,
`db` or a different `acquirium_url` raises `ValueError`, so a script can't
quietly write to a store other than the one the deployment chose. Passing the
same URL is allowed. Unset the variable to choose the store in code again.

`FLEXORCH_POSTGRES_URL` does the same for the Postgres backend: with it set,
`Orchestrator()` opens that Postgres store, and passing any Acquirium argument
raises `ValueError`. A `postgres=` argument takes precedence over it.

## Database credentials

Credentials never come from code. For the Postgres backend and an Acquirium on
Postgres, the login is taken from, in order:

1. `FLEXORCH_DB_PASSWORD_FILE`;
2. `FLEXORCH_DB_USER` and `FLEXORCH_DB_PASSWORD`;
3. libpq's own `PGUSER`, `PGPASSWORD` and `~/.pgpass`.

A URL with a password in it is refused. The password is never written to disk
or logged. A managed server gets it only in its process environment, and run
metadata records only the redacted `user@host:port/db`.

## A long-lived Acquirium

A managed Acquirium lives as long as the first process that opened its
`data_dir`. If it has to keep running between scripts, for its drivers or its
data processing, start it on its own:

```
flex-orch --data-dir .flexorch acquirium start [--config acquirium.toml]
flex-orch --data-dir .flexorch acquirium status
flex-orch --data-dir .flexorch acquirium stop
```

While it runs, every `Orchestrator(data_dir=".flexorch")` attaches to it and
leaves it running. `--config` serves your own `acquirium.toml`, drivers and
all. Set `FLEXORCH_START_ACQUIRIUM=0` to make scripts fail, instead of
starting a short-lived server, when it isn't running.

## A folder on disk

With no arguments, studies are kept in `.flexorch/files`. To use another
folder, pass a {class}`~flexorchestrator.backend.FileBackend`:

```python
from flexorchestrator import Orchestrator
from flexorchestrator.backend import FileBackend

with Orchestrator(FileBackend("runs")) as orch:
    ...
```

Everything else works the same, including Ray and export. Each result is
written when it's stored, so a crash loses only the task in progress. On the
command line, use `flex-orch --files runs ...`.

The limits:

- one process uses a folder at a time, though its threads can share it;
- there is no Acquirium query API (`orch.acquirium`);
- units aren't verified against Acquirium's unit registry.

Several processes that share a store, or a live driver that keeps adding
data, want the Postgres backend instead.

For unit tests there is also an in-memory
{class}`~flexorchestrator.backend.MemoryBackend`.
