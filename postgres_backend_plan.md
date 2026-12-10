# Plan: a minimal Postgres backend

## Goal

A fast, small storage backend on Postgres with TimescaleDB for the general
store's live data (see "Does TimescaleDB help us?"); it still runs on plain
Postgres. It sits beside the memory and files backends and passes the same
contract tests. It stores:

- studies, runs and their records (results, specs, fitted parameters);
- datasets, as SignalFrames with sparse flags, and **appends** to an existing
  dataset (for example new files from a logging drive);
- a general store of raw streams (`store_streams`), the way Acquirium's general
  store works.

Not in scope: QUDT mapping, units checked by a resolver, SPARQL, the graph,
property URIs as linked data, or anything else specific to Acquirium. Units
are stored as text (`source_unit`), the same way the memory and files backends
store them today. The Acquirium backend stays, as an option.

**Default backend: files.** This is a change. Today `Orchestrator()` and the
CLI without `--files` start a managed local Acquirium in `.flexorch`.
- New behaviour: `Orchestrator()` with no backend uses
  `FileBackend(".flexorch/files")`, and the CLI does the same.
- Acquirium and Postgres are chosen explicitly:
  `Orchestrator(acquirium_url=...)`, `Orchestrator(data_dir=..., db=...)`,
  `Orchestrator(postgres=...)`, or `--acquirium-url`, `--db` and `--postgres`
  on the CLI.
- No backcompat before 0.1: an existing `.flexorch` Acquirium store is not
  read by default. You open it by passing `data_dir=` explicitly.


## As built (deviations from this plan)

- **Tests use a schema per test**, `t_<uuid>`, in one database per test run.
  They don't use a database per test. Each store is a schema anyway
  (`PostgresBackend(url, schema=...)`), so this tests the same thing without
  needing `CREATE DATABASE` rights.
- **The compose file is package data**, `src/flexorchestrator/postgres-compose.yml`,
  so `flex-orch postgres` works from an installed package. There is no
  `deploy/postgres/` folder.
- **`drop_stream_data` is a per-stream `DELETE ... WHERE t < before`**. It
  doesn't use `drop_chunks`, which drops whole chunks for every stream at
  once, not one source's streams. `drop_chunks` stays an option for a
  store-wide retention policy later.

## Prior art: is there something to inherit?

Nothing implements our interface. We take the pieces under it.

| Candidate | Verdict |
|---|---|
| **psycopg 3** (binary `COPY`) | **Use.** It was the fastest Python path into a hypertable in [a trillion-row TimescaleDB load benchmark](https://aliramadhan.me/blog/posts/trillion-rows/). It is the only new dependency (`psycopg[binary]`, `psycopg_pool`), as the optional extra `[postgres]`. |
| **TimescaleDB** | **Use when present, never require.** Hypertables (Apache-2.0) for the sample tables. Compression is TSL, so it's opt-in (see Licensing). On plain Postgres the same schema works with ordinary tables ([editions](https://www.tigerdata.com/docs/about/latest/timescaledb-editions)). |
| SQLAlchemy / pandas `to_sql` | No. An ORM layer we don't need, and `to_sql` does row-by-row inserts, no faster than psycopg in the benchmark. |
| [ArcticDB](https://github.com/man-group/ArcticDB) | No. The closest idea (a versioned DataFrame store), but it stores to S3 or LMDB only, not Postgres. Its BSL license needs a commercial agreement for production or business use ([licensing FAQ](https://docs.arcticdb.io/6.26.0/licensing/)). |
| pgcopy, [pycopg](https://github.com/alkimya/pycopg), [timescaledb-parallel-copy](https://github.com/timescale/timescaledb-parallel-copy) | No. psycopg 3 already speaks binary COPY. pycopg is a thin wrapper with a single maintainer. parallel-copy is a CLI for CSV files. |
| MLflow-style tracking stores | No. Same study, run and value shape, but metrics are stored one row per insert, which is too slow for timeseries. |

## Licensing: no limits on academic or commercial use

| Package | License | Academic / commercial use | Note |
|---|---|---|---|
| PostgreSQL (server) | [PostgreSQL License](https://www.postgresql.org/about/licence/) (permissive, like BSD/MIT) | Free, no conditions beyond keeping the notice | Hosted services are allowed too. |
| psycopg 3, psycopg-binary | [LGPL-3.0-only](https://www.psycopg.org/license/) | Free | We import it unmodified as a pip dependency, so our own code stays under its own license. LGPL obligations apply only if we change or vendor psycopg. A container image that ships it should keep its license file, which pip installs anyway. |
| psycopg-pool | [LGPL-3.0-only](https://pypi.org/project/psycopg-pool/) | Free | Same as psycopg. |
| libpq, OpenSSL 3 (bundled in the psycopg-binary wheel) | PostgreSQL License, Apache-2.0 | Free | Checked in the installed wheel: `psycopg_binary.libs` holds libpq, libssl and libcrypto. |
| TimescaleDB core: hypertables, chunks, retention | Apache-2.0 | Free | |
| TimescaleDB compression, continuous aggregates | [Timescale License (TSL)](https://github.com/timescale/timescaledb/blob/main/tsl/LICENSE-TIMESCALE) | Free to self-host, internally or inside a product | **Restriction:** it can't be used to run a database-as-a-service, meaning reselling TimescaleDB itself as a hosted database. A product that only uses it, like ours, is allowed ([summary](https://www.tigerdata.com/legal/licenses)). |

Because of the TSL row, the backend **needs only the Apache-2.0 parts** (and
for now, none of Timescale; see "Does TimescaleDB help us?"):
- A hypertable for `stream_sample`, using Apache-2.0 features only.
- Compression is opt-in (`compression=True`) and off by default. A deployment
  that turns it on accepts the TSL. The docs say so in one line.
- Nothing in the code depends on a TSL feature, so plain Postgres or
  Timescale in Apache-only mode is always a complete setup.

If LGPL is ever a problem, for example for a vendor that bans it outright,
there are two permissive drivers:
- **asyncpg** (Apache-2.0): binary COPY and fast, but async-only, so it needs
  a sync wrapper;
- **pg8000** (BSD-3): pure Python, but slower, with text COPY only.

I'd stay on psycopg: it's the standard sync driver, and LGPL doesn't limit
use.

What we reuse from this repo:
- `connection.py`'s `DBCredentials` and its rules: no password in a URL, and
  libpq `PG*` variables and `~/.pgpass`;
- `LocalStreams`' reference format and validation;
- `align` / `to_rows`;
- the sparse-flag dataset layout in `data.py`;
- the whole contract test suite.

## Schema

One schema, `flexorch`, with a `schema_version` row. Before 0.1 a version
mismatch raises "recreate the database"; there are no migrations.

```sql
study    (id serial PK, name text UNIQUE)
variable (id serial PK, study_id FK, label text, role text, kind text,
          unit text, metadata jsonb, UNIQUE (study_id, label))
run      (id bigserial PK, run_id text UNIQUE, study_id FK, status text,
          metadata jsonb, started timestamptz, finished timestamptz, error text)
value    (run_id FK, variable_id FK, value jsonb, PK (run_id, variable_id))   -- scalar, json, table
file     (run_id FK, variable_id FK, name text, data bytea, PK (run_id, variable_id))
sample   (run_id bigint, variable_id int, t timestamptz, v float8,
          PK (variable_id, run_id, t))                                       -- hypertable on t

source        (id serial PK, name text UNIQUE)
stream        (id serial PK, source_id FK, stream_name text, label text,
               property_uri text, unit text, source_unit text, properties jsonb,
               UNIQUE (source_id, stream_name))
stream_sample (stream_id int, t timestamptz, v float8, PK (stream_id, t))    -- hypertable on t
```

- **Narrow samples, one row per (series, time).** Appends, windowed reads and
  merge or replace map directly onto SQL. Timescale compression (segment by
  `variable_id, run_id` or `stream_id`, order by `t`) stores them columnar
  anyway, when compression is turned on (TSL, opt-in). A row per series holding arrays would write faster but makes
  appends and windows awkward, so I don't recommend it.
- `run_id` is the public text id; the integer key is internal. Deletes cascade
  from `run` and `study`.
- Metadata filters (`runs(study, metadata=...)`) use a GIN index on `jsonb`.
- `find_streams(text)`: `ILIKE` on label and `stream_name`. `sparql_select`
  raises `StorageError`, as `LocalStreams` does.

## Writes: fast and atomic

- `record_many` is one transaction. Samples go through binary
  `COPY sample (...) FROM STDIN`; values and files go through `executemany`.
  If anything fails, the run has nothing half-written.
- Stream writes: `COPY` into a temporary table, then:
  - `overlap="keep"` (default): `INSERT ... ON CONFLICT (stream_id, t) DO NOTHING`;
  - `overlap="replace"`: `INSERT ... ON CONFLICT DO UPDATE`;
  - `overlap="error"`: count the conflicts first, and roll back if there are
    any;
  - `replace=True`: delete the stream's samples, then insert, in one
    transaction.
- `define_study` and `declare`: `INSERT ... ON CONFLICT DO NOTHING`, then
  compare shapes. The existing "declared differently" error stays.
- A connection pool, one per process. Ray workers each open their own; nothing
  is shared across a fork.
- Reads: one query per call, `WHERE variable_id = ANY(...)`, returned through
  `COPY ... TO STDOUT` (binary) for large series.

## Appending to a dataset (new, on every backend)

Today a dataset is one finished run, and `replace=True` re-stores the whole
thing. New:

```python
orch.append_data("plant_log", new_frame)                     # overlap="keep": re-import is a no-op
orch.append_data("plant_log", new_frame, overlap="error")    # refuse any overlap
orch.append_data("plant_log", new_frame, overlap="replace")  # new data wins
```

The same `overlap=` option, with the same default, goes on `store_streams`, so
datasets and the general store follow one rule.
- This changes `store_streams`. Today new samples win at a stored timestamp,
  which is what `"replace"` will mean; `"keep"` becomes the default.
- `replace=True` keeps its meaning on both: wipe the whole dataset or stream,
  then store.

### What counts as overlap

Overlap means **the same timestamp**, not overlapping time ranges.
- New rows before the start (a backfill), after the end, or between stored
  rows (say 00:30 between hourly 00:00 and 01:00) are never overlap; they
  merge in time order.
- Overlap is checked on whole rows: a new row whose timestamp is already
  stored overlaps, whatever its columns hold.

### The three policies

| `overlap=` | At a timestamp already stored | Use it for |
|---|---|---|
| `"keep"` (default) | The stored row stays and the new one is dropped. `StoredData` reports how many rows were skipped. | Syncing from a logging drive, or a live driver resending after a reconnect: running it again adds only the new rows, so it's idempotent. |
| `"error"` | Nothing is written. `StorageError` names how many rows overlap and the first and last. | When a repeat is a mistake (the same file imported twice, an export window that ran a day too long) and you want to hear about it. |
| `"replace"` | The new row's values **and flags** replace the stored row's, for every column in the new frame. Columns the new frame doesn't have keep their stored values. | Re-cleaning or correcting a window: read it, clean it with flex-signal, and append it back. |

Details of `"replace"`:
- A NaN in the new frame at a stored timestamp becomes a gap. That's
  "replace" taken literally; to fill only the gaps, clean the frame first.
- Stored flags at replaced rows are deleted before the new sparse flags are
  written. Otherwise an old `OUT_OF_RANGE` would survive under a corrected
  value.

### Other checks, all before anything is written

- **Columns.**
  - The new frame may have a subset of the stored columns. At new rows the
    missing columns are gaps, so they get the gap flag row the sparse layout
    keeps.
  - A column the dataset doesn't have raises an error. Re-store the dataset
    to add a column.
- **Units.** They must match the stored `source_unit` text. A different unit
  raises an error; there's no conversion.
- **Timezone.** It must be timezone-aware, or naive and taken as UTC, the
  same as `store_data`.

### What is written

The new value samples and sparse flag rows go into **the same run**, and the
manifest is updated:
- `rows`, `start` and `end`;
- the `flags` list (the union);
- each stream's metadata: the stored value, unless the new frame's
  differs, in which case it raises;
- `history`: one entry is added, `{"step": "append", "rows": n, "start", "end",
  "overlap": policy, "at": now}`, followed by any entries of the new frame's
  history that aren't already stored.

Writes are atomic: samples and the manifest go in one transaction on
Postgres, and in a temporary write that's renamed into place on files. A
second appender waits:
- on Postgres, for a row lock on the run (`SELECT ... FOR UPDATE`);
- on files, for the backend lock.

Replacing a whole dataset is still `store_data(..., replace=True)`.

This needs one new backend method, `extend_run(run_id, values, *,
replace_window=None)`, which writes to a finished run. Memory and files
implement it too, so all three behave alike and the contract tests cover it.
Flags being sparse (the change still in your working tree) is what makes
appends cheap.

## Does TimescaleDB help us?

Some, not much, and not yet. Our access pattern decides it:
- **writes:** whole series per run, in one `COPY`;
- **reads:** a series by `(variable, run)` or `(stream)`, whole or in a time
  window;
- **deletes:** by run or by study, never by age.

A plain Postgres table with the primary key `(variable_id, run_id, t)` serves
all of that as a single index range scan.

| Timescale feature | License | Helps us? |
|---|---|---|
| Hypertable chunking by time | Apache | **Little.** Its big wins are insert speed once the indexes outgrow memory (billions of rows) and dropping old data by whole chunk. We delete by run, which cuts across chunks, so the drop benefit doesn't apply. |
| `time_bucket()` downsampling (hourly means over a year of 1-minute data) | Apache | **Yes, for long streams.** But plain SQL (`date_bin()`, Postgres 14+) does the same for our sizes. |
| Compression (columnar, often 10–20× smaller) | TSL, opt-in | **Yes:** the one real win, for years of logger streams in the general store. |
| Retention policies, continuous aggregates | Apache / TSL | No: we don't expire data or keep rollups. |

Costs:
- **A second image and extension.** Updates are tied to Timescale's
  Postgres versions.
- **Planning overhead on small queries,** because a query has to consider
  every chunk.
- **Unique indexes** must include `t`; ours already do.

**Live data changes the answer, for the general store only.** Drivers
streaming plant data in as it arrives make `stream_sample` an append-only
table that grows forever: many small inserts at the newest time, and reads
that mostly ask for "the last N hours". That is exactly Timescale's case.

| Need of live ingestion | Plain Postgres | Timescale |
|---|---|---|
| Inserts stay fast after years | The primary-key index grows without limit; inserts slow once it outgrows memory. | Each chunk (say 7 days) has its own small index, and the newest is always hot. **Apache.** |
| "Last 24 h" reads | An index scan, fine. | Skips old chunks entirely. **Apache.** |
| Storage for years of 1 s to 1 min data | Uncompressed, about 40–50 bytes per row. | Compressed after N days, often 10–20× smaller. **TSL** (free to self-host). |
| Dropping raw data older than X | `DELETE` is slow and bloats the table. | `drop_chunks` is instant. **Apache.** |
| Dashboard rollups | A query each time. | Continuous aggregates. **TSL.** |

Datasets, results and runs don't change: they are written once per run and
read per run, so they stay on plain tables either way.

**Decision: Timescale from phase 1.**
1. **Image:** compose and the tests run the `timescale/timescaledb` image,
   pinned by digest (a Postgres 17 tag).
2. **Schema setup:** `CREATE EXTENSION IF NOT EXISTS timescaledb`, then
   `create_hypertable('stream_sample', 't', chunk_time_interval => INTERVAL
   '7 days')`.
   - `sample` (datasets and results) stays a plain table. It's read and
     deleted by run, which time chunks don't help.
3. **Apache features on by default:** chunks, skipping old chunks on reads,
   and `drop_chunks` for an explicit `orch.drop_stream_data(source,
   before=...)`.
4. **Compression is opt-in:** `PostgresBackend(..., compress_after="30
   days")` adds a compression policy, segmented by `stream_id` and ordered by
   `t`. It's TSL: free to self-host, but not to resell as a hosted database.
5. **Plain Postgres still works.** Managed services like AWS RDS don't offer
   Timescale, so without the extension the same tables are plain.
   `drop_stream_data` then does a `DELETE`, and `compress_after` raises
   "needs TimescaleDB". This is one `if` at setup and one in
   `drop_stream_data`, not a second code path. CI tests both images.

## Live data: drivers that feed the general store

The plan doesn't build drivers yet; it keeps the store ready for them.
- **One write method, made for repeated small batches.**
  `orch.store_streams(source, frame)` with `overlap="keep"`. A driver can
  resend a batch after a reconnect and nothing doubles up: `INSERT ... ON
  CONFLICT DO NOTHING`.
- **Resuming.** `orch.stream_end(source, stream) -> datetime | None`
  (`max(t)`, served from the index) tells a restarted driver where to pick
  up.
- **Batching is the driver's job.** It buffers, for example every 10 s or
  every 1,000 samples, and writes one `COPY` per flush. A sample per insert
  would spend its time on round trips. The backend documents the
  recommended flush.
- **Many writers.** Each driver writes its own streams over its own pooled
  connection. Rows from different streams never conflict, so drivers don't
  block each other, and readers never block writers (MVCC).
- **Registration is idempotent.** A driver registers its streams on every
  start, through the same `register_streams`. A unit change on a stream that
  has samples raises, as `LocalStreams` does today.
- **Later, if a client wants push.** Postgres `LISTEN/NOTIFY` on new samples
  per source, so a dashboard can follow live data without polling. Not in
  this plan.
- **On the files backend** this all works through the same API, but it's
  for a single process, not a shared live store. The docs say so: shared
  live data means Postgres.

## Connecting

```python
PostgresBackend("postgresql://flex@db:5432/flexorch")        # password from PGPASSWORD / ~/.pgpass
connect(postgres="postgresql://flex@db/flexorch")             # Connection, as for Acquirium
```

- Same credential rules as `connect(db=...)`: a password in the URL raises.
  `DBCredentials` is for tests only. The password is never logged.
- The CLI gets `--postgres URL`, beside `--files`.

### `flex-orch postgres start | status | stop`: a local database in one command

This is a thin wrapper over `deploy/postgres/docker-compose.yml`, in the
spirit of `flex-orch acquirium start`. It is for a developer's machine or a
single lab server; production runs compose, or a managed Postgres, directly.

```console
$ export PGPASSWORD=...            # or a line in ~/.pgpass; never a flag
$ flex-orch postgres start
{"running": true, "url": "postgresql://flexorch@127.0.0.1:5432/flexorch",
 "timescale": "2.x", "volume": "flexorch-pg-default"}
$ flex-orch --postgres postgresql://flexorch@127.0.0.1:5432/flexorch run ...
$ flex-orch postgres status
$ flex-orch postgres stop          # container stopped, data kept in the volume
```

| Option | Default | Meaning |
|---|---|---|
| `--name N` | `default` | The compose project (`flexorch-pg-N`) and volume. Several local databases can coexist. |
| `--port P` | `5432`, or the next free port | The host port. The chosen port is printed in the URL. |
| `--listen ADDR` | `127.0.0.1` | Local-only by default. Exposing it to the network (`0.0.0.0`) is a deliberate choice. |
| `--image I` | the pinned Timescale image | For example `postgres:17`, to run the plain fallback. |

Behaviour:
- **The password comes from the user,** from `PGPASSWORD`, `FLEXORCH_DB_PASSWORD`
  or `~/.pgpass`. The wrapper passes it to compose through the environment
  only. It never generates, prints, logs or writes it. With none set,
  `start` fails and says how to set one.
- **It waits** for the health check (`up -d --wait`), then connects once to
  create the schema. When it returns, the database is ready to use.
- **`start` is idempotent:** if the project is already running, it reports
  it. `stop` keeps the volume.
- **Deleting data is explicit:** `flex-orch postgres delete --name N`
  refuses without `--yes` and names the volume it would remove.
- **Docker Engine only.** If `docker compose version` fails, the message
  says Docker Engine with the Compose plugin is needed. There's no fallback
  to Desktop or Podman.
- **Python API:** the same logic lives in `flexorchestrator.pg_service`
  (`start`, `status`, `stop`, `delete`), returning dataclasses. The test
  fixture uses it with a random project name and port, and its own password
  from the environment, so tests and the CLI share one implementation.
- **`Orchestrator(postgres=url)` never starts a container.** Starting a
  database is a command the user runs, not a side effect of connecting.
  This differs from today's managed Acquirium, and it keeps connecting
  cheap and predictable.
- `deploy/postgres/docker-compose.yml`: the `timescale/timescaledb` image, pinned
  (see Tests), with the password from the environment. Docker Engine only.

## Tests and benchmark

### The test server: a fixture starts compose

`deploy/postgres/docker-compose.yml` serves both deployment and tests:
- the `timescale/timescaledb` image (a Postgres 17 tag), pinned by digest.
  `FLEXORCH_TEST_PG_IMAGE` swaps in the official `postgres:17` image to test
  the plain-Postgres fallback;
- a health check (`pg_isready`);
- a named volume;
- the password from `POSTGRES_PASSWORD` in the environment, never in the
  file.

`conftest.py` gets a session fixture, `postgres_server`:
1. If `FLEXORCH_TEST_PG` names a server, use it. That's for developers who
   already run one.
2. Otherwise, if `docker compose version` works, start the stack under its
   own project name, so it never touches a developer's real stack:
   `docker compose -p flexorch-test-<random> up -d --wait`.
   - The port is a free host port the fixture picks.
   - The password is random per session. It's passed to compose through the
     environment and to the backend through `DBCredentials`, and never
     printed or written to disk.
3. Otherwise, skip the Postgres tests with the reason "no Docker Engine".
4. At session end, `docker compose ... down -v`: the container and its
   volume go.

Each test gets **its own database**: `CREATE DATABASE t_<uuid>` from a
template that already holds the schema, which takes milliseconds. It's
dropped afterwards. Tests can run in parallel (`-n auto`) with no shared
state, unlike the shared Acquirium.

Markers:
- `BACKEND_TIERS["postgres"] = "postgres"` adds a new tier marker,
  `postgres`. The `backend` and `orch_backend` fixtures add the Postgres
  parameter, so every contract and orchestrator-backend test runs on it with
  no new test code.
- `on_acquirium` becomes `on_server`, which also adds Postgres. Stream and
  dataset tests then run on both servers.

### CI

A new job in `.github/workflows/ci.yml`:

```yaml
  postgres:
    name: postgres (${{ matrix.image }})
    needs: lint
    runs-on: ubuntu-latest        # Docker Engine is preinstalled; Windows runners have no Linux containers
    timeout-minutes: 30
    strategy:
      fail-fast: false
      matrix:
        image: [timescale, plain]  # the fallback must keep working
    env:
      FLEXORCH_TEST_PG_IMAGE: ${{ matrix.image == 'plain' && 'postgres:17' || '' }}
    steps:
      - uses: actions/checkout@v4
      - uses: mamba-org/setup-micromamba@v2
        with:
          environment-file: environment-dev.yml
          cache-environment: true
      - run: docker compose version
      - run: pytest -m postgres -n auto -p no:cacheprovider
```

- It uses the same fixture as a developer, so there's no separate
  `services:` setup to drift out of sync with compose.
- The image is pulled each run (about 150 MB) unless we add a cache step
  later.
- The Windows `component` job skips Postgres (no Docker there), so Postgres
  runs only on Linux in CI. The backend has no OS-specific code, so I think
  that's acceptable; a local run on Windows covers it there.
- `psycopg[binary,pool]` goes into `environment-dev.yml` and the
  `[postgres]` extra.
- **Benchmark:** extend the scratch benchmark into
  `benchmarking/bench_backends.py`. It fills 30 studies, then:
  - stores, replaces and reads 20 columns × 4,380 rows;
  - stores and reads 105k rows × 2 columns;
  - makes 10 appends of 1 day each.

  It runs on files and Postgres, with Acquirium as the reference.
  - Target: a dataset store under 1 s and a 105k-row column read under 0.3 s.
  - Acquirium today: 8.2 s for the 20 × 4,380 store.

## Phases

1. **Core:** the compose stack (Timescale image), `pg_service` with
   `flex-orch postgres start|status|stop|delete`, the test fixture built on
   it, and the CI job; the schema with `stream_sample` as a hypertable; studies, runs,
   `record_many`, `records`, deletes. The contract tests pass on both images.
2. **Benchmark and tune:** indexes, COPY batch size, pool size, chunk
   interval.
3. **General store:** the `StreamStore` methods. `test_streams.py` passes on
   Postgres.
4. **Append:** `extend_run` on all backends, `append_data`, tests including
   flags and history.
5. **Live-data readiness:** `overlap=` on `store_streams`, `stream_end`,
   `drop_stream_data`, the opt-in `compress_after`, and a benchmark of
   1,000-sample batches arriving every second for many streams. No drivers
   yet.
6. **Connect, CLI, deploy and docs:** `docs/explanation/storage.md`, the
   reference docs, CHANGELOG, a tutorial note.

About 600 lines for the backend, the size of `files.py`. Phases 1–3 are
independent of phase 4.

## Decisions

Settled:
- **Default backend:** files. This is a change from today's managed
  Acquirium (see Goal).
- **Test server:** a fixture starts compose, and CI runs a `postgres` job
  that uses the same fixture.
- **Overlap:** `"keep"` is the default; `"error"` and `"replace"` are
  options. This applies to `append_data` and `store_streams` alike.
- **Timescale from phase 1:** `stream_sample` is a hypertable from the
  start. The plain-Postgres fallback stays and is tested in CI. Compression
  is opt-in (TSL).

- **Local start wrapper:** `flex-orch postgres start|status|stop|delete`,
  local-only by default, with a password the user sets.

Nothing is open. The plan is ready to build from phase 1 when you say so.
