"""Start, check and stop a local Postgres for the Postgres backend.

``flex-orch postgres start | status | stop | delete`` calls these. Each server
is a Docker Compose project, ``flexorch-pg-<name>``, running the
``postgres-compose.yml`` that ships with the package (TimescaleDB on Postgres
17, pinned by digest), with its data in the volume ``flexorch-pg-<name>_data``.
It's for a developer's machine or a single lab server; production runs the
compose file, or a managed Postgres, directly. Connecting
(:class:`~flexorchestrator.backend.postgres.PostgresBackend`) never starts one.

The password is the user's: ``FLEXORCH_DB_PASSWORD_FILE``,
``FLEXORCH_DB_PASSWORD``, ``PGPASSWORD`` or a matching ``~/.pgpass`` line. It's
needed only when the volume is first created, reaches compose only through
its environment, and is never generated, printed, logged or written down. A
throwaway server for tests can use ``trust`` instead, on 127.0.0.1 only.

It needs Docker Engine with the Compose plugin (``docker compose``).
"""

import json
import os
import shutil
import socket
import subprocess
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pydantic import SecretStr

from flexorchestrator.credentials import DBCredentials, credentials_from_env
from flexorchestrator.errors import StorageError

COMPOSE_FILE = Path(__file__).with_name("postgres-compose.yml")
"""pathlib.Path: The compose file every server runs."""
USER = "flexorch"
"""str: The server's role."""
DATABASE = "flexorch"
"""str: The server's database."""
PREFIX = "flexorch-pg-"
"""str: How a server's compose project is named."""
LOCAL = ("127.0.0.1", "localhost", "::1")


@dataclass(frozen=True)
class PostgresServer:
    """A local Postgres server and how to connect to it.

    Attributes:
        name: The server's name (``default`` unless another was given).
        project: Its compose project, ``flexorch-pg-<name>``.
        running: Whether it's up and healthy.
        url: How to connect, without a password; ``None`` unless running.
        port: The host port, or ``None``.
        listen: The host address it's published on, or ``None``.
        image: The image it runs, or ``None``.
        volume: The volume its data is in.
        has_data: Whether that volume exists (it outlives ``stop``).
        timescale: TimescaleDB's version, or ``None`` (plain Postgres, or not
            running).
    """

    name: str
    project: str
    running: bool
    url: str | None
    port: int | None
    listen: str | None
    image: str | None
    volume: str
    has_data: bool
    timescale: str | None = None


def start(
    name: str = "default",
    *,
    port: int | None = None,
    listen: str = "127.0.0.1",
    image: str | None = None,
    trust: bool = False,
    password: SecretStr | str | None = None,
    timeout: float = 180,
    environ: Mapping[str, str] | None = None,
) -> PostgresServer:
    """Start the server ``name``, or report it if it's already running.

    It waits until the server is healthy and its default store's tables exist.

    Args:
        name: Which server; several can run side by side.
        port: The host port: by default 5432 if it's free, else a free one;
            ``0`` for any free one.
        listen: The host address to publish on. Only 127.0.0.1 by default:
            ``0.0.0.0`` opens the server to the network.
        image: Another image, ``postgres:17`` for plain Postgres.
        trust: No password at all: for throwaway test servers on 127.0.0.1.
        password: The password, for developers and tests; scripts set it in
            the environment.
        timeout: Seconds to wait for the server.
        environ: Where the password is read from; ``os.environ`` by default.

    Returns:
        The running server.

    Raises:
        StorageError: If Docker Compose isn't there, ``trust`` is asked for
            on a non-local address, a new server has no password, or the
            server doesn't come up.
    """
    environ = os.environ if environ is None else environ
    if trust and listen not in LOCAL:
        raise StorageError(
            f"trust (no password) is only for a server on 127.0.0.1, not {listen!r}."
        )
    current = status(name)
    if current.running:
        return current
    port = _free_port(listen, 5432 if port is None else port)
    secret = None
    if not trust and not current.has_data:
        secret = _password(password, environ, port)
        if secret is None:
            raise StorageError(
                "A new Postgres server needs a password. Set PGPASSWORD (or "
                "FLEXORCH_DB_PASSWORD, FLEXORCH_DB_PASSWORD_FILE, or a line in "
                f"~/.pgpass for 127.0.0.1:{port}:{DATABASE}:{USER}) and run it "
                "again; it's never passed on the command line."
            )
    env = {
        **os.environ,
        "FLEXORCH_PG_PORT": str(port),
        "FLEXORCH_PG_LISTEN": listen,
        "FLEXORCH_PG_AUTH": "trust" if trust else "scram-sha-256",
    }
    if image:
        env["FLEXORCH_PG_IMAGE"] = image
    if secret is not None:
        env["POSTGRES_PASSWORD"] = secret
    _compose(
        name, ["up", "-d", "--wait", "--wait-timeout", str(int(timeout))], env, secret
    )
    found = status(name)
    if not found.running:
        raise StorageError(f"Postgres server {name!r} didn't come up healthy.")
    from flexorchestrator.backend.postgres import PostgresBackend

    if secret is None and not trust:  # an existing volume: the password it has
        secret = _password(password, environ, found.port)
    login = DBCredentials(USER, SecretStr(secret) if secret else None)
    backend = PostgresBackend(found.url, credentials=login, environ=environ)
    backend.close()
    return status(name)


def status(name: str = "default") -> PostgresServer:
    """Return the server ``name``, running or not."""
    project = PREFIX + name
    volume = f"{project}_data"
    has_data = _docker(["volume", "inspect", volume], check=False).returncode == 0
    found = _container(name)
    if found is None:
        return PostgresServer(
            name, project, False, None, None, None, None, volume, has_data
        )
    running = found.get("State") == "running" and found.get("Health") in ("healthy", "")
    published = [
        p for p in found.get("Publishers") or [] if p.get("TargetPort") == 5432
    ]
    listen = published[0].get("URL") if published else None
    port = published[0].get("PublishedPort") if published else None
    host = "127.0.0.1" if listen in (None, "", "0.0.0.0", "::") else listen
    url = f"postgresql://{USER}@{host}:{port}/{DATABASE}" if running and port else None
    return PostgresServer(
        name,
        project,
        running,
        url,
        port,
        listen,
        found.get("Image"),
        volume,
        has_data,
        _timescale(name) if running else None,
    )


def stop(name: str = "default") -> PostgresServer:
    """Stop the server ``name``; its data stays in its volume."""
    if _container(name) is not None:
        _compose(name, ["stop"], dict(os.environ), None)
    return status(name)


def delete(name: str = "default") -> bool:
    """Remove the server ``name`` and its volume: every store in it is gone.

    Returns:
        Whether there was anything to remove.
    """
    before = status(name)
    if _container(name) is None and not before.has_data:
        return False
    _compose(name, ["down", "--volumes", "--remove-orphans"], dict(os.environ), None)
    return True


def _compose(
    name: str, args: list[str], env: Mapping[str, str], secret: str | None
) -> str:
    command = ["compose", "-p", PREFIX + name, "-f", str(COMPOSE_FILE), *args]
    result = _docker(command, env=env, check=False)
    if result.returncode:
        text = (result.stderr or result.stdout or "").strip()
        if secret:
            text = text.replace(secret, "***")
        raise StorageError(
            f"docker compose {args[0]} failed for Postgres server {name!r}: "
            f"{text[-2000:]}"
        )
    return result.stdout


def _docker(
    args: list[str], *, env: Mapping[str, str] | None = None, check: bool = True
) -> subprocess.CompletedProcess[str]:
    docker = shutil.which("docker")
    if docker is None:
        raise StorageError(
            "flex-orch postgres needs Docker Engine with the Compose plugin "
            "(`docker compose`); `docker` isn't on the PATH."
        )
    result = subprocess.run(
        [docker, *args],
        capture_output=True,
        text=True,
        env=dict(env) if env is not None else None,
        check=False,
    )
    if check and result.returncode:
        raise StorageError(f"docker {args[0]} failed: {result.stderr.strip()}")
    return result


def _container(name: str) -> dict[str, Any] | None:
    """Return ``docker compose ps`` for the server's ``db`` service, or ``None``."""
    result = _docker(
        [
            "compose",
            "-p",
            PREFIX + name,
            "-f",
            str(COMPOSE_FILE),
            "ps",
            "--all",
            "--format",
            "json",
        ],
        check=False,
    )
    if result.returncode:
        if "compose" in result.stderr and "is not a docker command" in result.stderr:
            raise StorageError(
                "flex-orch postgres needs the Docker Compose plugin "
                "(`docker compose`)."
            )
        return None
    text = result.stdout.strip()
    if not text:
        return None
    # Compose prints one JSON object per line (older versions, a JSON array).
    items = (
        json.loads(text)
        if text.startswith("[")
        else [json.loads(line) for line in text.splitlines() if line.strip()]
    )
    return next((item for item in items if item.get("Service") == "db"), None)


def _timescale(name: str) -> str | None:
    result = _docker(
        [
            "compose",
            "-p",
            PREFIX + name,
            "-f",
            str(COMPOSE_FILE),
            "exec",
            "-T",
            "db",
            "psql",
            "-U",
            USER,
            "-d",
            DATABASE,
            "-tAc",
            "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'",
        ],
        check=False,
    )
    if result.returncode:
        return None
    return result.stdout.strip() or None


def _free_port(listen: str, preferred: int) -> int:
    host = "127.0.0.1" if listen in ("0.0.0.0", "localhost") else listen
    for candidate in (preferred, 0):
        with socket.socket(socket.AF_INET6 if ":" in host else socket.AF_INET) as s:
            try:
                s.bind((host, candidate))
            except OSError:
                continue
            return s.getsockname()[1]
    raise StorageError(f"No free port on {listen}.")


def _password(
    given: SecretStr | str | None, environ: Mapping[str, str], port: int | None
) -> str | None:
    if given is not None:
        return given.get_secret_value() if isinstance(given, SecretStr) else given
    login = credentials_from_env(environ)
    if login.password is not None:
        return login.password.get_secret_value()
    if environ.get("PGPASSWORD"):
        return environ["PGPASSWORD"]
    return _pgpass(environ, "127.0.0.1", port)


def _pgpass(environ: Mapping[str, str], host: str, port: int | None) -> str | None:
    """Return the password of the first matching ``~/.pgpass`` line, or ``None``."""
    path = environ.get("PGPASSFILE")
    if not path:
        home = Path.home()
        path = (
            Path(environ.get("APPDATA", home)) / "postgresql" / "pgpass.conf"
            if os.name == "nt"
            else home / ".pgpass"
        )
    try:
        lines = Path(path).read_text(encoding="utf-8").splitlines()
    except OSError:
        return None
    wanted = [host, str(port or 5432), DATABASE, USER]
    for line in lines:
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        fields = _pgpass_fields(line)
        if len(fields) == 5 and all(
            f in ("*", w) or (w == "127.0.0.1" and f == "localhost")
            for f, w in zip(fields[:4], wanted, strict=True)
        ):
            return fields[4]
    return None


def _pgpass_fields(line: str) -> list[str]:
    fields, current, escaped = [], [], False
    for char in line:
        if escaped:
            current.append(char)
            escaped = False
        elif char == "\\":
            escaped = True
        elif char == ":":
            fields.append("".join(current))
            current = []
        else:
            current.append(char)
    fields.append("".join(current))
    return fields
