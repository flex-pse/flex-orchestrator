"""A Postgres login: where it comes from, and a DSN that never holds it.

Both Postgres stores use these: an Acquirium on Postgres
(:mod:`flexorchestrator.connection`) and the Postgres backend
(:class:`~flexorchestrator.backend.PostgresBackend`). This module imports neither, so
the Postgres backend doesn't pull in Acquirium.
"""

import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

from pydantic import SecretStr

from flexorchestrator.errors import StorageError


@dataclass(frozen=True)
class DBCredentials:
    """A Postgres login, for developers and tests; scripts use the environment.

    Attributes:
        user: The role; ``None`` leaves it to the URL or libpq (``PGUSER``).
        password: The password; ``None`` leaves it to libpq (``PGPASSWORD``,
            ``~/.pgpass``).
    """

    user: str | None = None
    password: SecretStr | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        """Keep a plain-string password as a :class:`~pydantic.SecretStr`."""
        if isinstance(self.password, str):
            object.__setattr__(self, "password", SecretStr(self.password))


def credentials_from_env(environ: Mapping[str, str] | None = None) -> DBCredentials:
    """Read the Postgres login from the environment.

    ``FLEXORCH_DB_PASSWORD_FILE`` (a secret file) wins over
    ``FLEXORCH_DB_PASSWORD``. ``FLEXORCH_DB_USER`` names the role. Whatever is
    left unset falls to libpq: the URL, ``PGUSER``, ``PGPASSWORD`` and
    ``~/.pgpass``.

    Raises:
        StorageError: If the secret file can't be read.
    """
    environ = os.environ if environ is None else environ
    user = environ.get("FLEXORCH_DB_USER") or None
    secret_file = environ.get("FLEXORCH_DB_PASSWORD_FILE")
    if secret_file:
        try:
            password = Path(secret_file).read_text(encoding="utf-8").rstrip("\r\n")
        except OSError as exc:
            raise StorageError(
                f"Can't read FLEXORCH_DB_PASSWORD_FILE ({secret_file}): {exc.strerror}."
            ) from None
        return DBCredentials(user, SecretStr(password))
    password = environ.get("FLEXORCH_DB_PASSWORD")
    return DBCredentials(user, SecretStr(password) if password else None)


def postgres_dsn(db: str, user: str | None = None) -> str:
    """Return the conninfo DSN for ``db``, with ``user`` if given.

    The DSN never holds a password; libpq gets that from ``PGPASSWORD``.

    Raises:
        ValueError: If ``db`` holds a password or isn't a valid DSN (the message
            doesn't repeat ``db``).
    """
    import psycopg
    from psycopg.conninfo import conninfo_to_dict, make_conninfo

    try:
        params = conninfo_to_dict(db)
    except psycopg.ProgrammingError:
        raise ValueError("db isn't a valid Postgres URL or conninfo string.") from None
    if "password" in params:
        raise ValueError(
            "Don't put the password in db=; set FLEXORCH_DB_PASSWORD_FILE (or "
            "FLEXORCH_DB_PASSWORD, or libpq's PGPASSWORD / ~/.pgpass) instead."
        )
    return make_conninfo(db, **({"user": user} if user else {}))


def redact(dsn: str) -> str:
    """Return ``user@host:port/db`` for a DSN, without any secret.

    A DSN without a user shows libpq's: ``PGUSER`` from the process
    environment.
    """
    from psycopg.conninfo import conninfo_to_dict

    params = conninfo_to_dict(dsn)
    user = params.get("user") or os.environ.get("PGUSER", "")
    host = params.get("host") or "localhost"
    return f"{user}@{host}:{params.get('port') or 5432}/{params.get('dbname', '')}"
