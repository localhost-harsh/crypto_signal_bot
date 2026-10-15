"""Database Foundation and SQLite Engine Factory.

Provides configurable SQLite engine creation, connection PRAGMA configuration
(foreign keys, busy timeout, WAL mode), DeclarativeBase, session factory,
transactional session context manager, and idempotent schema initialization.
"""

from __future__ import annotations

import logging
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Generator
from urllib.parse import urlparse

from sqlalchemy import Engine, create_engine, event
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker

logger = logging.getLogger(__name__)

DEFAULT_DB_FILENAME = "forward_tracking.db"


class Base(DeclarativeBase):
    """Declarative base class for all SQLAlchemy 2.0 ORM models."""
    pass


def get_default_db_path() -> Path:
    """Return the default SQLite database path relative to project root."""
    return Path(__file__).resolve().parent.parent / DEFAULT_DB_FILENAME


def _normalize_db_url(db_path_or_url: str | Path | None) -> str:
    """Convert path or database URL into a valid SQLAlchemy SQLite URL."""
    if db_path_or_url is None:
        target_path = get_default_db_path()
        target_path.parent.mkdir(parents=True, exist_ok=True)
        return f"sqlite:///{target_path.as_posix()}"

    str_val = str(db_path_or_url).strip()
    if str_val.startswith("sqlite://"):
        # Already a full SQLite URL (e.g. sqlite:///:memory: or sqlite:///path/to/db)
        return str_val

    if str_val in (":memory:", "file::memory:?cache=shared"):
        return f"sqlite:///{str_val}"

    target_path = Path(str_val).resolve()
    target_path.parent.mkdir(parents=True, exist_ok=True)
    return f"sqlite:///{target_path.as_posix()}"


def create_db_engine(
    db_path_or_url: str | Path | None = None,
    *,
    echo: bool = False,
    busy_timeout_ms: int = 5000,
    enable_wal: bool = True,
) -> Engine:
    """Create a configured SQLAlchemy 2.0 Engine for SQLite.

    Features:
    - Enforces SQLite foreign keys via PRAGMA foreign_keys = ON.
    - Sets a bounded busy timeout (default 5000ms) to safely arbitrate concurrent access.
    - Activates WAL (Write-Ahead Logging) mode on file-backed databases to prevent readers
      from blocking writers and vice versa.
    - Safe handling for in-memory databases where WAL mode is not applicable.
    """
    db_url = _normalize_db_url(db_path_or_url)
    is_memory = ":memory:" in db_url

    engine = create_engine(
        db_url,
        echo=echo,
        connect_args={"check_same_thread": False, "timeout": float(busy_timeout_ms) / 1000.0},
        pool_pre_ping=True,
    )

    @event.listens_for(engine, "connect")
    def _configure_sqlite_connection(dbapi_connection: Any, connection_record: Any) -> None:
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute("PRAGMA foreign_keys = ON;")
            cursor.execute(f"PRAGMA busy_timeout = {int(busy_timeout_ms)};")

            if enable_wal and not is_memory:
                try:
                    cursor.execute("PRAGMA journal_mode = WAL;")
                except Exception as wal_err:
                    logger.debug("Could not enable WAL mode: %s", wal_err)
        finally:
            cursor.close()

    return engine


def create_session_factory(engine: Engine) -> sessionmaker[Session]:
    """Create a thread-safe session factory bound to the given engine."""
    return sessionmaker(
        bind=engine,
        autoflush=False,
        autocommit=False,
        expire_on_commit=False,
    )


@contextmanager
def session_scope(
    session_factory_or_engine: sessionmaker[Session] | Engine | None = None,
) -> Generator[Session, None, None]:
    """Provide a transactional scope around a series of operations.

    Usage:
        with session_scope(engine) as session:
            session.add(record)
            # Automatic commit on clean block exit
            # Automatic rollback on unhandled exception
            # Session closed automatically in all cases
    """
    if session_factory_or_engine is None:
        engine = create_db_engine()
        factory = create_session_factory(engine)
    elif isinstance(session_factory_or_engine, Engine):
        factory = create_session_factory(session_factory_or_engine)
    else:
        factory = session_factory_or_engine

    session = factory()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def init_db(engine_or_url: Engine | str | Path | None = None) -> Engine:
    """Initialize database schema, creating any missing tables idempotently without resetting data."""
    # Import models here to ensure they are registered with Base.metadata
    import src.database_models  # noqa: F401

    if isinstance(engine_or_url, Engine):
        engine = engine_or_url
    else:
        engine = create_db_engine(engine_or_url)

    Base.metadata.create_all(bind=engine)
    logger.info("Database schema initialized successfully.")
    return engine


def verify_connection_pragmas(engine: Engine) -> dict[str, Any]:
    """Query connection PRAGMAs for verification and diagnostic testing."""
    results: dict[str, Any] = {}
    with engine.connect() as conn:
        fk_res = conn.exec_driver_sql("PRAGMA foreign_keys;").scalar()
        results["foreign_keys"] = bool(fk_res)

        to_res = conn.exec_driver_sql("PRAGMA busy_timeout;").scalar()
        results["busy_timeout"] = int(to_res) if to_res is not None else 0

        jm_res = conn.exec_driver_sql("PRAGMA journal_mode;").scalar()
        results["journal_mode"] = str(jm_res).upper() if jm_res is not None else ""

    return results
