"""Dedicated SQLite Repository Layer for Forward Tracking Data.

Provides thread-safe, transactional CRUD operations for:
- Signal evaluations (SignalEvaluation)
- Portfolio paper trades (PaperTrade: FILTERED and BASELINE)
- Forward tracking domain records (ForwardTrackedRecord)
- Simulation settings (SimulationSettings)

Integrates with SQLAlchemy 2.0 ORM models, enforcing SQLite foreign keys,
WAL mode, busy timeout, unique constraints, and strict transaction boundaries.
"""

from __future__ import annotations

import logging
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Generator, Mapping, Sequence

from sqlalchemy import Engine, func, select
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import Session, joinedload, sessionmaker

from src.database import (
    Base,
    create_db_engine,
    create_session_factory,
    init_db,
    session_scope,
    verify_connection_pragmas,
)
from src.database_models import (
    PORTFOLIO_TYPE_BASELINE,
    PORTFOLIO_TYPE_FILTERED,
    PaperTrade,
    SchemaMigration,
    SignalEvaluation,
    SimulationSettings,
    models_to_record,
    record_to_models,
)
from src.forward_tracking import (
    ForwardTrackedRecord,
    TRACKING_STATUS_ACTIVE,
    TRACKING_STATUS_EXPIRED,
    TRACKING_STATUS_PENDING,
    TRACKING_STATUS_REJECTED,
    TRACKING_STATUS_RESOLVED,
)

logger = logging.getLogger(__name__)


# ==============================================================================
# Repository Exceptions
# ==============================================================================

class RepositoryError(Exception):
    """Base exception for repository operations."""
    pass


class EntityNotFoundError(RepositoryError):
    """Raised when a requested entity cannot be found by its identifier."""
    pass


class DuplicateEntityError(RepositoryError):
    """Raised when an operation violates unique or primary key constraints."""
    pass


class IntegrityViolationError(RepositoryError):
    """Raised when a database constraint (foreign key or check) is violated."""
    pass


class TransactionError(RepositoryError):
    """Raised when a database transaction fails."""
    pass


# ==============================================================================
# Repository Implementation
# ==============================================================================

class ForwardTrackingRepository:
    """Dedicated SQLite repository layer for forward tracking, paper trades, and settings.

    Encapsulates all persistence logic, query construction, relationship loading,
    and domain-to-ORM mapping with explicit transaction ownership.
    """

    def __init__(
        self,
        engine_or_url: Engine | str | Path | None = None,
        *,
        session_factory: sessionmaker[Session] | None = None,
        session: Session | None = None,
        auto_init_schema: bool = True,
    ) -> None:
        """Initialize repository with an engine, connection string, session factory, or bound session.

        Args:
            engine_or_url: Engine instance, SQLite path, or connection URL. Defaults to project standard.
            session_factory: Optional pre-configured sessionmaker.
            session: Optional pre-existing Session. When provided, the repository operates
                     within the caller's active session without committing or closing externally.
            auto_init_schema: When True, ensures database schema tables exist idempotently.
        """
        self._bound_session: Session | None = session

        if session is not None:
            bind = session.get_bind()
            if isinstance(bind, Engine):
                self._engine: Engine | None = bind
            else:
                self._engine = None
            self._session_factory: sessionmaker[Session] | None = session_factory
        else:
            if isinstance(engine_or_url, Engine):
                self._engine = engine_or_url
            elif engine_or_url is not None:
                self._engine = create_db_engine(engine_or_url)
            else:
                self._engine = create_db_engine()

            if auto_init_schema and self._engine is not None:
                Base.metadata.create_all(bind=self._engine)

            self._session_factory = session_factory or create_session_factory(self._engine)

    @property
    def engine(self) -> Engine:
        """Active SQLAlchemy engine."""
        if self._engine is None:
            raise RepositoryError("Repository is bound to a session without an accessible Engine.")
        return self._engine

    @property
    def session_factory(self) -> sessionmaker[Session]:
        """Active sessionmaker factory."""
        if self._session_factory is None:
            raise RepositoryError("Repository has no configured sessionmaker factory.")
        return self._session_factory

    # --------------------------------------------------------------------------
    # Transaction Management Helpers
    # --------------------------------------------------------------------------

    @contextmanager
    def transaction(self) -> Generator[Session, None, None]:
        """Provide an explicit transactional session scope.

        If the repository is bound to a caller session, yields that session directly.
        Otherwise, yields a new session managed by session_scope (auto-commit on clean exit,
        auto-rollback on exception, auto-close).
        """
        if self._bound_session is not None:
            yield self._bound_session
        else:
            with session_scope(self.session_factory) as session:
                yield session

    @contextmanager
    def _read_session(self, session: Session | None = None) -> Generator[Session, None, None]:
        """Provide a read session. Does not commit."""
        if session is not None:
            yield session
        elif self._bound_session is not None:
            yield self._bound_session
        else:
            s = self.session_factory()
            try:
                yield s
            finally:
                s.close()

    @contextmanager
    def _write_session(self, session: Session | None = None) -> Generator[Session, None, None]:
        """Provide a write session.

        If session is provided, yields it without committing (caller owns transaction).
        Otherwise, delegates to session_scope for atomic commit/rollback.
        """
        if session is not None:
            yield session
        elif self._bound_session is not None:
            yield self._bound_session
        else:
            with session_scope(self.session_factory) as s:
                yield s

    def _handle_integrity_error(self, err: IntegrityError, context: str) -> None:
        """Translate SQLAlchemy IntegrityError into repository domain exceptions."""
        msg = str(err).lower()
        if "unique constraint failed" in msg or "primary key" in msg:
            raise DuplicateEntityError(f"{context}: Duplicate entity violates unique/primary key: {err}") from err
        if "foreign key constraint failed" in msg:
            raise IntegrityViolationError(f"{context}: Foreign key constraint violation: {err}") from err
        if "check constraint failed" in msg:
            raise IntegrityViolationError(f"{context}: Check constraint violation: {err}") from err
        raise IntegrityViolationError(f"{context}: Database integrity violation: {err}") from err

    # --------------------------------------------------------------------------
    # Signal Evaluations
    # --------------------------------------------------------------------------

    def create_evaluation(
        self,
        evaluation: SignalEvaluation,
        *,
        session: Session | None = None,
    ) -> SignalEvaluation:
        """Insert a new SignalEvaluation entity.

        Raises:
            DuplicateEntityError: If signal_id already exists.
            IntegrityViolationError: If constraint check fails.
        """
        with self._write_session(session) as s:
            existing = s.scalar(
                select(SignalEvaluation.signal_id).where(
                    SignalEvaluation.signal_id == evaluation.signal_id
                )
            )
            if existing is not None:
                raise DuplicateEntityError(
                    f"SignalEvaluation with signal_id '{evaluation.signal_id}' already exists."
                )

            s.add(evaluation)
            try:
                s.flush()
            except IntegrityError as err:
                self._handle_integrity_error(err, f"SignalEvaluation '{evaluation.signal_id}'")

            return evaluation

    def get_evaluation(
        self,
        signal_id: str,
        *,
        session: Session | None = None,
    ) -> SignalEvaluation | None:
        """Retrieve a SignalEvaluation by primary key, eagerly loading child trades."""
        with self._read_session(session) as s:
            return s.scalar(
                select(SignalEvaluation)
                .options(joinedload(SignalEvaluation.trades))
                .where(SignalEvaluation.signal_id == signal_id)
            )

    def list_evaluations(
        self,
        *,
        symbol: str | None = None,
        timeframe: str | None = None,
        is_approved: bool | None = None,
        offset: int = 0,
        limit: int | None = None,
        session: Session | None = None,
    ) -> list[SignalEvaluation]:
        """List SignalEvaluations with deterministic ordering and bounded pagination.

        Ordered by candle_close_time DESC, signal_id ASC.
        """
        if offset < 0:
            raise ValueError(f"Offset must be non-negative, got {offset}")

        stmt = select(SignalEvaluation).options(joinedload(SignalEvaluation.trades))

        if symbol is not None:
            stmt = stmt.where(SignalEvaluation.symbol == symbol)
        if timeframe is not None:
            stmt = stmt.where(SignalEvaluation.timeframe == timeframe)
        if is_approved is not None:
            stmt = stmt.where(SignalEvaluation.is_approved == is_approved)

        stmt = stmt.order_by(
            SignalEvaluation.candle_close_time.desc(),
            SignalEvaluation.signal_id.asc(),
        )

        if offset > 0:
            stmt = stmt.offset(offset)
        if limit is not None:
            stmt = stmt.limit(max(1, int(limit)))

        with self._read_session(session) as s:
            return list(s.scalars(stmt).unique().all())

    def count_evaluations(self, *, session: Session | None = None) -> int:
        """Count total SignalEvaluations in the database."""
        with self._read_session(session) as s:
            count = s.scalar(select(func.count()).select_from(SignalEvaluation))
            return int(count or 0)

    # --------------------------------------------------------------------------
    # Paper Trades
    # --------------------------------------------------------------------------

    def get_paper_trade(
        self,
        signal_id: str,
        portfolio_type: str,
        *,
        session: Session | None = None,
    ) -> PaperTrade | None:
        """Retrieve an individual PaperTrade by (signal_id, portfolio_type)."""
        ptype = portfolio_type.upper().strip()
        with self._read_session(session) as s:
            return s.scalar(
                select(PaperTrade).where(
                    PaperTrade.signal_id == signal_id,
                    PaperTrade.portfolio_type == ptype,
                )
            )

    def list_paper_trades(
        self,
        *,
        portfolio_type: str | None = None,
        status: str | None = None,
        outcome: str | None = None,
        offset: int = 0,
        limit: int | None = None,
        session: Session | None = None,
    ) -> list[PaperTrade]:
        """List PaperTrades with deterministic ordering and bounded pagination.

        Ordered by signal_id ASC, portfolio_type ASC.
        """
        if offset < 0:
            raise ValueError(f"Offset must be non-negative, got {offset}")

        stmt = select(PaperTrade)

        if portfolio_type is not None:
            stmt = stmt.where(PaperTrade.portfolio_type == portfolio_type.upper().strip())
        if status is not None:
            stmt = stmt.where(PaperTrade.status == status)
        if outcome is not None:
            stmt = stmt.where(PaperTrade.outcome == outcome)

        stmt = stmt.order_by(PaperTrade.signal_id.asc(), PaperTrade.portfolio_type.asc())

        if offset > 0:
            stmt = stmt.offset(offset)
        if limit is not None:
            stmt = stmt.limit(max(1, int(limit)))

        with self._read_session(session) as s:
            return list(s.scalars(stmt).all())

    def create_paper_trade(
        self,
        trade: PaperTrade,
        *,
        session: Session | None = None,
    ) -> PaperTrade:
        """Insert an individual PaperTrade.

        Validates parent existence, unique constraint, and portfolio invariants.
        """
        ptype = trade.portfolio_type.upper().strip()
        trade.portfolio_type = ptype

        with self._write_session(session) as s:
            # Check parent signal evaluation
            parent = s.scalar(
                select(SignalEvaluation).where(SignalEvaluation.signal_id == trade.signal_id)
            )
            if parent is None:
                raise EntityNotFoundError(
                    f"Parent SignalEvaluation '{trade.signal_id}' does not exist for paper trade."
                )

            # Invariant: FILTERED trade for rejected candidate cannot be active/filled
            if ptype == PORTFOLIO_TYPE_FILTERED and not parent.is_approved:
                if trade.status == TRACKING_STATUS_ACTIVE or trade.fill_price is not None:
                    raise IntegrityViolationError(
                        f"Cannot create executed FILTERED trade for rejected candidate '{trade.signal_id}'."
                    )

            # Check uniqueness on (signal_id, portfolio_type)
            existing = s.scalar(
                select(PaperTrade.id).where(
                    PaperTrade.signal_id == trade.signal_id,
                    PaperTrade.portfolio_type == ptype,
                )
            )
            if existing is not None:
                raise DuplicateEntityError(
                    f"PaperTrade for signal '{trade.signal_id}' and portfolio '{ptype}' already exists."
                )

            s.add(trade)
            try:
                s.flush()
            except IntegrityError as err:
                self._handle_integrity_error(err, f"PaperTrade '{trade.signal_id}' ({ptype})")

            return trade

    def update_paper_trade(
        self,
        signal_id: str,
        portfolio_type: str,
        updates: Mapping[str, Any],
        *,
        session: Session | None = None,
    ) -> PaperTrade:
        """Explicitly update execution/accounting attributes of an existing PaperTrade.

        Enforces:
        - Never turn a rejected FILTERED trade into an active execution.
        - Check constraints on portfolio_type.
        """
        ptype = portfolio_type.upper().strip()

        with self._write_session(session) as s:
            trade = s.scalar(
                select(PaperTrade).where(
                    PaperTrade.signal_id == signal_id,
                    PaperTrade.portfolio_type == ptype,
                )
            )
            if trade is None:
                raise EntityNotFoundError(
                    f"PaperTrade '{signal_id}' ({ptype}) not found for update."
                )

            # Enforce rejected FILTERED invariant
            if ptype == PORTFOLIO_TYPE_FILTERED:
                parent = s.scalar(
                    select(SignalEvaluation).where(SignalEvaluation.signal_id == signal_id)
                )
                if parent is not None and not parent.is_approved:
                    target_status = updates.get("status", trade.status)
                    target_fill = updates.get("fill_price", trade.fill_price)
                    if target_status == TRACKING_STATUS_ACTIVE or target_fill is not None:
                        raise IntegrityViolationError(
                            f"Cannot activate or fill FILTERED trade for rejected candidate '{signal_id}'."
                        )


            # Apply explicit fields
            allowed_fields = {
                "status", "outcome", "fill_price", "fill_time_ms",
                "exit_price", "exit_time_ms", "gross_pnl", "fees_paid",
                "slippage_cost", "net_pnl", "r_multiple", "mfe_pct",
                "mae_pct", "bars_observed",
            }
            for k, v in updates.items():
                if k in allowed_fields:
                    setattr(trade, k, v)

            try:
                s.flush()
            except IntegrityError as err:
                self._handle_integrity_error(err, f"Update PaperTrade '{signal_id}' ({ptype})")

            return trade

    # --------------------------------------------------------------------------
    # Forward-Tracking Domain Records
    # --------------------------------------------------------------------------

    def get_record(
        self,
        signal_id: str,
        *,
        session: Session | None = None,
    ) -> ForwardTrackedRecord | None:
        """Retrieve a complete ForwardTrackedRecord reconstructed from ORM entities.

        Preserves 100% field parity including empty strings, nulls, and baseline counterfactuals.
        """
        with self._read_session(session) as s:
            evaluation = s.scalar(
                select(SignalEvaluation)
                .options(joinedload(SignalEvaluation.trades))
                .where(SignalEvaluation.signal_id == signal_id)
            )
            if evaluation is None:
                return None
            return models_to_record(evaluation)

    def list_records(
        self,
        *,
        symbol: str | None = None,
        timeframe: str | None = None,
        is_approved: bool | None = None,
        offset: int = 0,
        limit: int | None = None,
        session: Session | None = None,
    ) -> list[ForwardTrackedRecord]:
        """Retrieve all reconstructed domain records in deterministic order."""
        evaluations = self.list_evaluations(
            symbol=symbol,
            timeframe=timeframe,
            is_approved=is_approved,
            offset=offset,
            limit=limit,
            session=session,
        )
        return [models_to_record(e) for e in evaluations]

    def list_open_records(
        self,
        *,
        symbol: str | None = None,
        timeframe: str | None = None,
        session: Session | None = None,
    ) -> list[ForwardTrackedRecord]:
        """Retrieve domain records that have at least one open paper trade (PENDING_FILL or ACTIVE).

        Ordered deterministically by candle_close_time ASC, signal_id ASC.
        """
        open_statuses = (TRACKING_STATUS_PENDING, TRACKING_STATUS_ACTIVE)
        stmt = (
            select(SignalEvaluation)
            .join(SignalEvaluation.trades)
            .options(joinedload(SignalEvaluation.trades))
            .where(PaperTrade.status.in_(open_statuses))
            .distinct()
            .order_by(
                SignalEvaluation.candle_close_time.asc(),
                SignalEvaluation.signal_id.asc(),
            )
        )
        if symbol is not None:
            stmt = stmt.where(SignalEvaluation.symbol == symbol)
        if timeframe is not None:
            stmt = stmt.where(SignalEvaluation.timeframe == timeframe)

        with self._read_session(session) as s:
            evaluations = list(s.scalars(stmt).unique().all())
            return [models_to_record(e) for e in evaluations]

    def create_record(
        self,
        record: ForwardTrackedRecord,
        *,
        session: Session | None = None,
    ) -> ForwardTrackedRecord:
        """Insert a domain record with both FILTERED and BASELINE child trades in one transaction.

        Raises DuplicateEntityError if signal_id already exists.
        """
        with self._write_session(session) as s:
            existing = s.scalar(
                select(SignalEvaluation.signal_id).where(
                    SignalEvaluation.signal_id == record.signal_id
                )
            )
            if existing is not None:
                raise DuplicateEntityError(
                    f"ForwardTrackedRecord with signal_id '{record.signal_id}' already exists."
                )

            eval_model, f_trade, b_trade = record_to_models(record)
            s.add(eval_model)

            try:
                s.flush()
            except IntegrityError as err:
                self._handle_integrity_error(err, f"ForwardTrackedRecord '{record.signal_id}'")

            return models_to_record(eval_model, f_trade, b_trade)

    def update_record(
        self,
        record: ForwardTrackedRecord,
        *,
        session: Session | None = None,
    ) -> ForwardTrackedRecord:
        """Update an existing ForwardTrackedRecord and its child trades atomically."""
        with self._write_session(session) as s:
            eval_entity = s.scalar(
                select(SignalEvaluation)
                .options(joinedload(SignalEvaluation.trades))
                .where(SignalEvaluation.signal_id == record.signal_id)
            )
            if eval_entity is None:
                raise EntityNotFoundError(
                    f"ForwardTrackedRecord '{record.signal_id}' not found for update."
                )

            # Map target domain values
            new_eval, new_f, new_b = record_to_models(record)

            # Update evaluation columns
            for col in SignalEvaluation.__table__.columns:
                if col.name not in ("signal_id", "created_at_utc"):
                    setattr(eval_entity, col.name, getattr(new_eval, col.name))

            eval_entity.updated_at_utc = (
                record.updated_at_utc or datetime.now(timezone.utc).isoformat()
            )

            # Update child trades
            f_trade = next(
                (t for t in eval_entity.trades if t.portfolio_type == PORTFOLIO_TYPE_FILTERED), None
            )
            b_trade = next(
                (t for t in eval_entity.trades if t.portfolio_type == PORTFOLIO_TYPE_BASELINE), None
            )

            # Invariant: Rejected FILTERED signals must never activate or receive a fill
            if not eval_entity.is_approved:
                if new_f.status == TRACKING_STATUS_ACTIVE or new_f.fill_price is not None:
                    raise IntegrityViolationError(
                        f"Cannot activate or fill FILTERED trade for rejected candidate '{record.signal_id}'."
                    )

            # Invariant: Terminal states cannot be reverted to non-terminal states
            terminal_statuses = {TRACKING_STATUS_RESOLVED, TRACKING_STATUS_EXPIRED, TRACKING_STATUS_REJECTED}
            if f_trade is not None and f_trade.status in terminal_statuses:
                if new_f.status not in terminal_statuses and new_f.status != f_trade.status:
                    raise IntegrityViolationError(
                        f"Cannot revert terminal FILTERED trade '{record.signal_id}' from '{f_trade.status}' to '{new_f.status}'."
                    )
            if b_trade is not None and b_trade.status in terminal_statuses:
                if new_b.status not in terminal_statuses and new_b.status != b_trade.status:
                    raise IntegrityViolationError(
                        f"Cannot revert terminal BASELINE trade '{record.signal_id}' from '{b_trade.status}' to '{new_b.status}'."
                    )

            if f_trade is not None:
                for col in PaperTrade.__table__.columns:
                    if col.name not in ("id", "signal_id", "portfolio_type"):
                        setattr(f_trade, col.name, getattr(new_f, col.name))

            if b_trade is not None:
                for col in PaperTrade.__table__.columns:
                    if col.name not in ("id", "signal_id", "portfolio_type"):
                        setattr(b_trade, col.name, getattr(new_b, col.name))

            try:
                s.flush()
            except IntegrityError as err:
                self._handle_integrity_error(err, f"Update Record '{record.signal_id}'")

            return models_to_record(eval_entity, f_trade, b_trade)

    # --------------------------------------------------------------------------
    # Simulation Settings
    # --------------------------------------------------------------------------

    def get_simulation_settings(
        self,
        *,
        session: Session | None = None,
    ) -> SimulationSettings | None:
        """Retrieve the current active SimulationSettings."""
        with self._read_session(session) as s:
            return s.scalar(
                select(SimulationSettings).order_by(SimulationSettings.id.desc()).limit(1)
            )

    def update_simulation_settings(
        self,
        settings_data: Mapping[str, Any],
        *,
        session: Session | None = None,
    ) -> SimulationSettings:
        """Update existing SimulationSettings or insert initial row explicitly."""
        with self._write_session(session) as s:
            current = s.scalar(
                select(SimulationSettings).order_by(SimulationSettings.id.desc()).limit(1)
            )
            now_iso = datetime.now(timezone.utc).isoformat()

            if current is not None:
                for k, v in settings_data.items():
                    if hasattr(current, k) and k not in ("id",):
                        setattr(current, k, v)
                current.updated_at_utc = now_iso
                target = current
            else:
                merged = dict(settings_data)
                merged.setdefault("updated_at_utc", now_iso)
                target = SimulationSettings(**merged)
                s.add(target)

            try:
                s.flush()
            except IntegrityError as err:
                self._handle_integrity_error(err, "SimulationSettings")

            return target

    # --------------------------------------------------------------------------
    # Diagnostics & Lifecycle
    # --------------------------------------------------------------------------

    def verify_pragmas(self) -> dict[str, Any]:
        """Verify connection PRAGMAs on the underlying database engine."""
        return verify_connection_pragmas(self.engine)

    def check_foreign_keys(self, *, session: Session | None = None) -> list[Any]:
        """Run PRAGMA foreign_key_check and return any violations."""
        with self._read_session(session) as s:
            return list(s.connection().exec_driver_sql("PRAGMA foreign_key_check;").fetchall())

    def close(self) -> None:
        """Dispose underlying database engine connections if owned."""
        if self._engine is not None:
            self._engine.dispose()

    def __enter__(self) -> ForwardTrackingRepository:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()
