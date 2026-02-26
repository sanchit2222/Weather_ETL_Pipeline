import logging
import threading
from contextlib import contextmanager
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker, Session

from app.config.settings import get_settings
from app.models.weather_record import Base

logger = logging.getLogger(__name__)
settings = get_settings()


class DatabaseClient:
    # Singleton PostgreSQL client; one connection pool shared for the process lifetime

    _instance = None
    _lock = threading.Lock()

    def __new__(cls):
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._engine = None
                    cls._instance._session_factory = None
                    cls._instance._connected = False
        return cls._instance

    def connect(self) -> None:
        # Opens the connection pool and creates tables if they don't exist
        if self._connected:
            logger.warning("DatabaseClient.connect() called but already connected. Skipping.")
            return

        logger.info(
            "Connecting to PostgreSQL",
            extra={"host": settings.db_host, "db": settings.db_name},
        )

        self._engine = create_engine(
            settings.database_url,
            pool_size=5,
            max_overflow=10,
            pool_pre_ping=True,  # drops dead connections before handing them out
            echo=False,
        )

        self._session_factory = sessionmaker(
            bind=self._engine,
            autocommit=False,
            autoflush=False,
        )

        Base.metadata.create_all(self._engine)

        self._connected = True
        logger.info("PostgreSQL connected and tables verified")

    @contextmanager
    def get_session(self):
        # Yields a session; rolls back and re-raises on any exception
        if not self._connected or self._session_factory is None:
            raise RuntimeError("DatabaseClient is not connected. Call connect() first.")

        session: Session = self._session_factory()

        try:
            yield session
        except Exception as e:
            session.rollback()
            logger.error(
                "Database session rolled back due to error",
                extra={"error": str(e)},
            )
            raise
        finally:
            session.close()

    def health_check(self) -> bool:
        # Pings the DB with SELECT 1
        try:
            with self._engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            return True
        except Exception as e:
            logger.error("Database health check failed", extra={"error": str(e)})
            return False

    def disconnect(self) -> None:
        # Disposes the connection pool cleanly on shutdown
        if self._engine:
            self._engine.dispose()
            self._connected = False
            logger.info("PostgreSQL connection pool closed")