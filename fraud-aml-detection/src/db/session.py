"""
Async SQLAlchemy engine and session factory.
Uses asyncpg driver (postgresql+asyncpg://).
"""
from contextlib import asynccontextmanager
from typing import AsyncGenerator

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from src.config.settings import settings

_engine = None
_session_factory = None


def init_engine(url: str | None = None):
    global _engine
    _engine = create_async_engine(
        url or settings.POSTGRES_URL,
        pool_size=10,
        max_overflow=20,
        pool_pre_ping=True,
        echo=settings.ENVIRONMENT == "development",
    )
    return _engine


def get_session_factory(engine=None):
    global _session_factory
    _session_factory = async_sessionmaker(
        bind=engine or _engine,
        class_=AsyncSession,
        expire_on_commit=False,
        autoflush=False,
        autocommit=False,
    )
    return _session_factory


@asynccontextmanager
async def get_session() -> AsyncGenerator[AsyncSession, None]:
    if _session_factory is None:
        init_engine()
        get_session_factory()
    async with _session_factory() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise
