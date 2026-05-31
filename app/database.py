"""
Database configuration and session management.

This module sets up async SQLAlchemy engine and session factory.
The get_db dependency is used in FastAPI routes to inject database sessions.
This ensures proper connection pooling and session cleanup after each request.
"""

from typing import AsyncGenerator
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    create_async_engine,
    async_sessionmaker,
)
from sqlalchemy.orm import DeclarativeBase

from app.config import settings


# Create async engine with connection pooling
print("DATABASE URL:", settings.database_url)

engine = create_async_engine(
    settings.database_url,
    echo=settings.debug,  # Log SQL queries in debug mode
    future=True,
    pool_pre_ping=True,  # Test connections before using them
    pool_size=20,
    max_overflow=0,
)

# Create async session factory
async_session = async_sessionmaker(
    engine,
    class_=AsyncSession,
    expire_on_commit=False,  # Don't expire objects after commit
)


class Base(DeclarativeBase):
    """
    Declarative base for all ORM models.
    
    All database models should inherit from this class.
    Example:
        class User(Base):
            __tablename__ = "users"
    """
    pass


async def get_db() -> AsyncGenerator[AsyncSession, None]:
    """
    Dependency to get database session for FastAPI routes.
    
    Usage in routes:
        @router.get("/")
        async def get_data(db: AsyncSession = Depends(get_db)):
            result = await db.execute(select(Model))
    
    Yields:
        AsyncSession: Database session that auto-commits and closes
    """
    async with async_session() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()


async def init_db():
    """
    Initialize database tables.
    
    Call this once at application startup to create all tables
    defined in models that inherit from Base.
    
    Handles existing tables gracefully - if a table already exists, it's skipped.
    """
    async with engine.begin() as conn:
        try:
            # Create all tables that don't already exist
            await conn.run_sync(Base.metadata.create_all)
        except Exception as e:
            # Log the error but don't fail startup if tables already exist
            if "duplicate key value" in str(e) or "already exists" in str(e):
                print(f"⚠️  Tables already exist (this is OK): {e}")
            else:
                # Re-raise if it's a different error
                raise


async def close_db():
    """
    Close database connection pool.
    
    Call this when application shuts down.
    """
    await engine.dispose()
