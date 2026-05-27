from typing import AsyncGenerator

from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.settings import get_settings

settings = get_settings()

engine = create_async_engine(settings.DATABASE_URL, pool_size=10, max_overflow=5)

# expire_on_commit=False prevents DetachedInstanceError when accessing model
# attributes after session.commit() in async context (D-10)
AsyncSessionLocal = async_sessionmaker(engine, expire_on_commit=False)


async def get_db() -> AsyncGenerator[AsyncSession, None]:
    async with AsyncSessionLocal() as session:
        yield session
