"""
AsyncPostgresSaver lifecycle management.
Note: LangGraph's checkpoint-postgres requires psycopg3 driver (NOT asyncpg).
Both the SQLAlchemy ORM (asyncpg) and the checkpointer (psycopg3) point to the same DB.
"""
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver

from src.config.settings import settings


async def create_checkpointer() -> AsyncPostgresSaver:
    """
    Create and initialise the async Postgres checkpointer.
    Calling .setup() creates the langgraph_checkpoints table if it doesn't exist.
    """
    # Strip asyncpg/psycopg prefix variations; langgraph needs raw psycopg URL
    url = settings.POSTGRES_CHECKPOINT_URL
    # Remove SQLAlchemy-specific prefix if present
    url = url.replace("postgresql+psycopg://", "postgresql://")

    checkpointer = AsyncPostgresSaver.from_conn_string(url)
    await checkpointer.setup()
    return checkpointer
