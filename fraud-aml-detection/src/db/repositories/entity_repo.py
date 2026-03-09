"""Entity repository — KYC and risk profile queries."""
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.models import Entity


class EntityRepository:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def get_by_entity_id(self, entity_id: str) -> Entity | None:
        result = await self.session.execute(
            select(Entity).where(Entity.entity_id == entity_id)
        )
        return result.scalar_one_or_none()

    async def update_risk_score(self, entity_id: str, new_score: float) -> None:
        await self.session.execute(
            update(Entity)
            .where(Entity.entity_id == entity_id)
            .values(risk_score=new_score)
        )
        await self.session.flush()

    async def get_high_risk_entities(self, min_score: float = 0.7) -> list[Entity]:
        result = await self.session.execute(
            select(Entity).where(Entity.risk_score >= min_score)
        )
        return list(result.scalars().all())
