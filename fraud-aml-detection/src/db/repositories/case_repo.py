"""Case repository — fraud/AML case lifecycle management."""
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.models import Case


PRIORITY_MAP = {"LOW": 8, "MEDIUM": 5, "HIGH": 3, "CRITICAL": 1}
# Regulatory SLA deadlines from case creation
SLA_HOURS_MAP = {"LOW": 72, "MEDIUM": 48, "HIGH": 24, "CRITICAL": 4}


class CaseRepository:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def create(
        self,
        transaction_id: str,
        account_id: str,
        risk_level: str,
        case_type: str,
        status: str,
        thread_id: str,
        summary: str = "",
    ) -> Case:
        now = datetime.now(timezone.utc)
        case = Case(
            id=uuid.uuid4(),
            case_id=f"case_{uuid.uuid4().hex[:12]}",
            case_type=case_type,
            risk_level=risk_level,
            status=status,
            priority=PRIORITY_MAP.get(risk_level, 5),
            account_id=account_id,
            primary_tx_id=transaction_id,
            assigned_agent="SYSTEM",
            langgraph_thread_id=thread_id,
            summary=summary,
            opened_at=now,
            sla_deadline=now + timedelta(hours=SLA_HOURS_MAP.get(risk_level, 48)),
        )
        self.session.add(case)
        await self.session.flush()
        return case

    async def update_status(
        self,
        case_id: str,
        status: str,
        reviewer_id: str | None = None,
        reviewer_notes: str | None = None,
        final_decision: str | None = None,
        sar_id: str | None = None,
    ) -> None:
        values: dict = {"status": status}
        if reviewer_id:
            values["reviewer_id"] = reviewer_id
        if reviewer_notes:
            values["reviewer_notes"] = reviewer_notes
        if final_decision:
            values["final_decision"] = final_decision
        if sar_id:
            values["sar_id"] = sar_id
            values["sar_filed_at"] = datetime.now(timezone.utc)
        if status == "CLOSED":
            values["closed_at"] = datetime.now(timezone.utc)

        await self.session.execute(
            update(Case).where(Case.case_id == case_id).values(**values)
        )
        await self.session.flush()

    async def get_by_thread_id(self, thread_id: str) -> Case | None:
        result = await self.session.execute(
            select(Case).where(Case.langgraph_thread_id == thread_id)
        )
        return result.scalar_one_or_none()

    async def get_open_critical(self) -> list[Case]:
        result = await self.session.execute(
            select(Case).where(
                Case.risk_level == "CRITICAL",
                Case.status.in_(["ACTIVE", "UNDER_REVIEW"]),
            )
        )
        return list(result.scalars().all())
