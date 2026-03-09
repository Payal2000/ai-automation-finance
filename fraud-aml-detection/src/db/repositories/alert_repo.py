"""Alert repository — individual alert creation and management."""
import uuid

from sqlalchemy.ext.asyncio import AsyncSession

from src.db.models import Alert


class AlertRepository:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def create(
        self,
        alert_type: str,
        severity: str,
        transaction_id: str,
        score: float,
        description: str,
        evidence: dict,
        rule_triggered: str,
        case_id: str | None = None,
    ) -> Alert:
        alert = Alert(
            id=uuid.uuid4(),
            alert_id=f"alert_{uuid.uuid4().hex[:12]}",
            alert_type=alert_type,
            severity=severity,
            score=score,
            transaction_id=transaction_id,
            case_id=case_id,
            description=description,
            evidence=evidence,
            rule_triggered=rule_triggered,
            status="OPEN",
        )
        self.session.add(alert)
        await self.session.flush()
        return alert

    async def link_to_case(self, alert_id: str, case_id: str) -> None:
        from sqlalchemy import update
        await self.session.execute(
            update(Alert).where(Alert.alert_id == alert_id).values(case_id=case_id)
        )
        await self.session.flush()
