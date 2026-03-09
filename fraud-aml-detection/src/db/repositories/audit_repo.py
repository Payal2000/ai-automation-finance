"""Audit log repository — append-only compliance trail."""
import uuid

from sqlalchemy.ext.asyncio import AsyncSession

from src.db.models import AuditLog


class AuditRepository:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def append(
        self,
        event_type: str,
        actor: str = "SYSTEM",
        transaction_id: str | None = None,
        case_id: str | None = None,
        entity_id: str | None = None,
        node_name: str | None = None,
        before_state: dict | None = None,
        after_state: dict | None = None,
        delta: dict | None = None,
        metadata: dict | None = None,
    ) -> AuditLog:
        entry = AuditLog(
            event_id=uuid.uuid4(),
            event_type=event_type,
            actor=actor,
            transaction_id=transaction_id,
            case_id=case_id,
            entity_id=entity_id,
            node_name=node_name,
            before_state=before_state,
            after_state=after_state,
            delta=delta,
            metadata_=metadata or {},
        )
        self.session.add(entry)
        await self.session.flush()
        return entry

    async def append_bulk(self, entries: list[dict]) -> None:
        """Bulk-insert audit trail entries from state.audit_trail."""
        for e in entries:
            await self.append(
                event_type=e.get("node", "GRAPH_NODE_EXECUTED"),
                actor="SYSTEM",
                transaction_id=e.get("transaction_id"),
                case_id=e.get("case_id"),
                node_name=e.get("node"),
                delta=e,
            )
