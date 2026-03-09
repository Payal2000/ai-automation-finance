"""Transaction repository — CRUD operations for the transactions table."""
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.models import Transaction


class TransactionRepository:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def create(self, data: dict) -> Transaction:
        tx = Transaction(
            id=uuid.uuid4(),
            transaction_id=data["transaction_id"],
            account_id=data["account_id"],
            merchant_id=data["merchant_id"],
            amount=data["amount"],
            currency=data["currency"],
            payment_method=data["payment_method"],
            country_origin=data["country_origin"],
            country_dest=data["country_destination"],
            ip_address=data.get("ip_address"),
            device_fp=data.get("device_fingerprint"),
            raw_payload=data,
        )
        self.session.add(tx)
        await self.session.flush()
        return tx

    async def update_risk(
        self,
        transaction_id: str,
        risk_level: str,
        final_score: float,
        disposition: str,
        screener_signals: dict,
        aml_patterns: list[str],
        aml_score: float,
    ) -> None:
        result = await self.session.execute(
            select(Transaction).where(Transaction.transaction_id == transaction_id)
        )
        tx = result.scalar_one_or_none()
        if tx:
            tx.risk_level = risk_level
            tx.final_score = final_score
            tx.disposition = disposition
            tx.screener_signals = screener_signals
            tx.aml_patterns = aml_patterns
            tx.aml_score = aml_score
            tx.processed_at = datetime.now(timezone.utc)
            await self.session.flush()

    async def get_velocity_stats(
        self, account_id: str, hours: int = 24
    ) -> dict:
        """Count and sum of transactions for an account in the last N hours."""
        cutoff = datetime.now(timezone.utc) - timedelta(hours=hours)
        result = await self.session.execute(
            select(
                func.count(Transaction.id).label("tx_count"),
                func.avg(Transaction.amount).label("avg_amount"),
                func.sum(Transaction.amount).label("total_amount"),
            ).where(
                Transaction.account_id == account_id,
                Transaction.created_at >= cutoff,
            )
        )
        row = result.one()
        return {
            "tx_count": row.tx_count or 0,
            "avg_amount": float(row.avg_amount or 0),
            "total_amount": float(row.total_amount or 0),
            "window_hours": hours,
        }

    async def get_account_avg_amount(self, account_id: str, days: int = 30) -> float:
        """30-day rolling average transaction amount for an account."""
        cutoff = datetime.now(timezone.utc) - timedelta(days=days)
        result = await self.session.execute(
            select(func.avg(Transaction.amount)).where(
                Transaction.account_id == account_id,
                Transaction.created_at >= cutoff,
            )
        )
        avg = result.scalar()
        return float(avg) if avg else 0.0

    async def get_structuring_candidates(
        self, account_id: str, window_hours: int = 72
    ) -> dict:
        """
        Find sub-threshold cash deposits that may indicate structuring (smurfing).
        Threshold: $10,000 (CTR reporting threshold).
        """
        cutoff = datetime.now(timezone.utc) - timedelta(hours=window_hours)
        result = await self.session.execute(
            select(
                func.count(Transaction.id).label("count"),
                func.sum(Transaction.amount).label("total"),
            ).where(
                Transaction.account_id == account_id,
                Transaction.amount < 10000,
                Transaction.amount > 2000,
                Transaction.created_at >= cutoff,
            )
        )
        row = result.one()
        return {
            "sub_tx_count": row.count or 0,
            "total_amount": float(row.total or 0),
            "window_hours": window_hours,
        }

    async def get_last_transaction_location(self, account_id: str) -> dict | None:
        """Get the most recent transaction location for impossible-travel check."""
        result = await self.session.execute(
            select(Transaction.country_origin, Transaction.created_at)
            .where(Transaction.account_id == account_id)
            .order_by(Transaction.created_at.desc())
            .limit(1)
        )
        row = result.one_or_none()
        if not row:
            return None
        return {
            "country": row.country_origin,
            "timestamp": row.created_at.isoformat(),
        }
