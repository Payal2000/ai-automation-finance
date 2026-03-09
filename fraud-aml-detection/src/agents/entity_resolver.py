"""
Node 2: Entity Resolver
Fetches risk profiles for both account and merchant in parallel.
No LLM. Checks KYC status, PEP flag, sanctions, and historical risk score.
A missing entity (new customer) is treated as MEDIUM risk.
"""
import asyncio
from datetime import datetime, timezone

from langchain_core.runnables import RunnableConfig

from src.db.repositories.entity_repo import EntityRepository
from src.db.repositories.transaction_repo import TransactionRepository
from src.elk.logger import get_logger
from src.graph.state import EntityProfile, FraudAMLState


async def _build_profile(
    entity_id: str, entity_type: str, entity_repo: EntityRepository, tx_repo: TransactionRepository
) -> EntityProfile:
    entity = await entity_repo.get_by_entity_id(entity_id)

    if entity is None:
        # New / unknown entity — moderate risk by default
        return EntityProfile(
            entity_id=entity_id,
            entity_type=entity_type,
            kyc_status="UNKNOWN",
            risk_tier="MEDIUM",
            historical_risk_score=0.4,
            pep_match=False,
            sanctions_match=False,
            total_tx_30d=0,
            avg_amount_30d=0.0,
            country_exposure=[],
        )

    stats = await tx_repo.get_velocity_stats(entity_id, hours=720)  # 30 days

    return EntityProfile(
        entity_id=entity_id,
        entity_type=entity_type,
        kyc_status=entity.kyc_status,
        risk_tier=entity.risk_tier,
        historical_risk_score=entity.risk_score or 0.0,
        pep_match=entity.pep_flag or False,
        sanctions_match=entity.sanctions_flag or False,
        total_tx_30d=stats["tx_count"],
        avg_amount_30d=stats["avg_amount"],
        country_exposure=entity.country_exposure or [],
    )


async def run(state: FraudAMLState, config: RunnableConfig) -> dict:
    tx = state["transaction"]
    db_session = config["configurable"]["db_session"]
    logger = get_logger(__name__)

    entity_repo = EntityRepository(db_session)
    tx_repo = TransactionRepository(db_session)

    # Fetch account and merchant profiles in parallel
    account_profile, merchant_profile = await asyncio.gather(
        _build_profile(tx["account_id"], "CUSTOMER", entity_repo, tx_repo),
        _build_profile(tx["merchant_id"], "MERCHANT", entity_repo, tx_repo),
    )

    entity_profiles = [account_profile, merchant_profile]

    audit_entry = {
        "node": "entity_resolver",
        "transaction_id": tx["transaction_id"],
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "account_kyc": account_profile["kyc_status"],
        "account_risk_tier": account_profile["risk_tier"],
        "account_pep": account_profile["pep_match"],
        "account_sanctions": account_profile["sanctions_match"],
        "merchant_risk_tier": merchant_profile["risk_tier"],
    }

    logger.info(
        "entity_resolver_completed",
        transaction_id=tx["transaction_id"],
        account_kyc=account_profile["kyc_status"],
        account_risk_tier=account_profile["risk_tier"],
        pep_match=account_profile["pep_match"],
        sanctions_match=account_profile["sanctions_match"],
    )

    return {
        "entity_profiles": entity_profiles,
        "audit_trail": [audit_entry],
    }
