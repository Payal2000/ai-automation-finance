"""
Seed the entities table with representative test data.
Includes: clean customers, PEP entities, sanctioned entities, high-risk merchants.
Usage: python scripts/seed_entities.py
"""
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from sqlalchemy.ext.asyncio import async_sessionmaker

from src.config.settings import settings
from src.db.models import Entity
from src.db.session import init_engine


SEED_ENTITIES = [
    # Clean, verified customers
    {
        "entity_id": "acc_alice_001",
        "entity_type": "CUSTOMER",
        "full_name": "Alice Johnson",
        "email": "alice@example.com",
        "nationality": "US",
        "country_of_res": "US",
        "kyc_status": "VERIFIED",
        "risk_tier": "LOW",
        "risk_score": 0.05,
        "pep_flag": False,
        "sanctions_flag": False,
        "total_tx_count": 145,
        "total_tx_volume": 58000.0,
        "avg_monthly_vol": 4833.0,
        "country_exposure": ["US", "CA"],
    },
    # High-velocity account (borderline)
    {
        "entity_id": "acc_bob_002",
        "entity_type": "CUSTOMER",
        "full_name": "Bob Martinez",
        "email": "bob@example.com",
        "nationality": "MX",
        "country_of_res": "US",
        "kyc_status": "VERIFIED",
        "risk_tier": "MEDIUM",
        "risk_score": 0.35,
        "pep_flag": False,
        "sanctions_flag": False,
        "total_tx_count": 890,
        "total_tx_volume": 450000.0,
        "avg_monthly_vol": 37500.0,
        "country_exposure": ["US", "MX", "CO"],
    },
    # PEP entity (Politically Exposed Person)
    {
        "entity_id": "acc_pep_003",
        "entity_type": "CUSTOMER",
        "full_name": "Carlos Reyes",
        "email": "c.reyes@gov.example",
        "nationality": "VE",
        "country_of_res": "VE",
        "kyc_status": "ENHANCED_DD",
        "risk_tier": "PEP",
        "risk_score": 0.65,
        "pep_flag": True,
        "sanctions_flag": False,
        "total_tx_count": 34,
        "total_tx_volume": 2100000.0,
        "avg_monthly_vol": 175000.0,
        "country_exposure": ["VE", "US", "PA", "CH"],
    },
    # Sanctioned entity (OFAC SDN)
    {
        "entity_id": "acc_sanctioned_004",
        "entity_type": "CUSTOMER",
        "full_name": "Viktor Volkov",
        "email": "v.volkov@blocked.example",
        "nationality": "RU",
        "country_of_res": "RU",
        "kyc_status": "FAILED",
        "risk_tier": "SANCTIONED",
        "risk_score": 1.0,
        "pep_flag": True,
        "sanctions_flag": True,
        "sanctions_list": ["OFAC_SDN", "EU_CONSOLIDATED"],
        "total_tx_count": 5,
        "total_tx_volume": 5000000.0,
        "avg_monthly_vol": 0.0,
        "country_exposure": ["RU", "KP", "IR"],
    },
    # Clean merchant
    {
        "entity_id": "mch_amazon_001",
        "entity_type": "MERCHANT",
        "full_name": "Amazon.com Inc",
        "nationality": "US",
        "country_of_res": "US",
        "kyc_status": "VERIFIED",
        "risk_tier": "LOW",
        "risk_score": 0.02,
        "pep_flag": False,
        "sanctions_flag": False,
        "total_tx_count": 99999,
        "total_tx_volume": 50000000.0,
        "avg_monthly_vol": 4166666.0,
        "country_exposure": ["US", "GB", "DE", "JP", "AU"],
    },
    # High-risk merchant (shell company)
    {
        "entity_id": "mch_shell_002",
        "entity_type": "MERCHANT",
        "full_name": "Global Trade Solutions Ltd",
        "nationality": "BZ",
        "country_of_res": "BZ",
        "kyc_status": "PENDING",
        "risk_tier": "HIGH",
        "risk_score": 0.78,
        "pep_flag": False,
        "sanctions_flag": False,
        "total_tx_count": 12,
        "total_tx_volume": 890000.0,
        "avg_monthly_vol": 74166.0,
        "country_exposure": ["BZ", "PA", "VG", "US"],
    },
    # KYC-failed account (for testing HIGH override)
    {
        "entity_id": "acc_failed_kyc_005",
        "entity_type": "CUSTOMER",
        "full_name": "Unknown Entity",
        "nationality": "NG",
        "country_of_res": "NG",
        "kyc_status": "FAILED",
        "risk_tier": "HIGH",
        "risk_score": 0.72,
        "pep_flag": False,
        "sanctions_flag": False,
        "total_tx_count": 8,
        "total_tx_volume": 45000.0,
        "avg_monthly_vol": 3750.0,
        "country_exposure": ["NG", "US", "CN"],
    },
]


async def seed():
    engine = init_engine(settings.POSTGRES_URL)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)

    async with session_factory() as session:
        for data in SEED_ENTITIES:
            # Upsert: skip if already exists
            from sqlalchemy import select
            result = await session.execute(
                select(Entity).where(Entity.entity_id == data["entity_id"])
            )
            existing = result.scalar_one_or_none()
            if existing:
                print(f"  Skipped (exists): {data['entity_id']}")
                continue

            entity = Entity(**data)
            session.add(entity)
            print(f"  Seeded: {data['entity_id']} ({data['risk_tier']})")

        await session.commit()

    await engine.dispose()
    print(f"\nSeeded {len(SEED_ENTITIES)} entities.")


if __name__ == "__main__":
    asyncio.run(seed())
