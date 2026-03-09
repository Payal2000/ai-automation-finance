"""
Node 1: Transaction Screener
Rule-based, no LLM. Target latency < 100ms.

Three sub-checks run in parallel via asyncio.gather:
  1. Velocity check — tx rate vs. 30-day average
  2. Amount threshold — deviation from user average + CTR threshold
  3. Geolocation — high-risk country pairs + impossible travel detection
"""
import asyncio
from datetime import datetime, timezone

from langchain_core.runnables import RunnableConfig

from src.db.repositories.transaction_repo import TransactionRepository
from src.elk.logger import get_logger
from src.graph.state import FraudAMLState, ScreenerSignals

# High-risk country pairs (origin → destination): known money laundering corridors
HIGH_RISK_COUNTRY_PAIRS = {
    ("US", "RU"), ("US", "IR"), ("US", "KP"),
    ("EU", "RU"), ("GB", "IR"), ("US", "VE"),
    ("AU", "KP"), ("CA", "IR"),
}

# Sanctioned / high-risk countries
HIGH_RISK_COUNTRIES = {"KP", "IR", "SY", "CU", "VE", "MM"}

# Average flight time in hours between continents for impossible-travel check
CONTINENT_FLIGHT_HOURS = {
    ("NA", "EU"): 8, ("NA", "AS"): 13, ("NA", "AF"): 16,
    ("EU", "AS"): 10, ("EU", "AF"): 6, ("AS", "OC"): 8,
}

COUNTRY_TO_CONTINENT = {
    "US": "NA", "CA": "NA", "MX": "NA",
    "GB": "EU", "DE": "EU", "FR": "EU", "ES": "EU", "IT": "EU", "RU": "EU",
    "CN": "AS", "JP": "AS", "IN": "AS", "KP": "AS", "IR": "AS", "SG": "AS",
    "AU": "OC", "NZ": "OC",
    "NG": "AF", "ZA": "AF", "EG": "AF",
    "BR": "SA", "AR": "SA", "CO": "SA",
}

CTR_THRESHOLD = 10_000.0   # USD — Currency Transaction Report threshold


async def _check_velocity(tx: dict, db_session) -> dict:
    repo = TransactionRepository(db_session)
    stats = await repo.get_velocity_stats(tx["account_id"], hours=24)
    avg_30d_stats = await repo.get_velocity_stats(tx["account_id"], hours=720)

    tx_count_24h = stats["tx_count"]
    avg_daily_baseline = avg_30d_stats["tx_count"] / 30 if avg_30d_stats["tx_count"] else 1

    # Score 0-1: ratio of today's tx count vs. daily baseline, capped at 1.0
    ratio = tx_count_24h / max(avg_daily_baseline, 1)
    velocity_score = min(ratio / 5.0, 1.0)   # 5x baseline = score of 1.0

    return {
        "velocity_score": round(velocity_score, 4),
        "velocity_details": {
            "tx_count_24h": tx_count_24h,
            "avg_daily_baseline": round(avg_daily_baseline, 2),
            "ratio": round(ratio, 2),
        },
    }


async def _check_amount(tx: dict, db_session) -> dict:
    repo = TransactionRepository(db_session)
    amount = tx["amount"]
    avg_30d = await repo.get_account_avg_amount(tx["account_id"], days=30)

    amount_score = 0.0
    reason = []

    # CTR threshold check
    if amount >= CTR_THRESHOLD:
        amount_score = max(amount_score, 0.7)
        reason.append(f"exceeds_ctr_threshold_{CTR_THRESHOLD}")

    # Deviation from user average
    if avg_30d > 0:
        deviation = amount / avg_30d
        if deviation > 3:
            dev_score = min((deviation - 3) / 7.0, 1.0)  # 10x avg = 1.0
            amount_score = max(amount_score, dev_score)
            reason.append(f"3x_user_avg_deviation_{deviation:.1f}x")

    # Very large transaction
    if amount > 100_000:
        amount_score = max(amount_score, 0.85)
        reason.append("large_transaction_100k+")

    return {
        "amount_score": round(amount_score, 4),
        "amount_details": {
            "amount": amount,
            "user_avg_30d": round(avg_30d, 2),
            "ctr_threshold": CTR_THRESHOLD,
            "reasons": reason,
        },
    }


async def _check_geolocation(tx: dict, db_session) -> dict:
    repo = TransactionRepository(db_session)
    origin = tx["country_origin"]
    dest = tx["country_destination"]

    geo_score = 0.0
    reason = []

    # High-risk country involvement
    if origin in HIGH_RISK_COUNTRIES or dest in HIGH_RISK_COUNTRIES:
        geo_score = max(geo_score, 0.8)
        reason.append(f"high_risk_country_involved")

    # Known high-risk corridor
    if (origin, dest) in HIGH_RISK_COUNTRY_PAIRS:
        geo_score = max(geo_score, 0.75)
        reason.append(f"high_risk_corridor_{origin}-{dest}")

    # Impossible travel: same account transacted in different countries too quickly
    last_loc = await repo.get_last_transaction_location(tx["account_id"])
    if last_loc and last_loc["country"] != origin:
        last_country = last_loc["country"]
        c1 = COUNTRY_TO_CONTINENT.get(last_country, "UN")
        c2 = COUNTRY_TO_CONTINENT.get(origin, "UN")
        min_flight_h = CONTINENT_FLIGHT_HOURS.get(
            (c1, c2), CONTINENT_FLIGHT_HOURS.get((c2, c1), 2)
        )
        try:
            last_ts = datetime.fromisoformat(last_loc["timestamp"])
            tx_ts = datetime.fromisoformat(tx["timestamp"])
            hours_diff = abs((tx_ts - last_ts).total_seconds()) / 3600
            if hours_diff < min_flight_h:
                geo_score = max(geo_score, 0.9)
                reason.append(
                    f"impossible_travel_{last_country}->{origin}_in_{hours_diff:.1f}h"
                )
        except (ValueError, TypeError):
            pass

    return {
        "geo_anomaly_score": round(geo_score, 4),
        "geo_details": {
            "country_origin": origin,
            "country_destination": dest,
            "reasons": reason,
        },
    }


async def run(state: FraudAMLState, config: RunnableConfig) -> dict:
    tx = state["transaction"]
    db_session = config["configurable"]["db_session"]
    logger = get_logger(__name__)

    # Run all three checks in parallel
    velocity_result, amount_result, geo_result = await asyncio.gather(
        _check_velocity(tx, db_session),
        _check_amount(tx, db_session),
        _check_geolocation(tx, db_session),
    )

    screener_signals: ScreenerSignals = {
        **velocity_result,
        **amount_result,
        **geo_result,
    }

    audit_entry = {
        "node": "transaction_screener",
        "transaction_id": tx["transaction_id"],
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "velocity_score": screener_signals["velocity_score"],
        "amount_score": screener_signals["amount_score"],
        "geo_anomaly_score": screener_signals["geo_anomaly_score"],
    }

    logger.info(
        "transaction_screener_completed",
        transaction_id=tx["transaction_id"],
        velocity_score=screener_signals["velocity_score"],
        amount_score=screener_signals["amount_score"],
        geo_score=screener_signals["geo_anomaly_score"],
    )

    return {
        "screener_signals": screener_signals,
        "audit_trail": [audit_entry],
    }
