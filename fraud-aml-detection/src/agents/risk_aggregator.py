"""
Node 4: Risk Aggregator
Deterministic weighted composite score → RiskLevel enum.
No LLM — pure math for full auditability.

Weights:
  velocity  : 0.25
  amount    : 0.15
  geo       : 0.10
  entity    : 0.20  (max of account and merchant risk scores)
  aml       : 0.30

Thresholds:
  < 0.35   → LOW
  0.35-0.59 → MEDIUM
  0.60-0.79 → HIGH
  >= 0.80  → CRITICAL

Override rules (applied AFTER threshold calculation):
  - sanctions_flag = True        → force CRITICAL
  - kyc_status = FAILED          → force minimum HIGH
  - pep_flag + aml_score > 0.5   → force CRITICAL
"""
from datetime import datetime, timezone

from langchain_core.runnables import RunnableConfig

from src.elk.logger import get_logger
from src.graph.state import AggregatedRisk, FraudAMLState, RiskLevel

WEIGHTS = {
    "velocity": 0.25,
    "amount": 0.15,
    "geo": 0.10,
    "entity": 0.20,
    "aml": 0.30,
}

THRESHOLDS = [
    (0.80, RiskLevel.CRITICAL),
    (0.60, RiskLevel.HIGH),
    (0.35, RiskLevel.MEDIUM),
    (0.00, RiskLevel.LOW),
]


def _score_to_level(score: float) -> RiskLevel:
    for threshold, level in THRESHOLDS:
        if score >= threshold:
            return level
    return RiskLevel.LOW


def _entity_risk_score(entity_profiles: list | None) -> float:
    if not entity_profiles:
        return 0.4  # Unknown entity = moderate risk

    scores = []
    for profile in entity_profiles:
        base = profile.get("historical_risk_score", 0.0)
        # KYC and flag adjustments
        if profile.get("sanctions_match"):
            base = 1.0
        elif profile.get("pep_match"):
            base = max(base, 0.6)
        elif profile.get("kyc_status") == "FAILED":
            base = max(base, 0.7)
        elif profile.get("kyc_status") == "PENDING":
            base = max(base, 0.3)
        elif profile.get("risk_tier") in ("HIGH", "SANCTIONED"):
            base = max(base, 0.7)
        elif profile.get("risk_tier") == "PEP":
            base = max(base, 0.5)
        scores.append(base)

    return max(scores) if scores else 0.0


async def run(state: FraudAMLState, config: RunnableConfig) -> dict:
    logger = get_logger(__name__)
    tx = state["transaction"]

    screener = state.get("screener_signals") or {}
    entity_profiles = state.get("entity_profiles") or []
    aml = state.get("aml_result") or {}

    velocity_score = screener.get("velocity_score", 0.0)
    amount_score = screener.get("amount_score", 0.0)
    geo_score = screener.get("geo_anomaly_score", 0.0)
    entity_score = _entity_risk_score(entity_profiles)
    aml_score = aml.get("aml_score", 0.0)

    # Weighted composite
    final_score = (
        WEIGHTS["velocity"] * velocity_score
        + WEIGHTS["amount"] * amount_score
        + WEIGHTS["geo"] * geo_score
        + WEIGHTS["entity"] * entity_score
        + WEIGHTS["aml"] * aml_score
    )
    final_score = round(min(final_score, 1.0), 4)

    risk_level = _score_to_level(final_score)
    contributing_factors: list[str] = []

    # ── Override rules ────────────────────────────────────────────────────────
    for profile in entity_profiles:
        if profile.get("sanctions_match"):
            risk_level = RiskLevel.CRITICAL
            contributing_factors.append("SANCTIONS_MATCH")
        if profile.get("kyc_status") == "FAILED" and risk_level not in (
            RiskLevel.HIGH, RiskLevel.CRITICAL
        ):
            risk_level = RiskLevel.HIGH
            contributing_factors.append("KYC_FAILED")
        if profile.get("pep_match") and aml_score > 0.5:
            risk_level = RiskLevel.CRITICAL
            contributing_factors.append("PEP_HIGH_AML")

    # ── Contributing factors from scores ─────────────────────────────────────
    if velocity_score > 0.5:
        contributing_factors.append("HIGH_VELOCITY")
    if amount_score > 0.5:
        contributing_factors.append("AMOUNT_ANOMALY")
    if geo_score > 0.5:
        contributing_factors.append("GEO_RISK")
    if entity_score > 0.5:
        contributing_factors.append("ENTITY_RISK")
    if aml_score > 0.5:
        contributing_factors.append("AML_PATTERN")

    aggregated_risk: AggregatedRisk = {
        "final_score": final_score,
        "risk_level": risk_level.value,
        "contributing_factors": contributing_factors,
        "score_breakdown": {
            "velocity": round(WEIGHTS["velocity"] * velocity_score, 4),
            "amount": round(WEIGHTS["amount"] * amount_score, 4),
            "geo": round(WEIGHTS["geo"] * geo_score, 4),
            "entity": round(WEIGHTS["entity"] * entity_score, 4),
            "aml": round(WEIGHTS["aml"] * aml_score, 4),
        },
        "confidence": round(1.0 - abs(final_score - 0.5) * 0.4, 4),
    }

    audit_entry = {
        "node": "risk_aggregator",
        "transaction_id": tx["transaction_id"],
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "final_score": final_score,
        "risk_level": risk_level.value,
        "contributing_factors": contributing_factors,
    }

    logger.info(
        "risk_aggregator_completed",
        transaction_id=tx["transaction_id"],
        final_score=final_score,
        risk_level=risk_level.value,
        factors=contributing_factors,
    )

    return {
        "aggregated_risk": aggregated_risk,
        "audit_trail": [audit_entry],
    }
