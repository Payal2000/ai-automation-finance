"""
FraudAMLState — single source of truth for all data flowing through the LangGraph.

Design principles:
- TransactionInput is set once at graph entry and treated as immutable.
- Each node owns exactly one output field and overwrites only that field.
- audit_trail and errors use Annotated[list, operator.add] for append semantics.
- Optional fields start as None and are populated by their owning node.
"""
from __future__ import annotations

import operator
from enum import Enum
from typing import Annotated, Any, Optional
from typing_extensions import TypedDict


class RiskLevel(str, Enum):
    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"
    CRITICAL = "CRITICAL"


class AMLPattern(str, Enum):
    STRUCTURING = "STRUCTURING"        # Smurfing: multiple sub-threshold deposits
    LAYERING = "LAYERING"              # Rapid movement through accounts
    ROUND_TRIPPING = "ROUND_TRIPPING"  # Funds leave and return to origin
    UNUSUAL_CASH = "UNUSUAL_CASH"      # Cash intensity anomalies
    NONE = "NONE"


class HumanDecision(str, Enum):
    APPROVE = "APPROVE"    # Human clears the transaction
    BLOCK = "BLOCK"        # Human confirms block
    ESCALATE = "ESCALATE"  # Send to senior compliance officer


# ── Raw transaction payload (immutable after intake) ─────────────────────────
class TransactionInput(TypedDict):
    transaction_id: str
    account_id: str
    merchant_id: str
    amount: float
    currency: str
    timestamp: str                # ISO 8601
    country_origin: str
    country_destination: str
    payment_method: str           # "WIRE", "ACH", "CARD", "CRYPTO", "CASH"
    ip_address: Optional[str]
    device_fingerprint: Optional[str]
    metadata: dict[str, Any]


# ── Screener signals ──────────────────────────────────────────────────────────
class ScreenerSignals(TypedDict):
    velocity_score: float          # 0.0-1.0: transaction rate vs. 30-day avg
    amount_score: float            # 0.0-1.0: deviation from user avg + thresholds
    geo_anomaly_score: float       # 0.0-1.0: unusual country pair / impossible travel
    velocity_details: dict
    amount_details: dict
    geo_details: dict


# ── Entity profile ────────────────────────────────────────────────────────────
class EntityProfile(TypedDict):
    entity_id: str
    entity_type: str               # "CUSTOMER" | "MERCHANT"
    kyc_status: str                # "VERIFIED" | "PENDING" | "FAILED" | "ENHANCED_DD"
    risk_tier: str                 # "LOW" | "MEDIUM" | "HIGH" | "PEP" | "SANCTIONED"
    historical_risk_score: float   # 0.0-1.0 rolling 90-day score
    pep_match: bool
    sanctions_match: bool
    total_tx_30d: int
    avg_amount_30d: float
    country_exposure: list[str]


# ── AML detection result ──────────────────────────────────────────────────────
class AMLResult(TypedDict):
    aml_score: float               # 0.0-1.0
    patterns_detected: list[str]   # AMLPattern values
    structuring_details: Optional[dict]
    layering_details: Optional[dict]
    round_trip_details: Optional[dict]
    llm_reasoning: str             # GPT-4o narrative explanation


# ── Aggregated risk ───────────────────────────────────────────────────────────
class AggregatedRisk(TypedDict):
    final_score: float             # 0.0-1.0 weighted composite
    risk_level: str                # RiskLevel value
    contributing_factors: list[str]
    score_breakdown: dict          # {"screener": 0.3, "entity": 0.25, "aml": 0.45}
    confidence: float              # 0.0-1.0


# ── Case reference ────────────────────────────────────────────────────────────
class CaseReference(TypedDict):
    case_id: str
    case_status: str               # "PENDING" | "ACTIVE" | "CLOSED" | "SAR_FILED"
    risk_level: str
    assigned_agent: str
    created_at: str
    alert_ids: list[str]


# ── Human review result ───────────────────────────────────────────────────────
class HumanReviewResult(TypedDict):
    reviewer_id: str
    decision: str                  # HumanDecision value
    notes: str
    reviewed_at: str


# ── SAR document ─────────────────────────────────────────────────────────────
class SARDocument(TypedDict):
    sar_id: str
    filing_type: str               # "INITIAL" | "CONTINUING"
    narrative: str                 # Full regulatory narrative text
    subject_info: dict
    transaction_summary: dict
    generated_at: str


# ── Master graph state ────────────────────────────────────────────────────────
class FraudAMLState(TypedDict):
    # Input (set once at graph entry — never mutated by nodes)
    transaction: TransactionInput

    # Node outputs (each node writes its own section only)
    screener_signals: Optional[ScreenerSignals]
    entity_profiles: Optional[list[EntityProfile]]  # [account_entity, merchant_entity]
    aml_result: Optional[AMLResult]
    aggregated_risk: Optional[AggregatedRisk]

    # Case and compliance outputs
    case_reference: Optional[CaseReference]
    human_review: Optional[HumanReviewResult]
    sar_document: Optional[SARDocument]

    # Append-only accumulators (operator.add = list concat, not overwrite)
    audit_trail: Annotated[list[dict], operator.add]
    errors: Annotated[list[str], operator.add]

    # Final disposition
    disposition: Optional[str]   # "CLEARED" | "FLAGGED" | "BLOCKED" | "SAR_FILED"
    processing_complete: bool


def initial_state(transaction: TransactionInput) -> FraudAMLState:
    """Create a clean initial state for a new transaction."""
    return FraudAMLState(
        transaction=transaction,
        screener_signals=None,
        entity_profiles=None,
        aml_result=None,
        aggregated_risk=None,
        case_reference=None,
        human_review=None,
        sar_document=None,
        audit_trail=[],
        errors=[],
        disposition=None,
        processing_complete=False,
    )
