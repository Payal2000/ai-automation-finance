"""
Node 6: Human Review
Uses LangGraph interrupt() to pause graph execution for CRITICAL cases.
The interrupt payload is surfaced to the FastAPI /review/{thread_id} endpoint.
Execution resumes via graph.ainvoke(Command(resume=decision), config).

Flow:
  1. Graph compiled with interrupt_before=["human_review"]
     → checkpoint saved automatically before node runs
  2. This node also calls interrupt() to surface the review payload to the API layer
  3. FastAPI calls graph.ainvoke(Command(resume=human_decision), ...)
  4. Execution continues from after the interrupt() call
"""
from datetime import datetime, timezone

from langchain_core.runnables import RunnableConfig
from langgraph.types import interrupt

from src.elk.logger import get_logger
from src.graph.state import FraudAMLState, HumanReviewResult


async def run(state: FraudAMLState, config: RunnableConfig) -> dict:
    logger = get_logger(__name__)
    tx = state["transaction"]
    tx_id = tx["transaction_id"]
    thread_id = config["configurable"].get("thread_id", tx_id)

    risk = state.get("aggregated_risk") or {}
    aml = state.get("aml_result") or {}
    entity_profiles = state.get("entity_profiles") or []

    # Build a concise review payload for the human reviewer
    review_payload = {
        "transaction_id": tx_id,
        "thread_id": thread_id,
        "risk_level": risk.get("risk_level"),
        "final_score": risk.get("final_score"),
        "contributing_factors": risk.get("contributing_factors", []),
        "score_breakdown": risk.get("score_breakdown", {}),
        "aml_patterns": aml.get("patterns_detected", []),
        "aml_score": aml.get("aml_score"),
        "aml_reasoning": aml.get("llm_reasoning"),
        "entity_profiles": [
            {
                "entity_id": p["entity_id"],
                "entity_type": p["entity_type"],
                "kyc_status": p["kyc_status"],
                "risk_tier": p["risk_tier"],
                "pep_match": p["pep_match"],
                "sanctions_match": p["sanctions_match"],
            }
            for p in entity_profiles
        ],
        "transaction": {
            "amount": tx["amount"],
            "currency": tx["currency"],
            "payment_method": tx["payment_method"],
            "country_origin": tx["country_origin"],
            "country_destination": tx["country_destination"],
            "timestamp": tx["timestamp"],
        },
        "instructions": (
            "Review the above transaction and respond with:\n"
            '  - decision: "APPROVE", "BLOCK", or "ESCALATE"\n'
            "  - reviewer_id: your analyst ID\n"
            "  - notes: any observations or justification\n"
            '  - reviewed_at: ISO 8601 timestamp (e.g. "2026-03-09T15:00:00Z")'
        ),
    }

    logger.info(
        "human_review_interrupt_raised",
        transaction_id=tx_id,
        langgraph_thread_id=thread_id,
        risk_level=risk.get("risk_level"),
    )

    # Execution pauses here — checkpointer saves full state to Postgres.
    # Resumes when FastAPI calls graph.ainvoke(Command(resume=payload), config).
    human_decision: dict = interrupt(review_payload)

    # ── Execution resumes here after Command(resume=...) ──────────────────────
    logger.info(
        "human_review_decision_received",
        transaction_id=tx_id,
        decision=human_decision.get("decision"),
        reviewer_id=human_decision.get("reviewer_id"),
    )

    result: HumanReviewResult = {
        "reviewer_id": human_decision.get("reviewer_id", "unknown"),
        "decision": human_decision.get("decision", "BLOCK"),
        "notes": human_decision.get("notes", ""),
        "reviewed_at": human_decision.get(
            "reviewed_at", datetime.now(timezone.utc).isoformat()
        ),
    }

    return {
        "human_review": result,
        "audit_trail": [{
            "node": "human_review",
            "transaction_id": tx_id,
            "timestamp": result["reviewed_at"],
            "decision": result["decision"],
            "reviewer_id": result["reviewer_id"],
            "notes": result["notes"],
        }],
    }
