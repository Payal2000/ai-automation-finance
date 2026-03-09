"""
Node 5: Case Manager
Creates/updates Postgres cases and alerts based on risk level.
Also provides:
  - auto_clear_node: for LOW risk (no case, just log)
  - publish_outcome_node: final Kafka publish step
"""
from datetime import datetime, timezone

from langchain_core.runnables import RunnableConfig

from src.db.repositories.alert_repo import AlertRepository
from src.db.repositories.case_repo import CaseRepository
from src.db.repositories.transaction_repo import TransactionRepository
from src.elk.logger import get_logger
from src.graph.state import CaseReference, FraudAMLState

RISK_TO_CASE_STATUS = {
    "LOW": "PENDING",
    "MEDIUM": "PENDING",
    "HIGH": "ACTIVE",
    "CRITICAL": "UNDER_REVIEW",
}

RISK_TO_DISPOSITION = {
    "LOW": "CLEARED",
    "MEDIUM": "FLAGGED",
    "HIGH": "BLOCKED",
    "CRITICAL": "BLOCKED",
}


async def run(state: FraudAMLState, config: RunnableConfig) -> dict:
    """Create case + alerts for MEDIUM and HIGH risk transactions."""
    tx = state["transaction"]
    db_session = config["configurable"]["db_session"]
    risk = state["aggregated_risk"]
    aml = state.get("aml_result") or {}
    thread_id = config["configurable"].get("thread_id", tx["transaction_id"])
    logger = get_logger(__name__)

    case_repo = CaseRepository(db_session)
    alert_repo = AlertRepository(db_session)
    tx_repo = TransactionRepository(db_session)

    risk_level = risk["risk_level"]
    disposition = RISK_TO_DISPOSITION.get(risk_level, "FLAGGED")
    case_status = RISK_TO_CASE_STATUS.get(risk_level, "PENDING")

    # Determine case type
    patterns = aml.get("patterns_detected", [])
    has_aml = any(p != "NONE" for p in patterns)
    case_type = "COMBINED" if (risk["final_score"] > 0.6 and has_aml) else ("AML" if has_aml else "FRAUD")

    # Create case
    case = await case_repo.create(
        transaction_id=tx["transaction_id"],
        account_id=tx["account_id"],
        risk_level=risk_level,
        case_type=case_type,
        status=case_status,
        thread_id=thread_id,
        summary=f"Risk level: {risk_level}. Factors: {', '.join(risk['contributing_factors'])}",
    )

    # Create alerts for each contributing signal
    alert_ids: list[str] = []
    screener = state.get("screener_signals") or {}

    for factor in risk["contributing_factors"]:
        severity = "CRITICAL" if risk_level == "CRITICAL" else ("HIGH" if risk_level == "HIGH" else "WARNING")
        alert = await alert_repo.create(
            alert_type=factor,
            severity=severity,
            transaction_id=tx["transaction_id"],
            score=risk["final_score"],
            description=f"Contributing factor: {factor}",
            evidence={
                "score_breakdown": risk["score_breakdown"],
                "screener_details": screener,
            },
            rule_triggered=factor,
            case_id=case.case_id,
        )
        alert_ids.append(alert.alert_id)

    # Update transaction with risk info
    await tx_repo.update_risk(
        transaction_id=tx["transaction_id"],
        risk_level=risk_level,
        final_score=risk["final_score"],
        disposition=disposition,
        screener_signals=screener,
        aml_patterns=patterns,
        aml_score=aml.get("aml_score", 0.0),
    )

    case_reference: CaseReference = {
        "case_id": case.case_id,
        "case_status": case_status,
        "risk_level": risk_level,
        "assigned_agent": "SYSTEM",
        "created_at": datetime.now(timezone.utc).isoformat(),
        "alert_ids": alert_ids,
    }

    audit_entry = {
        "node": "case_manager",
        "transaction_id": tx["transaction_id"],
        "case_id": case.case_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "case_type": case_type,
        "risk_level": risk_level,
        "disposition": disposition,
        "alert_count": len(alert_ids),
    }

    logger.info(
        "case_manager_completed",
        transaction_id=tx["transaction_id"],
        case_id=case.case_id,
        risk_level=risk_level,
        disposition=disposition,
    )

    return {
        "case_reference": case_reference,
        "disposition": disposition,
        "audit_trail": [audit_entry],
    }


async def auto_clear_node(state: FraudAMLState, config: RunnableConfig) -> dict:
    """LOW risk path: no case created, just update transaction and log."""
    tx = state["transaction"]
    db_session = config["configurable"]["db_session"]
    logger = get_logger(__name__)

    tx_repo = TransactionRepository(db_session)
    screener = state.get("screener_signals") or {}
    aml = state.get("aml_result") or {}

    await tx_repo.update_risk(
        transaction_id=tx["transaction_id"],
        risk_level="LOW",
        final_score=state["aggregated_risk"]["final_score"],
        disposition="CLEARED",
        screener_signals=screener,
        aml_patterns=aml.get("patterns_detected", []),
        aml_score=aml.get("aml_score", 0.0),
    )

    logger.info(
        "transaction_auto_cleared",
        transaction_id=tx["transaction_id"],
        final_score=state["aggregated_risk"]["final_score"],
    )

    return {
        "disposition": "CLEARED",
        "audit_trail": [{
            "node": "auto_clear",
            "transaction_id": tx["transaction_id"],
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "disposition": "CLEARED",
        }],
    }


async def publish_outcome_node(state: FraudAMLState, config: RunnableConfig) -> dict:
    """Final node: publish to Kafka and mark processing complete."""
    tx = state["transaction"]
    producer = config["configurable"].get("producer")
    logger = get_logger(__name__)

    if producer:
        try:
            await producer.publish_fraud_alert(state)
            await producer.publish_aml_alert(state)
            if state.get("case_reference"):
                event_type = "SAR_FILED" if state.get("sar_document") else "CASE_CREATED"
                await producer.publish_case_update(
                    event_type=event_type,
                    case_ref=state["case_reference"],
                    tx_id=tx["transaction_id"],
                )
        except Exception as e:
            logger.error("publish_outcome_failed", error=str(e), transaction_id=tx["transaction_id"])

    logger.info(
        "processing_complete",
        transaction_id=tx["transaction_id"],
        disposition=state.get("disposition"),
        risk_level=state.get("aggregated_risk", {}).get("risk_level"),
    )

    return {
        "processing_complete": True,
        "audit_trail": [{
            "node": "publish_outcome",
            "transaction_id": tx["transaction_id"],
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "disposition": state.get("disposition"),
        }],
    }
