"""
Conditional edge functions for the LangGraph StateGraph.
"""
from src.graph.state import FraudAMLState, RiskLevel


def route_by_risk(state: FraudAMLState) -> str:
    """
    Called after risk_aggregator. Returns the name of the next node.

    Routing:
      LOW      → auto_clear     (no case, just log)
      MEDIUM   → case_manager   (PENDING case)
      HIGH     → case_manager   (ACTIVE case, transaction blocked)
      CRITICAL → human_review   (interrupt for human decision)
    """
    aggregated_risk = state.get("aggregated_risk")
    if not aggregated_risk:
        # Defensive fallback — shouldn't happen; treat as HIGH
        return "case_manager"

    risk_level = aggregated_risk.get("risk_level", RiskLevel.LOW.value)

    if risk_level == RiskLevel.LOW.value:
        return "auto_clear"
    elif risk_level in (RiskLevel.MEDIUM.value, RiskLevel.HIGH.value):
        return "case_manager"
    elif risk_level == RiskLevel.CRITICAL.value:
        return "human_review"
    else:
        return "case_manager"


def route_after_human_review(state: FraudAMLState) -> str:
    """
    Called after human_review completes.
    CRITICAL cases always go to sar_generator.
    Other cases (shouldn't reach here) go to publish_outcome.
    """
    risk_level = state.get("aggregated_risk", {}).get("risk_level", "")
    if risk_level == RiskLevel.CRITICAL.value:
        return "sar_generator"
    return "publish_outcome"
