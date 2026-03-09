"""Unit tests for the risk-based routing logic."""
import pytest

from src.graph.router import route_by_risk, route_after_human_review
from src.graph.state import RiskLevel


def make_state_with_risk(risk_level: str) -> dict:
    return {
        "transaction": {"transaction_id": "test"},
        "aggregated_risk": {
            "final_score": 0.5,
            "risk_level": risk_level,
            "contributing_factors": [],
            "score_breakdown": {},
            "confidence": 0.9,
        },
        "screener_signals": None,
        "entity_profiles": None,
        "aml_result": None,
        "case_reference": None,
        "human_review": None,
        "sar_document": None,
        "audit_trail": [],
        "errors": [],
        "disposition": None,
        "processing_complete": False,
    }


def test_route_low_risk():
    state = make_state_with_risk(RiskLevel.LOW.value)
    assert route_by_risk(state) == "auto_clear"


def test_route_medium_risk():
    state = make_state_with_risk(RiskLevel.MEDIUM.value)
    assert route_by_risk(state) == "case_manager"


def test_route_high_risk():
    state = make_state_with_risk(RiskLevel.HIGH.value)
    assert route_by_risk(state) == "case_manager"


def test_route_critical_risk():
    state = make_state_with_risk(RiskLevel.CRITICAL.value)
    assert route_by_risk(state) == "human_review"


def test_route_missing_aggregated_risk():
    """Defensive: missing aggregated_risk should fallback to case_manager."""
    state = make_state_with_risk(RiskLevel.LOW.value)
    state["aggregated_risk"] = None
    assert route_by_risk(state) == "case_manager"


def test_route_after_human_review_critical():
    state = make_state_with_risk(RiskLevel.CRITICAL.value)
    assert route_after_human_review(state) == "sar_generator"


def test_route_after_human_review_high():
    state = make_state_with_risk(RiskLevel.HIGH.value)
    assert route_after_human_review(state) == "publish_outcome"
