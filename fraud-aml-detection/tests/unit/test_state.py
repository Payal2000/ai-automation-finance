"""Unit tests for the graph state schema and initial_state factory."""
import operator

import pytest

from src.graph.state import (
    AMLPattern,
    FraudAMLState,
    HumanDecision,
    RiskLevel,
    TransactionInput,
    initial_state,
)


def test_initial_state_has_all_fields(sample_transaction):
    state = initial_state(sample_transaction)
    assert state["transaction"] == sample_transaction
    assert state["screener_signals"] is None
    assert state["entity_profiles"] is None
    assert state["aml_result"] is None
    assert state["aggregated_risk"] is None
    assert state["case_reference"] is None
    assert state["human_review"] is None
    assert state["sar_document"] is None
    assert state["audit_trail"] == []
    assert state["errors"] == []
    assert state["disposition"] is None
    assert state["processing_complete"] is False


def test_audit_trail_append_semantics():
    """Annotated[list, operator.add] means list concatenation, not replacement."""
    trail1 = [{"node": "screener", "tx_id": "1"}]
    trail2 = [{"node": "entity_resolver", "tx_id": "1"}]
    combined = operator.add(trail1, trail2)
    assert len(combined) == 2
    assert combined[0]["node"] == "screener"
    assert combined[1]["node"] == "entity_resolver"


def test_risk_level_enum_values():
    assert RiskLevel.LOW.value == "LOW"
    assert RiskLevel.CRITICAL.value == "CRITICAL"


def test_aml_pattern_enum_values():
    assert AMLPattern.STRUCTURING.value == "STRUCTURING"
    assert AMLPattern.NONE.value == "NONE"


def test_human_decision_enum_values():
    assert HumanDecision.APPROVE.value == "APPROVE"
    assert HumanDecision.BLOCK.value == "BLOCK"
    assert HumanDecision.ESCALATE.value == "ESCALATE"
