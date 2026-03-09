"""
Shared pytest fixtures for unit and integration tests.
"""
import asyncio
import pytest
from unittest.mock import AsyncMock, MagicMock

from src.graph.state import FraudAMLState, TransactionInput


# ── Fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture
def sample_transaction() -> TransactionInput:
    return TransactionInput(
        transaction_id="txn_test_001",
        account_id="acc_alice_001",
        merchant_id="mch_amazon_001",
        amount=49.99,
        currency="USD",
        timestamp="2026-03-09T14:00:00Z",
        country_origin="US",
        country_destination="US",
        payment_method="CARD",
        ip_address="192.168.1.1",
        device_fingerprint="fp_abc123",
        metadata={"channel": "web", "test": True},
    )


@pytest.fixture
def high_risk_transaction() -> TransactionInput:
    return TransactionInput(
        transaction_id="txn_high_001",
        account_id="acc_bob_002",
        merchant_id="mch_shell_002",
        amount=95000.0,
        currency="USD",
        timestamp="2026-03-09T14:00:00Z",
        country_origin="US",
        country_destination="VE",
        payment_method="WIRE",
        ip_address="10.0.0.1",
        device_fingerprint="fp_xyz789",
        metadata={},
    )


@pytest.fixture
def critical_transaction() -> TransactionInput:
    return TransactionInput(
        transaction_id="txn_critical_001",
        account_id="acc_pep_003",
        merchant_id="mch_shell_002",
        amount=9800.0,
        currency="USD",
        timestamp="2026-03-09T14:00:00Z",
        country_origin="VE",
        country_destination="US",
        payment_method="CASH",
        ip_address="10.0.1.1",
        device_fingerprint="fp_pep123",
        metadata={},
    )


@pytest.fixture
def mock_db_session():
    """Mock AsyncSession that returns empty results by default."""
    session = AsyncMock()
    return session


@pytest.fixture
def mock_producer():
    """Mock AlertProducer."""
    producer = AsyncMock()
    producer.publish_fraud_alert = AsyncMock()
    producer.publish_aml_alert = AsyncMock()
    producer.publish_case_update = AsyncMock()
    return producer


@pytest.fixture
def runnable_config(mock_db_session, mock_producer):
    """Standard RunnableConfig for node tests."""
    from langchain_core.runnables import RunnableConfig
    return RunnableConfig(
        configurable={
            "thread_id": "test_thread_001",
            "db_session": mock_db_session,
            "producer": mock_producer,
        }
    )


@pytest.fixture
def low_risk_state(sample_transaction) -> FraudAMLState:
    from src.graph.state import initial_state
    state = initial_state(sample_transaction)
    state["screener_signals"] = {
        "velocity_score": 0.1,
        "amount_score": 0.05,
        "geo_anomaly_score": 0.0,
        "velocity_details": {},
        "amount_details": {},
        "geo_details": {},
    }
    state["entity_profiles"] = [{
        "entity_id": "acc_alice_001",
        "entity_type": "CUSTOMER",
        "kyc_status": "VERIFIED",
        "risk_tier": "LOW",
        "historical_risk_score": 0.05,
        "pep_match": False,
        "sanctions_match": False,
        "total_tx_30d": 12,
        "avg_amount_30d": 45.0,
        "country_exposure": ["US"],
    }]
    state["aml_result"] = {
        "aml_score": 0.02,
        "patterns_detected": ["NONE"],
        "structuring_details": None,
        "layering_details": None,
        "round_trip_details": None,
        "llm_reasoning": "No AML patterns detected.",
    }
    return state


@pytest.fixture
def high_risk_state(high_risk_transaction) -> FraudAMLState:
    from src.graph.state import initial_state
    state = initial_state(high_risk_transaction)
    state["screener_signals"] = {
        "velocity_score": 0.7,
        "amount_score": 0.85,
        "geo_anomaly_score": 0.75,
        "velocity_details": {},
        "amount_details": {},
        "geo_details": {},
    }
    state["entity_profiles"] = [{
        "entity_id": "acc_bob_002",
        "entity_type": "CUSTOMER",
        "kyc_status": "VERIFIED",
        "risk_tier": "MEDIUM",
        "historical_risk_score": 0.35,
        "pep_match": False,
        "sanctions_match": False,
        "total_tx_30d": 50,
        "avg_amount_30d": 8000.0,
        "country_exposure": ["US", "MX"],
    }]
    state["aml_result"] = {
        "aml_score": 0.6,
        "patterns_detected": ["STRUCTURING"],
        "structuring_details": {"sub_tx_count": 4, "total_amount": 9600.0, "window_hours": 72},
        "layering_details": None,
        "round_trip_details": None,
        "llm_reasoning": "Multiple sub-threshold transactions indicate structuring.",
    }
    return state
