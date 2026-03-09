"""
Integration tests for the full LangGraph pipeline.
Uses MemorySaver (in-process, no Postgres) for speed.
Mocks OpenAI responses to avoid API calls and control risk scoring.
"""
import pytest
from unittest.mock import AsyncMock, MagicMock, patch
from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.memory import MemorySaver

from src.graph.builder import build_graph
from src.graph.state import RiskLevel, initial_state


def build_test_graph():
    """Build graph with in-memory checkpointer for testing."""
    return build_graph(MemorySaver())


@pytest.fixture
def test_graph():
    return build_test_graph()


@pytest.fixture
def test_config(mock_db_session, mock_producer):
    def _config(thread_id: str):
        return RunnableConfig(
            configurable={
                "thread_id": thread_id,
                "db_session": mock_db_session,
                "producer": mock_producer,
            }
        )
    return _config


def setup_db_mocks(mock_db_session):
    """Configure mock DB session to return safe defaults for all repo queries."""
    from unittest.mock import AsyncMock, MagicMock
    # Mock execute to return result with scalar_one_or_none returning None (unknown entity)
    mock_result = MagicMock()
    mock_result.scalar_one_or_none.return_value = None
    mock_result.scalar.return_value = None
    mock_result.one.return_value = MagicMock(
        tx_count=2, avg_amount=50.0, total_amount=100.0, count=0, total=0.0
    )
    mock_result.one_or_none.return_value = None
    mock_db_session.execute = AsyncMock(return_value=mock_result)
    mock_db_session.flush = AsyncMock()
    mock_db_session.add = MagicMock()


@pytest.mark.asyncio
async def test_low_risk_path_clears(
    test_graph, test_config, sample_transaction, mock_db_session, mock_producer
):
    """LOW risk transaction should be auto-cleared without creating a case."""
    setup_db_mocks(mock_db_session)

    # Mock OpenAI to return a low AML score (avoid real API calls)
    with patch("src.agents.aml_detector.ChatOpenAI") as mock_llm_cls:
        mock_llm = MagicMock()
        mock_llm.ainvoke = AsyncMock(return_value=MagicMock(
            content='{"aml_score": 0.02, "reasoning": "No patterns detected."}'
        ))
        mock_llm_cls.return_value = mock_llm

        state = initial_state(sample_transaction)
        result = await test_graph.ainvoke(
            state, config=test_config("txn_test_001")
        )

    assert result["disposition"] == "CLEARED"
    assert result["processing_complete"] is True
    # No case should be created for LOW risk
    assert result["case_reference"] is None
    # Fraud alert should have been published
    mock_producer.publish_fraud_alert.assert_called_once()


@pytest.mark.asyncio
async def test_high_risk_creates_case(
    test_graph, test_config, high_risk_transaction, mock_db_session, mock_producer
):
    """HIGH risk transaction should create an ACTIVE case and publish alerts."""
    setup_db_mocks(mock_db_session)

    # Mock case creation to return a case object
    mock_case = MagicMock()
    mock_case.case_id = "case_test_high_001"
    mock_alert = MagicMock()
    mock_alert.alert_id = "alert_test_001"

    with patch("src.agents.case_manager.CaseRepository") as mock_case_cls, \
         patch("src.agents.case_manager.AlertRepository") as mock_alert_cls, \
         patch("src.agents.case_manager.TransactionRepository") as mock_tx_cls, \
         patch("src.agents.aml_detector.ChatOpenAI") as mock_llm_cls:

        mock_case_repo = AsyncMock()
        mock_case_repo.create = AsyncMock(return_value=mock_case)
        mock_case_cls.return_value = mock_case_repo

        mock_alert_repo = AsyncMock()
        mock_alert_repo.create = AsyncMock(return_value=mock_alert)
        mock_alert_cls.return_value = mock_alert_repo

        mock_tx_repo = AsyncMock()
        mock_tx_repo.update_risk = AsyncMock()
        mock_tx_cls.return_value = mock_tx_repo

        mock_llm = MagicMock()
        mock_llm.ainvoke = AsyncMock(return_value=MagicMock(
            content='{"aml_score": 0.65, "reasoning": "High AML indicators detected."}'
        ))
        mock_llm_cls.return_value = mock_llm

        state = initial_state(high_risk_transaction)
        result = await test_graph.ainvoke(
            state, config=test_config("txn_high_001")
        )

    assert result["disposition"] in ("FLAGGED", "BLOCKED")
    assert result["processing_complete"] is True
    assert result["case_reference"] is not None
    mock_producer.publish_fraud_alert.assert_called_once()


@pytest.mark.asyncio
async def test_audit_trail_populated(
    test_graph, test_config, sample_transaction, mock_db_session, mock_producer
):
    """Every node should append to audit_trail."""
    setup_db_mocks(mock_db_session)

    with patch("src.agents.aml_detector.ChatOpenAI") as mock_llm_cls:
        mock_llm = MagicMock()
        mock_llm.ainvoke = AsyncMock(return_value=MagicMock(
            content='{"aml_score": 0.01, "reasoning": "Clean."}'
        ))
        mock_llm_cls.return_value = mock_llm

        state = initial_state(sample_transaction)
        result = await test_graph.ainvoke(
            state, config=test_config("txn_audit_test")
        )

    node_names = [e["node"] for e in result["audit_trail"]]
    # All four pipeline nodes + outcome node should appear
    for expected_node in ["transaction_screener", "entity_resolver", "aml_detector", "risk_aggregator"]:
        assert expected_node in node_names, f"Expected {expected_node} in audit_trail"
