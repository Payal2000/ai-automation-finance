"""Unit tests for the risk aggregator node."""
import asyncio

import pytest

from src.agents.risk_aggregator import run, _score_to_level, _entity_risk_score
from src.graph.state import RiskLevel


# ── Pure function tests ───────────────────────────────────────────────────────

def test_score_to_level_low():
    assert _score_to_level(0.10) == RiskLevel.LOW
    assert _score_to_level(0.34) == RiskLevel.LOW


def test_score_to_level_medium():
    assert _score_to_level(0.35) == RiskLevel.MEDIUM
    assert _score_to_level(0.59) == RiskLevel.MEDIUM


def test_score_to_level_high():
    assert _score_to_level(0.60) == RiskLevel.HIGH
    assert _score_to_level(0.79) == RiskLevel.HIGH


def test_score_to_level_critical():
    assert _score_to_level(0.80) == RiskLevel.CRITICAL
    assert _score_to_level(1.00) == RiskLevel.CRITICAL


def test_entity_risk_score_clean():
    profiles = [{
        "entity_id": "acc_1",
        "entity_type": "CUSTOMER",
        "kyc_status": "VERIFIED",
        "risk_tier": "LOW",
        "historical_risk_score": 0.1,
        "pep_match": False,
        "sanctions_match": False,
        "total_tx_30d": 10,
        "avg_amount_30d": 50.0,
        "country_exposure": ["US"],
    }]
    assert _entity_risk_score(profiles) == pytest.approx(0.1)


def test_entity_risk_score_sanctions_forces_1():
    profiles = [{
        "entity_id": "acc_2",
        "entity_type": "CUSTOMER",
        "kyc_status": "FAILED",
        "risk_tier": "SANCTIONED",
        "historical_risk_score": 0.5,
        "pep_match": True,
        "sanctions_match": True,
        "total_tx_30d": 0,
        "avg_amount_30d": 0,
        "country_exposure": [],
    }]
    assert _entity_risk_score(profiles) == 1.0


def test_entity_risk_score_pep():
    profiles = [{
        "entity_id": "acc_3",
        "entity_type": "CUSTOMER",
        "kyc_status": "ENHANCED_DD",
        "risk_tier": "PEP",
        "historical_risk_score": 0.3,
        "pep_match": True,
        "sanctions_match": False,
        "total_tx_30d": 5,
        "avg_amount_30d": 1000.0,
        "country_exposure": ["US"],
    }]
    score = _entity_risk_score(profiles)
    assert score >= 0.6   # PEP boost


def test_entity_risk_score_kyc_failed():
    profiles = [{
        "entity_id": "acc_4",
        "entity_type": "CUSTOMER",
        "kyc_status": "FAILED",
        "risk_tier": "HIGH",
        "historical_risk_score": 0.2,
        "pep_match": False,
        "sanctions_match": False,
        "total_tx_30d": 3,
        "avg_amount_30d": 200.0,
        "country_exposure": ["US"],
    }]
    score = _entity_risk_score(profiles)
    assert score >= 0.7   # KYC FAILED boost


def test_entity_risk_score_unknown():
    assert _entity_risk_score(None) == 0.4   # Unknown = moderate


# ── Async node test ───────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_aggregator_sanctions_override(low_risk_state, runnable_config):
    """Sanctions flag should override LOW scores to CRITICAL."""
    # Modify entity to have sanctions
    low_risk_state["entity_profiles"][0]["sanctions_match"] = True
    result = await run(low_risk_state, runnable_config)
    assert result["aggregated_risk"]["risk_level"] == RiskLevel.CRITICAL.value
    assert "SANCTIONS_MATCH" in result["aggregated_risk"]["contributing_factors"]


@pytest.mark.asyncio
async def test_aggregator_low_risk_produces_low(low_risk_state, runnable_config):
    result = await run(low_risk_state, runnable_config)
    assert result["aggregated_risk"]["risk_level"] == RiskLevel.LOW.value
    assert result["aggregated_risk"]["final_score"] < 0.35


@pytest.mark.asyncio
async def test_aggregator_high_risk_state(high_risk_state, runnable_config):
    result = await run(high_risk_state, runnable_config)
    # High screener + AML scores should push to HIGH or CRITICAL
    assert result["aggregated_risk"]["risk_level"] in (
        RiskLevel.HIGH.value, RiskLevel.CRITICAL.value
    )
    assert result["aggregated_risk"]["final_score"] >= 0.6


@pytest.mark.asyncio
async def test_aggregator_appends_audit_trail(low_risk_state, runnable_config):
    result = await run(low_risk_state, runnable_config)
    assert len(result["audit_trail"]) == 1
    assert result["audit_trail"][0]["node"] == "risk_aggregator"
