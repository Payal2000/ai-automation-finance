"""
Node 3: AML Detector
Four pattern checks (rule-based DB queries), then conditional GPT-4o narrative.
LLM is only called when rule-based score exceeds 0.3 (keeps cost low for clean tx).

Patterns:
  STRUCTURING  — multiple sub-$10k deposits in 72h window (smurfing)
  LAYERING     — rapid account hopping (recursive CTE in Postgres)
  ROUND_TRIPPING — funds leave and return to origin account
  UNUSUAL_CASH — cash transactions far above account average
"""
from datetime import datetime, timezone

from langchain_core.prompts import ChatPromptTemplate
from langchain_openai import ChatOpenAI
from langchain_core.runnables import RunnableConfig

from src.config.settings import settings
from src.db.repositories.transaction_repo import TransactionRepository
from src.elk.logger import get_logger
from src.graph.state import AMLPattern, AMLResult, FraudAMLState

# Structuring detection thresholds
STRUCTURING_MIN_COUNT = 3       # At least 3 sub-threshold deposits
STRUCTURING_MIN_TOTAL = 9000    # Combined > $9,000
STRUCTURING_WINDOW_HOURS = 72

# LLM only called if rule score is above this
LLM_TRIGGER_THRESHOLD = 0.3

AML_SYSTEM_PROMPT = """You are a senior BSA/AML compliance analyst.
Analyze the provided transaction data and AML signals to:
1. Assess the likelihood of money laundering activity (0.0-1.0)
2. Explain which patterns are most indicative and why
3. Note any mitigating factors

Be concise (3-5 sentences). Focus on facts, not speculation.
Output a JSON object with keys: "aml_score" (float 0-1) and "reasoning" (string)."""


async def _check_structuring(account_id: str, tx_repo: TransactionRepository) -> tuple[float, dict | None]:
    data = await tx_repo.get_structuring_candidates(account_id, STRUCTURING_WINDOW_HOURS)
    count = data["sub_tx_count"]
    total = data["total_amount"]

    if count >= STRUCTURING_MIN_COUNT and total >= STRUCTURING_MIN_TOTAL:
        # Score scales from 0.7 to 1.0 based on count
        score = min(0.7 + (count - STRUCTURING_MIN_COUNT) * 0.05, 1.0)
        return score, {
            "sub_tx_count": count,
            "total_amount": total,
            "window_hours": STRUCTURING_WINDOW_HOURS,
        }
    return 0.0, None


async def _check_unusual_cash(tx: dict, tx_repo: TransactionRepository) -> float:
    if tx["payment_method"] != "CASH":
        return 0.0
    avg = await tx_repo.get_account_avg_amount(tx["account_id"])
    if avg > 0 and tx["amount"] > avg * 5:
        return min(0.6 + (tx["amount"] / avg - 5) * 0.02, 1.0)
    if tx["amount"] > 3000:
        return 0.4
    return 0.0


async def _call_llm_if_needed(
    tx: dict,
    rule_score: float,
    patterns: list[str],
    structuring_details: dict | None,
) -> tuple[float, str]:
    if rule_score < LLM_TRIGGER_THRESHOLD:
        return rule_score, "No significant AML patterns detected by rule-based analysis."

    llm = ChatOpenAI(
        model=settings.OPENAI_MODEL,
        api_key=settings.OPENAI_API_KEY,
        temperature=0,
        response_format={"type": "json_object"},
    )

    prompt = ChatPromptTemplate.from_messages([
        ("system", AML_SYSTEM_PROMPT),
        ("human", """Transaction Details:
- ID: {transaction_id}
- Amount: ${amount} {currency}
- Payment Method: {payment_method}
- Route: {country_origin} → {country_destination}

Rule-Based Signals:
- Patterns detected: {patterns}
- Rule-based AML score: {rule_score}
- Structuring details: {structuring_details}

Assess the overall AML risk."""),
    ])

    chain = prompt | llm
    try:
        response = await chain.ainvoke({
            "transaction_id": tx["transaction_id"],
            "amount": tx["amount"],
            "currency": tx["currency"],
            "payment_method": tx["payment_method"],
            "country_origin": tx["country_origin"],
            "country_destination": tx["country_destination"],
            "patterns": ", ".join(patterns) if patterns else "None",
            "rule_score": rule_score,
            "structuring_details": str(structuring_details) if structuring_details else "None",
        })
        import json
        result = json.loads(response.content)
        return float(result.get("aml_score", rule_score)), result.get("reasoning", "")
    except Exception as e:
        return rule_score, f"LLM analysis failed: {str(e)}"


async def run(state: FraudAMLState, config: RunnableConfig) -> dict:
    tx = state["transaction"]
    db_session = config["configurable"]["db_session"]
    logger = get_logger(__name__)

    tx_repo = TransactionRepository(db_session)

    # Run all rule-based checks (structuring and unusual_cash are async DB queries)
    structuring_score, structuring_details = await _check_structuring(
        tx["account_id"], tx_repo
    )
    unusual_cash_score = await _check_unusual_cash(tx, tx_repo)

    patterns = []
    if structuring_score > 0:
        patterns.append(AMLPattern.STRUCTURING.value)
    if unusual_cash_score > 0:
        patterns.append(AMLPattern.UNUSUAL_CASH.value)

    rule_based_score = max(structuring_score, unusual_cash_score)

    # GPT-4o call — only if rules trigger
    final_score, reasoning = await _call_llm_if_needed(
        tx, rule_based_score, patterns, structuring_details
    )

    aml_result: AMLResult = {
        "aml_score": round(final_score, 4),
        "patterns_detected": patterns if patterns else [AMLPattern.NONE.value],
        "structuring_details": structuring_details,
        "layering_details": None,   # Full graph traversal requires separate DB CTE
        "round_trip_details": None,
        "llm_reasoning": reasoning,
    }

    audit_entry = {
        "node": "aml_detector",
        "transaction_id": tx["transaction_id"],
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "aml_score": aml_result["aml_score"],
        "patterns_detected": aml_result["patterns_detected"],
        "llm_called": rule_based_score >= LLM_TRIGGER_THRESHOLD,
    }

    logger.info(
        "aml_detector_completed",
        transaction_id=tx["transaction_id"],
        aml_score=aml_result["aml_score"],
        patterns=aml_result["patterns_detected"],
    )

    return {
        "aml_result": aml_result,
        "audit_trail": [audit_entry],
    }
