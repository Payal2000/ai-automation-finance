"""
Node 7: SAR Generator (Suspicious Activity Report)
Uses GPT-4o with JSON structured output to generate a FinCEN-compliant SAR narrative.
Only runs for CRITICAL risk cases after human review.
"""
import json
import uuid
from datetime import datetime, timezone

from langchain_core.prompts import ChatPromptTemplate
from langchain_core.runnables import RunnableConfig
from langchain_openai import ChatOpenAI

from src.config.settings import settings
from src.db.repositories.case_repo import CaseRepository
from src.elk.logger import get_logger
from src.graph.state import FraudAMLState, SARDocument

SAR_SYSTEM_PROMPT = """You are a senior BSA/AML compliance officer generating a
Suspicious Activity Report (SAR) narrative for FinCEN filing.

You MUST:
1. Describe the suspicious activity in plain, factual language
2. Identify the subject(s) and their relationship to the activity
3. Explain WHY the activity is suspicious (not just that it is)
4. Reference specific transactions, amounts, dates, and detected patterns
5. Note the risk tier and KYC status of involved entities
6. Follow FinCEN guidance on narrative structure (who, what, when, where, why)

Do NOT speculate. Use only the evidence provided.

Output a JSON object with keys:
  - "filing_type": "INITIAL" or "CONTINUING"
  - "narrative": full SAR narrative text (3-5 paragraphs)
  - "subject_info": object summarizing the primary subject
  - "transaction_summary": object summarizing key transaction details
  - "key_findings": list of bullet-point findings
"""


async def run(state: FraudAMLState, config: RunnableConfig) -> dict:
    tx = state["transaction"]
    db_session = config["configurable"]["db_session"]
    logger = get_logger(__name__)

    risk = state.get("aggregated_risk") or {}
    aml = state.get("aml_result") or {}
    entity_profiles = state.get("entity_profiles") or []
    human_review = state.get("human_review") or {}
    case_ref = state.get("case_reference") or {}

    llm = ChatOpenAI(
        model=settings.OPENAI_MODEL,
        api_key=settings.OPENAI_API_KEY,
        temperature=0,
        response_format={"type": "json_object"},
    )

    prompt = ChatPromptTemplate.from_messages([
        ("system", SAR_SYSTEM_PROMPT),
        ("human", """
Case Details:
  Case ID: {case_id}
  Risk Level: {risk_level}
  Final Score: {final_score}
  Contributing Factors: {contributing_factors}

Transaction Details:
  ID: {transaction_id}
  Amount: ${amount} {currency}
  Payment Method: {payment_method}
  Date/Time: {timestamp}
  Route: {country_origin} → {country_destination}

AML Findings:
  Overall AML Score: {aml_score}
  Patterns Detected: {patterns_detected}
  AML Analysis: {aml_reasoning}

Entity Profiles:
{entity_info}

Human Review Decision:
  Reviewer: {reviewer_id}
  Decision: {decision}
  Notes: {notes}

Generate a complete SAR filing document.
"""),
    ])

    entity_info = "\n".join([
        f"  - {p['entity_type']} {p['entity_id']}: KYC={p['kyc_status']}, "
        f"Risk Tier={p['risk_tier']}, PEP={p['pep_match']}, Sanctions={p['sanctions_match']}"
        for p in entity_profiles
    ])

    chain = prompt | llm

    try:
        response = await chain.ainvoke({
            "case_id": case_ref.get("case_id", "UNKNOWN"),
            "risk_level": risk.get("risk_level"),
            "final_score": risk.get("final_score"),
            "contributing_factors": ", ".join(risk.get("contributing_factors", [])),
            "transaction_id": tx["transaction_id"],
            "amount": tx["amount"],
            "currency": tx["currency"],
            "payment_method": tx["payment_method"],
            "timestamp": tx["timestamp"],
            "country_origin": tx["country_origin"],
            "country_destination": tx["country_destination"],
            "aml_score": aml.get("aml_score"),
            "patterns_detected": ", ".join(aml.get("patterns_detected", [])),
            "aml_reasoning": aml.get("llm_reasoning", ""),
            "entity_info": entity_info or "No entity profiles available.",
            "reviewer_id": human_review.get("reviewer_id", "N/A"),
            "decision": human_review.get("decision", "BLOCK"),
            "notes": human_review.get("notes", ""),
        })

        sar_data = json.loads(response.content)
    except Exception as e:
        logger.error("sar_generation_failed", error=str(e), transaction_id=tx["transaction_id"])
        sar_data = {
            "filing_type": "INITIAL",
            "narrative": f"SAR generation failed: {str(e)}. Manual review required.",
            "subject_info": {},
            "transaction_summary": {},
            "key_findings": [],
        }

    sar_id = f"SAR-{uuid.uuid4().hex[:8].upper()}"

    sar_document: SARDocument = {
        "sar_id": sar_id,
        "filing_type": sar_data.get("filing_type", "INITIAL"),
        "narrative": sar_data.get("narrative", ""),
        "subject_info": sar_data.get("subject_info", {}),
        "transaction_summary": sar_data.get("transaction_summary", {}),
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }

    # Update case with SAR ID
    if case_ref.get("case_id") and db_session:
        case_repo = CaseRepository(db_session)
        await case_repo.update_status(
            case_id=case_ref["case_id"],
            status="SAR_FILED",
            sar_id=sar_id,
        )

    logger.info(
        "sar_generated",
        transaction_id=tx["transaction_id"],
        sar_id=sar_id,
        case_id=case_ref.get("case_id"),
        filing_type=sar_document["filing_type"],
    )

    return {
        "sar_document": sar_document,
        "disposition": "SAR_FILED",
        "audit_trail": [{
            "node": "sar_generator",
            "transaction_id": tx["transaction_id"],
            "case_id": case_ref.get("case_id"),
            "sar_id": sar_id,
            "timestamp": sar_document["generated_at"],
        }],
    }
