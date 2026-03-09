"""
POST /review/{thread_id} — Human review decision endpoint.
Called by compliance UI after analyst reviews a CRITICAL case.
Resumes the interrupted LangGraph workflow via Command(resume=...).
"""
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Request
from langchain_core.runnables import RunnableConfig
from langgraph.types import Command
from pydantic import BaseModel

from src.elk.logger import get_logger

router = APIRouter()
logger = get_logger(__name__)


class HumanDecisionRequest(BaseModel):
    reviewer_id: str
    decision: str          # "APPROVE" | "BLOCK" | "ESCALATE"
    notes: str = ""


def get_runner(request: Request):
    """Dependency: retrieves the GraphRunner from app state."""
    return request.app.state.graph_runner


@router.post("/review/{thread_id}")
async def submit_human_review(
    thread_id: str,
    body: HumanDecisionRequest,
    runner=Depends(get_runner),
):
    """
    Resume a CRITICAL transaction that was interrupted for human review.

    Args:
        thread_id: The LangGraph thread_id (== transaction_id)
        body: Reviewer decision payload

    Returns:
        Final disposition of the transaction
    """
    if body.decision not in ("APPROVE", "BLOCK", "ESCALATE"):
        raise HTTPException(
            status_code=422,
            detail=f"Invalid decision '{body.decision}'. Must be APPROVE, BLOCK, or ESCALATE.",
        )

    human_decision = {
        "reviewer_id": body.reviewer_id,
        "decision": body.decision,
        "notes": body.notes,
        "reviewed_at": datetime.now(timezone.utc).isoformat(),
    }

    logger.info(
        "human_review_submitted",
        thread_id=thread_id,
        reviewer_id=body.reviewer_id,
        decision=body.decision,
    )

    try:
        result = await runner.resume(
            thread_id=thread_id,
            human_decision=human_decision,
        )
    except Exception as e:
        logger.error("human_review_resume_failed", thread_id=thread_id, error=str(e))
        raise HTTPException(status_code=500, detail=f"Failed to resume review: {str(e)}")

    return {
        "status": "resumed",
        "thread_id": thread_id,
        "disposition": result.get("disposition"),
        "sar_id": (result.get("sar_document") or {}).get("sar_id"),
        "case_id": (result.get("case_reference") or {}).get("case_id"),
    }


@router.get("/review/pending")
async def get_pending_reviews(runner=Depends(get_runner)):
    """
    List all CRITICAL cases currently awaiting human review.
    Queries Postgres for cases with status=UNDER_REVIEW.
    """
    try:
        from src.db.repositories.case_repo import CaseRepository
        async with runner.session_factory() as session:
            repo = CaseRepository(session)
            cases = await repo.get_open_critical()
            return {
                "pending_count": len(cases),
                "cases": [
                    {
                        "case_id": c.case_id,
                        "thread_id": c.langgraph_thread_id,
                        "account_id": c.account_id,
                        "risk_level": c.risk_level,
                        "opened_at": c.opened_at.isoformat() if c.opened_at else None,
                        "sla_deadline": c.sla_deadline.isoformat() if c.sla_deadline else None,
                    }
                    for c in cases
                ],
            }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
