"""
LangGraph StateGraph construction.
Nodes → edges → conditional routing → compiled graph with Postgres checkpointer.

Topology:
  START
    → transaction_screener
    → entity_resolver
    → aml_detector
    → risk_aggregator
    → [conditional: route_by_risk]
        LOW      → auto_clear     → publish_outcome → END
        MED/HIGH → case_manager   → publish_outcome → END
        CRITICAL → human_review   → sar_generator   → publish_outcome → END
"""
from langgraph.graph import END, START, StateGraph

from src.agents import (
    aml_detector,
    case_manager,
    entity_resolver,
    human_review,
    risk_aggregator,
    sar_generator,
    transaction_screener,
)
from src.agents.case_manager import auto_clear_node, publish_outcome_node
from src.graph.checkpointer import create_checkpointer
from src.graph.router import route_after_human_review, route_by_risk
from src.graph.state import FraudAMLState


def build_graph(checkpointer):
    """
    Build and compile the fraud/AML detection StateGraph.

    Args:
        checkpointer: AsyncPostgresSaver instance (created via create_checkpointer())

    Returns:
        Compiled LangGraph with interrupt_before=["human_review"]
    """
    builder = StateGraph(FraudAMLState)

    # ── Register nodes ────────────────────────────────────────────────────────
    builder.add_node("transaction_screener", transaction_screener.run)
    builder.add_node("entity_resolver", entity_resolver.run)
    builder.add_node("aml_detector", aml_detector.run)
    builder.add_node("risk_aggregator", risk_aggregator.run)
    builder.add_node("case_manager", case_manager.run)
    builder.add_node("human_review", human_review.run)
    builder.add_node("sar_generator", sar_generator.run)
    builder.add_node("auto_clear", auto_clear_node)
    builder.add_node("publish_outcome", publish_outcome_node)

    # ── Linear pipeline edges ─────────────────────────────────────────────────
    builder.add_edge(START, "transaction_screener")
    builder.add_edge("transaction_screener", "entity_resolver")
    builder.add_edge("entity_resolver", "aml_detector")
    builder.add_edge("aml_detector", "risk_aggregator")

    # ── Conditional routing after risk aggregation ────────────────────────────
    builder.add_conditional_edges(
        "risk_aggregator",
        route_by_risk,
        {
            "auto_clear": "auto_clear",
            "case_manager": "case_manager",
            "human_review": "human_review",
        },
    )

    # ── Post-processing edges ─────────────────────────────────────────────────
    builder.add_edge("case_manager", "publish_outcome")
    builder.add_edge("auto_clear", "publish_outcome")

    # After human review: CRITICAL → SAR, others → publish_outcome
    builder.add_conditional_edges(
        "human_review",
        route_after_human_review,
        {
            "sar_generator": "sar_generator",
            "publish_outcome": "publish_outcome",
        },
    )

    builder.add_edge("sar_generator", "publish_outcome")
    builder.add_edge("publish_outcome", END)

    # Compile with checkpointer and interrupt_before for human review
    return builder.compile(
        checkpointer=checkpointer,
        interrupt_before=["human_review"],
    )


async def create_compiled_graph():
    """Convenience function: create checkpointer + compile graph."""
    checkpointer = await create_checkpointer()
    return build_graph(checkpointer), checkpointer
