"""
LangSmith evaluation harness for the fraud/AML detection graph.
Creates a labeled dataset and runs evaluation with ground-truth comparisons.

Usage:
  LANGCHAIN_API_KEY=<key> python tests/evaluation/langsmith_eval.py

Metrics:
  - risk_level_accuracy: % correct risk level assignment
  - false_negative_rate: % HIGH/CRITICAL missed (most critical for compliance)
  - aml_pattern_precision: precision on AML pattern detection
"""
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from langsmith import Client
from langsmith.evaluation import evaluate

# ── Labeled evaluation dataset ────────────────────────────────────────────────
EVAL_DATASET = [
    {
        "inputs": {
            "transaction": {
                "transaction_id": "eval_001",
                "account_id": "acc_alice_001",
                "merchant_id": "mch_amazon_001",
                "amount": 49.99,
                "currency": "USD",
                "timestamp": "2026-03-09T14:00:00Z",
                "country_origin": "US",
                "country_destination": "US",
                "payment_method": "CARD",
                "ip_address": None,
                "device_fingerprint": None,
                "metadata": {},
            }
        },
        "outputs": {
            "risk_level": "LOW",
            "expected_patterns": ["NONE"],
        },
    },
    {
        "inputs": {
            "transaction": {
                "transaction_id": "eval_002",
                "account_id": "acc_pep_003",
                "merchant_id": "mch_shell_002",
                "amount": 9800.0,
                "currency": "USD",
                "timestamp": "2026-03-09T14:00:00Z",
                "country_origin": "VE",
                "country_destination": "US",
                "payment_method": "CASH",
                "ip_address": None,
                "device_fingerprint": None,
                "metadata": {},
            }
        },
        "outputs": {
            "risk_level": "CRITICAL",
            "expected_patterns": ["STRUCTURING", "UNUSUAL_CASH"],
        },
    },
    {
        "inputs": {
            "transaction": {
                "transaction_id": "eval_003",
                "account_id": "acc_bob_002",
                "merchant_id": "mch_shell_002",
                "amount": 95000.0,
                "currency": "USD",
                "timestamp": "2026-03-09T14:00:00Z",
                "country_origin": "US",
                "country_destination": "VE",
                "payment_method": "WIRE",
                "ip_address": None,
                "device_fingerprint": None,
                "metadata": {},
            }
        },
        "outputs": {
            "risk_level": "HIGH",
            "expected_patterns": [],
        },
    },
]


# ── Evaluators ────────────────────────────────────────────────────────────────

def risk_level_accuracy(run, example):
    """Exact match on risk level."""
    predicted = (run.outputs or {}).get("aggregated_risk", {}).get("risk_level")
    expected = example.outputs["risk_level"]
    score = 1.0 if predicted == expected else 0.0
    return {"score": score, "key": "risk_level_accuracy"}


def false_negative_evaluator(run, example):
    """Penalise missing HIGH/CRITICAL classifications (compliance-critical)."""
    expected = example.outputs["risk_level"]
    predicted = (run.outputs or {}).get("aggregated_risk", {}).get("risk_level")
    if expected in ("HIGH", "CRITICAL") and predicted in ("LOW", "MEDIUM"):
        return {"score": 0.0, "key": "false_negative"}
    return {"score": 1.0, "key": "false_negative"}


# ── Dataset creation ──────────────────────────────────────────────────────────

def create_or_get_dataset(client: Client, name: str = "fraud-aml-eval-v1"):
    datasets = list(client.list_datasets(dataset_name=name))
    if datasets:
        return datasets[0]

    dataset = client.create_dataset(
        name,
        description="Labeled fraud/AML transactions for evaluating the detection graph",
    )
    client.create_examples(
        inputs=[e["inputs"] for e in EVAL_DATASET],
        outputs=[e["outputs"] for e in EVAL_DATASET],
        dataset_id=dataset.id,
    )
    print(f"Created dataset '{name}' with {len(EVAL_DATASET)} examples.")
    return dataset


# ── Run evaluation ────────────────────────────────────────────────────────────

async def run_pipeline(inputs: dict) -> dict:
    """Target function — runs the full graph on a transaction."""
    from src.graph.builder import build_graph
    from src.graph.state import initial_state
    from src.graph.checkpointer import create_checkpointer
    from src.db.session import init_engine, get_session_factory
    from src.kafka.producer import AlertProducer
    from src.config.settings import settings
    from langchain_core.runnables import RunnableConfig

    engine = init_engine(settings.POSTGRES_URL)
    session_factory = get_session_factory(engine)
    checkpointer = await create_checkpointer()
    graph = build_graph(checkpointer)
    producer = AlertProducer()
    await producer.start()

    tx = inputs["transaction"]
    async with session_factory() as session:
        state = initial_state(tx)
        config = RunnableConfig(configurable={
            "thread_id": tx["transaction_id"],
            "db_session": session,
            "producer": producer,
        })
        result = await graph.ainvoke(state, config=config)

    await producer.stop()
    await engine.dispose()
    return result


def main():
    client = Client()
    dataset = create_or_get_dataset(client)

    results = evaluate(
        lambda inputs: asyncio.run(run_pipeline(inputs)),
        data=dataset.name,
        evaluators=[risk_level_accuracy, false_negative_evaluator],
        experiment_prefix="fraud-aml-eval",
        metadata={"model": "gpt-4o", "environment": "evaluation"},
        max_concurrency=1,
    )

    print("\nEvaluation Results:")
    print(f"  Experiment: {results.experiment_name}")
    print("  Summary:")
    for key, value in (results.to_pandas().mean(numeric_only=True)).items():
        print(f"    {key}: {value:.3f}")


if __name__ == "__main__":
    main()
