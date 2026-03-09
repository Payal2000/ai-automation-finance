"""
Fraud & AML Detection System — Entry Point

Startup sequence:
  1. Load settings (Pydantic BaseSettings from .env)
  2. Init async Postgres engine + session factory
  3. Init AsyncPostgresSaver for LangGraph checkpoints
  4. Compile LangGraph StateGraph
  5. Start AIOKafkaProducer (shared singleton)
  6. Build FastAPI app + attach GraphRunner
  7. Start AIOKafkaConsumer loop + uvicorn server (concurrent via asyncio.gather)
  8. Graceful shutdown on SIGINT/SIGTERM

GraphRunner:
  - process()   — called by Kafka consumer for each new transaction
  - resume()    — called by FastAPI /review endpoint to resume CRITICAL cases
"""
import asyncio
import signal

import uvicorn
from langchain_core.runnables import RunnableConfig
from langgraph.types import Command

from src.api.app import create_app
from src.config.settings import settings
from src.db.session import get_session, init_engine, get_session_factory
from src.elk.logger import get_logger
from src.graph.builder import build_graph
from src.graph.checkpointer import create_checkpointer
from src.graph.state import FraudAMLState, initial_state
from src.kafka.consumer import TransactionConsumer
from src.kafka.producer import AlertProducer

logger = get_logger(__name__)


class GraphRunner:
    """
    Owns the compiled graph.
    Injected into the Kafka consumer and the FastAPI app.
    """

    def __init__(self, graph, producer: AlertProducer, session_factory):
        self.graph = graph
        self.producer = producer
        self.session_factory = session_factory

    async def process(self, transaction: dict, thread_id: str):
        """Called by Kafka consumer for each new transaction."""
        async with self.session_factory() as session:
            state = initial_state(transaction)
            config = RunnableConfig(
                configurable={
                    "thread_id": thread_id,
                    "db_session": session,
                    "producer": self.producer,
                },
                tags=["fraud-aml", settings.ENVIRONMENT],
                metadata={
                    "transaction_id": transaction["transaction_id"],
                    "account_id": transaction["account_id"],
                    "environment": settings.ENVIRONMENT,
                },
                run_name=f"fraud_aml_{thread_id}",
            )
            # Returns at interrupt point for CRITICAL cases, or at END for others
            result = await self.graph.ainvoke(state, config=config)
            return result

    async def resume(self, thread_id: str, human_decision: dict):
        """Called by FastAPI /review endpoint to resume interrupted workflows."""
        config = RunnableConfig(
            configurable={"thread_id": thread_id},
            metadata={
                "resumed_by": human_decision.get("reviewer_id"),
                "environment": settings.ENVIRONMENT,
            },
            run_name=f"fraud_aml_resume_{thread_id}",
        )
        # graph.ainvoke with Command(resume=...) continues from the interrupt point
        result = await self.graph.ainvoke(
            Command(resume=human_decision),
            config=config,
        )
        return result


async def main():
    logger.info("starting_fraud_aml_system", environment=settings.ENVIRONMENT)

    # 1. Database
    engine = init_engine(settings.POSTGRES_URL)
    session_factory = get_session_factory(engine)

    # 2. LangGraph checkpointer (psycopg3 driver, creates checkpoint tables)
    checkpointer = await create_checkpointer()
    logger.info("checkpointer_initialized")

    # 3. Compile graph
    graph = build_graph(checkpointer)
    logger.info("langgraph_compiled")

    # 4. Kafka producer
    producer = AlertProducer()
    await producer.start()

    # 5. Graph runner
    runner = GraphRunner(graph, producer, session_factory)

    # 6. FastAPI
    app = create_app(runner)
    uvicorn_config = uvicorn.Config(
        app,
        host=settings.API_HOST,
        port=settings.API_PORT,
        loop="asyncio",
        log_level=settings.LOG_LEVEL.lower(),
        access_log=False,  # JSON logger handles access logging
    )
    server = uvicorn.Server(uvicorn_config)

    # 7. Kafka consumer
    consumer = TransactionConsumer(runner)
    await consumer.start()

    # 8. Graceful shutdown event
    shutdown = asyncio.Event()

    def _handle_signal():
        logger.info("shutdown_signal_received")
        shutdown.set()

    loop = asyncio.get_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _handle_signal)

    logger.info(
        "system_ready",
        api_port=settings.API_PORT,
        kafka_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
    )

    # Run Kafka consumer + API server concurrently
    try:
        await asyncio.gather(
            server.serve(),
            consumer.consume(),
            shutdown.wait(),
        )
    finally:
        logger.info("shutting_down")
        await consumer.stop()
        await producer.stop()
        await engine.dispose()
        logger.info("shutdown_complete")


if __name__ == "__main__":
    asyncio.run(main())
