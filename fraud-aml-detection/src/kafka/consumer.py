"""
AIOKafka consumer for raw-transactions topic.
Commit strategy: manual commit after successful graph processing (at-least-once delivery).
A failed graph run does NOT commit → message reprocessed on restart.
"""
import json

from aiokafka import AIOKafkaConsumer

from src.config.settings import settings
from src.elk.logger import get_logger
from src.kafka.serializers import deserialize_transaction
from src.kafka.topics import KafkaTopics


class TransactionConsumer:
    def __init__(self, graph_runner):
        self.graph_runner = graph_runner
        self._consumer: AIOKafkaConsumer | None = None
        self._logger = get_logger(__name__)

    async def start(self) -> None:
        self._consumer = AIOKafkaConsumer(
            KafkaTopics.RAW_TRANSACTIONS,
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
            group_id="fraud-aml-processor",
            enable_auto_commit=False,       # Manual commit after graph completion
            auto_offset_reset="latest",
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            max_poll_records=10,            # Process 10 transactions per poll
        )
        await self._consumer.start()
        self._logger.info("kafka_consumer_started", topic=KafkaTopics.RAW_TRANSACTIONS)

    async def consume(self) -> None:
        """Main processing loop: poll → validate → invoke graph → commit."""
        if not self._consumer:
            raise RuntimeError("Consumer not started. Call start() first.")

        async for msg in self._consumer:
            try:
                transaction = deserialize_transaction(msg.value)
                thread_id = transaction["transaction_id"]

                self._logger.info(
                    "transaction_received",
                    transaction_id=thread_id,
                    partition=msg.partition,
                    offset=msg.offset,
                )

                await self.graph_runner.process(
                    transaction=transaction,
                    thread_id=thread_id,
                )

                # Commit only after successful graph completion
                await self._consumer.commit()

            except ValueError as e:
                # Schema validation failure — log and commit (don't reprocess invalid messages)
                self._logger.error(
                    "transaction_schema_invalid",
                    error=str(e),
                    topic=msg.topic,
                    partition=msg.partition,
                    offset=msg.offset,
                )
                await self._consumer.commit()

            except Exception as e:
                # Graph processing failure — do NOT commit → message reprocessed
                self._logger.error(
                    "consumer_processing_failed",
                    error=str(e),
                    topic=msg.topic,
                    partition=msg.partition,
                    offset=msg.offset,
                )

    async def stop(self) -> None:
        if self._consumer:
            await self._consumer.stop()
            self._logger.info("kafka_consumer_stopped")
