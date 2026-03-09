"""
AIOKafka producer for fraud-alerts, aml-alerts, and case-updates topics.
Shared singleton: one producer per app instance.
Key = transaction_id/account_id for deterministic partition routing.
"""
import json
from datetime import datetime, timezone

from aiokafka import AIOKafkaProducer

from src.config.settings import settings
from src.elk.logger import get_logger
from src.kafka.topics import KafkaTopics


class AlertProducer:
    def __init__(self):
        self._producer: AIOKafkaProducer | None = None
        self._logger = get_logger(__name__)

    async def start(self) -> None:
        self._producer = AIOKafkaProducer(
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            acks="all",                     # Wait for all in-sync replicas
            enable_idempotence=True,        # Exactly-once producer semantics
            compression_type="lz4",
        )
        await self._producer.start()
        self._logger.info("kafka_producer_started")

    async def publish_fraud_alert(self, state: dict) -> None:
        risk = state.get("aggregated_risk") or {}
        tx = state["transaction"]
        payload = {
            "schema_version": "1.0",
            "transaction_id": tx["transaction_id"],
            "account_id": tx["account_id"],
            "risk_level": risk.get("risk_level"),
            "final_score": risk.get("final_score"),
            "disposition": state.get("disposition"),
            "contributing_factors": risk.get("contributing_factors", []),
            "score_breakdown": risk.get("score_breakdown", {}),
            "case_id": (state.get("case_reference") or {}).get("case_id"),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        await self._send(KafkaTopics.FRAUD_ALERTS, payload, key=tx["transaction_id"])

    async def publish_aml_alert(self, state: dict) -> None:
        aml = state.get("aml_result") or {}
        if not aml or aml.get("aml_score", 0) < 0.3:
            return  # Only publish meaningful AML signals
        tx = state["transaction"]
        payload = {
            "schema_version": "1.0",
            "transaction_id": tx["transaction_id"],
            "account_id": tx["account_id"],
            "aml_score": aml.get("aml_score"),
            "patterns_detected": aml.get("patterns_detected", []),
            "llm_reasoning": aml.get("llm_reasoning", ""),
            "case_id": (state.get("case_reference") or {}).get("case_id"),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        await self._send(KafkaTopics.AML_ALERTS, payload, key=tx["account_id"])

    async def publish_case_update(
        self, event_type: str, case_ref: dict, tx_id: str
    ) -> None:
        payload = {
            "schema_version": "1.0",
            "case_id": case_ref["case_id"],
            "event_type": event_type,  # CASE_CREATED/CASE_UPDATED/SAR_FILED/CASE_CLOSED
            "risk_level": case_ref.get("risk_level"),
            "status": case_ref.get("case_status"),
            "transaction_id": tx_id,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        await self._send(KafkaTopics.CASE_UPDATES, payload, key=case_ref["case_id"])

    async def _send(self, topic: str, payload: dict, key: str | None = None) -> None:
        if not self._producer:
            raise RuntimeError("Producer not started. Call start() first.")
        try:
            await self._producer.send_and_wait(topic, value=payload, key=key)
            self._logger.info(
                "kafka_message_published",
                topic=topic,
                key=key,
                event_type=payload.get("event_type", "N/A"),
            )
        except Exception as e:
            self._logger.error(
                "kafka_publish_failed", topic=topic, key=key, error=str(e)
            )
            raise

    async def stop(self) -> None:
        if self._producer:
            await self._producer.stop()
            self._logger.info("kafka_producer_stopped")
