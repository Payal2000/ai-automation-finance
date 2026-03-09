"""Kafka message serialization and validation."""
import json
from typing import Any

from pydantic import BaseModel, ValidationError


class TransactionMessage(BaseModel):
    schema_version: str = "1.0"
    transaction_id: str
    account_id: str
    merchant_id: str
    amount: float
    currency: str
    timestamp: str
    country_origin: str
    country_destination: str
    payment_method: str
    ip_address: str | None = None
    device_fingerprint: str | None = None
    metadata: dict[str, Any] = {}


def serialize(data: dict) -> bytes:
    return json.dumps(data).encode("utf-8")


def deserialize(raw: bytes) -> dict:
    return json.loads(raw.decode("utf-8"))


def deserialize_transaction(raw: dict) -> dict:
    """Validate and normalize a raw transaction message."""
    try:
        msg = TransactionMessage(**raw)
        return msg.model_dump()
    except ValidationError as e:
        raise ValueError(f"Invalid transaction message: {e}") from e
