"""
Send synthetic test transactions to the raw-transactions Kafka topic.
Usage:
  python scripts/send_test_transaction.py --risk low
  python scripts/send_test_transaction.py --risk high
  python scripts/send_test_transaction.py --risk critical
  python scripts/send_test_transaction.py --risk critical --count 3
"""
import argparse
import asyncio
import json
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from aiokafka import AIOKafkaProducer

from src.config.settings import settings
from src.kafka.topics import KafkaTopics


def make_transaction(risk: str) -> dict:
    """Generate a synthetic transaction payload for the given risk level."""
    tx_id = f"txn_{uuid.uuid4().hex[:12]}"
    base = {
        "schema_version": "1.0",
        "transaction_id": tx_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "currency": "USD",
        "ip_address": "192.168.1.100",
        "device_fingerprint": f"fp_{uuid.uuid4().hex[:8]}",
        "metadata": {"channel": "mobile", "test": True},
    }

    if risk == "low":
        return {
            **base,
            "account_id": "acc_alice_001",
            "merchant_id": "mch_amazon_001",
            "amount": 49.99,
            "payment_method": "CARD",
            "country_origin": "US",
            "country_destination": "US",
        }
    elif risk == "medium":
        return {
            **base,
            "account_id": "acc_bob_002",
            "merchant_id": "mch_amazon_001",
            "amount": 8500.0,
            "payment_method": "WIRE",
            "country_origin": "US",
            "country_destination": "MX",
        }
    elif risk == "high":
        return {
            **base,
            "account_id": "acc_bob_002",
            "merchant_id": "mch_shell_002",
            "amount": 95000.0,
            "payment_method": "WIRE",
            "country_origin": "US",
            "country_destination": "VE",
        }
    elif risk == "critical":
        return {
            **base,
            "account_id": "acc_pep_003",
            "merchant_id": "mch_shell_002",
            "amount": 9800.0,
            "payment_method": "CASH",
            "country_origin": "VE",
            "country_destination": "US",
        }
    elif risk == "sanctioned":
        return {
            **base,
            "account_id": "acc_sanctioned_004",
            "merchant_id": "mch_shell_002",
            "amount": 500000.0,
            "payment_method": "WIRE",
            "country_origin": "RU",
            "country_destination": "KP",
        }
    else:
        raise ValueError(f"Unknown risk level: {risk}")


async def send(risk: str, count: int):
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
    )
    await producer.start()
    try:
        for i in range(count):
            tx = make_transaction(risk)
            await producer.send_and_wait(
                KafkaTopics.RAW_TRANSACTIONS,
                value=tx,
                key=tx["transaction_id"],
            )
            print(f"  [{i+1}/{count}] Sent {risk.upper()} transaction: {tx['transaction_id']}")
            print(f"         account={tx['account_id']}, amount=${tx['amount']}, "
                  f"route={tx['country_origin']}→{tx['country_destination']}")
    finally:
        await producer.stop()

    print(f"\nSent {count} {risk.upper()} transaction(s) to {KafkaTopics.RAW_TRANSACTIONS}")
    if risk == "critical":
        print("\nThis is a CRITICAL transaction. The graph will pause for human review.")
        print("Resume with:")
        print('  curl -X POST http://localhost:8000/api/v1/review/<thread_id> \\')
        print('       -H "Content-Type: application/json" \\')
        print('       -d \'{"reviewer_id":"analyst1","decision":"BLOCK","notes":"Confirmed suspicious"}\'')


def main():
    parser = argparse.ArgumentParser(description="Send test transactions to Kafka")
    parser.add_argument(
        "--risk",
        choices=["low", "medium", "high", "critical", "sanctioned"],
        default="low",
        help="Risk level of the test transaction",
    )
    parser.add_argument("--count", type=int, default=1, help="Number of transactions to send")
    args = parser.parse_args()
    asyncio.run(send(args.risk, args.count))


if __name__ == "__main__":
    main()
