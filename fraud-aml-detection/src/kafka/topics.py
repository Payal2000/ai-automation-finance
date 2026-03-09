"""Kafka topic name constants."""


class KafkaTopics:
    RAW_TRANSACTIONS = "raw-transactions"  # Inbound: payment processor → system
    FRAUD_ALERTS = "fraud-alerts"          # Outbound: fraud decisions
    AML_ALERTS = "aml-alerts"              # Outbound: AML pattern matches
    CASE_UPDATES = "case-updates"          # Outbound: case lifecycle events
