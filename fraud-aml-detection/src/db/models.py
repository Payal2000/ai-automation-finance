"""
SQLAlchemy ORM models for the fraud/AML detection system.
Five tables:
  - transactions  : raw events + risk decisions
  - entities      : customer/merchant profiles with KYC and risk tiers
  - cases         : fraud/AML case management
  - alerts        : individual alert records linked to cases
  - audit_log     : append-only compliance trail (never update/delete)
"""
import uuid
from datetime import datetime

from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    DateTime,
    Enum as SAEnum,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    func,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, relationship


class Base(DeclarativeBase):
    pass


RISK_LEVEL_ENUM = SAEnum(
    "LOW", "MEDIUM", "HIGH", "CRITICAL", name="risk_level_enum", create_type=True
)


# ── transactions ──────────────────────────────────────────────────────────────
class Transaction(Base):
    __tablename__ = "transactions"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    transaction_id = Column(String(100), unique=True, nullable=False, index=True)
    account_id = Column(String(100), nullable=False, index=True)
    merchant_id = Column(String(100), nullable=False, index=True)
    amount = Column(Float, nullable=False)
    currency = Column(String(3), nullable=False)
    payment_method = Column(String(20), nullable=False)  # WIRE/ACH/CARD/CRYPTO/CASH
    country_origin = Column(String(2), nullable=False)
    country_dest = Column(String(2), nullable=False)
    ip_address = Column(String(45))  # IPv4 + IPv6
    device_fp = Column(String(255))
    raw_payload = Column(JSONB, nullable=False)  # Full original event
    risk_level = Column(RISK_LEVEL_ENUM)
    final_score = Column(Float)
    disposition = Column(String(20))  # CLEARED/FLAGGED/BLOCKED/SAR_FILED
    screener_signals = Column(JSONB)
    aml_patterns = Column(ARRAY(String))
    aml_score = Column(Float)
    processed_at = Column(DateTime(timezone=True), server_default=func.now())
    created_at = Column(DateTime(timezone=True), server_default=func.now())

    alerts = relationship("Alert", back_populates="transaction")

    __table_args__ = (
        Index("ix_transactions_account_created", "account_id", "created_at"),
        Index("ix_transactions_risk_level", "risk_level"),
        Index("ix_transactions_processed_at", "processed_at"),
    )


# ── entities ──────────────────────────────────────────────────────────────────
class Entity(Base):
    __tablename__ = "entities"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    entity_id = Column(String(100), unique=True, nullable=False, index=True)
    entity_type = Column(String(20), nullable=False)  # CUSTOMER | MERCHANT
    full_name = Column(String(500))
    email = Column(String(255))
    phone = Column(String(50))
    date_of_birth = Column(String(10))  # YYYY-MM-DD
    nationality = Column(String(2))
    country_of_res = Column(String(2))
    kyc_status = Column(
        String(20), nullable=False, default="PENDING"
    )  # VERIFIED/PENDING/FAILED/ENHANCED_DD
    kyc_verified_at = Column(DateTime(timezone=True))
    risk_tier = Column(
        String(20), nullable=False, default="LOW"
    )  # LOW/MEDIUM/HIGH/PEP/SANCTIONED
    risk_score = Column(Float, default=0.0)  # 0.0-1.0 rolling 90-day score
    pep_flag = Column(Boolean, default=False)
    sanctions_flag = Column(Boolean, default=False)
    sanctions_list = Column(ARRAY(String))  # ["OFAC_SDN", "EU_CONSOLIDATED"]
    country_exposure = Column(ARRAY(String))  # Countries transacted with
    total_tx_count = Column(Integer, default=0)
    total_tx_volume = Column(Float, default=0.0)
    avg_monthly_vol = Column(Float, default=0.0)
    last_seen_at = Column(DateTime(timezone=True))
    extra_attributes = Column(JSONB, default=dict)  # Extensible KYC fields
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(DateTime(timezone=True), onupdate=func.now())

    __table_args__ = (
        Index("ix_entities_kyc_status", "kyc_status"),
        Index("ix_entities_risk_tier", "risk_tier"),
        Index("ix_entities_pep_sanctions", "pep_flag", "sanctions_flag"),
    )


# ── cases ─────────────────────────────────────────────────────────────────────
class Case(Base):
    __tablename__ = "cases"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    case_id = Column(String(100), unique=True, nullable=False, index=True)
    case_type = Column(String(20), nullable=False)  # FRAUD | AML | COMBINED
    risk_level = Column(RISK_LEVEL_ENUM, nullable=False)
    status = Column(
        String(20), nullable=False, default="PENDING"
    )  # PENDING/ACTIVE/UNDER_REVIEW/SAR_FILED/CLOSED
    priority = Column(Integer, default=5)  # 1 (highest) - 10 (lowest)
    account_id = Column(String(100), nullable=False, index=True)
    primary_tx_id = Column(String(100), nullable=False)  # Triggering transaction
    related_tx_ids = Column(ARRAY(String), default=list)  # Linked transactions
    assigned_agent = Column(String(100))  # "SYSTEM" or human reviewer ID
    reviewer_id = Column(String(100))  # Human reviewer (post-interrupt)
    reviewer_notes = Column(Text)
    final_decision = Column(String(20))  # APPROVE/BLOCK/ESCALATE
    sar_id = Column(String(100))  # If SAR was filed
    sar_filed_at = Column(DateTime(timezone=True))
    langgraph_thread_id = Column(String(255), index=True)  # Links to checkpoint state
    summary = Column(Text)  # LLM-generated case summary
    opened_at = Column(DateTime(timezone=True), server_default=func.now())
    closed_at = Column(DateTime(timezone=True))
    sla_deadline = Column(DateTime(timezone=True))  # Regulatory SLA timer
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(DateTime(timezone=True), onupdate=func.now())

    alerts = relationship("Alert", back_populates="case")

    __table_args__ = (
        Index("ix_cases_status_risk", "status", "risk_level"),
        Index("ix_cases_account_id", "account_id"),
        Index("ix_cases_sla_deadline", "sla_deadline"),
    )


# ── alerts ────────────────────────────────────────────────────────────────────
class Alert(Base):
    __tablename__ = "alerts"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    alert_id = Column(String(100), unique=True, nullable=False, index=True)
    alert_type = Column(
        String(50), nullable=False
    )  # VELOCITY/AML_STRUCTURING/GEO_ANOMALY/etc.
    severity = Column(String(20), nullable=False)  # INFO/WARNING/HIGH/CRITICAL
    score = Column(Float)
    transaction_id = Column(
        String(100),
        ForeignKey("transactions.transaction_id"),
        nullable=False,
        index=True,
    )
    case_id = Column(String(100), ForeignKey("cases.case_id"), index=True)
    description = Column(Text)
    evidence = Column(JSONB)  # Supporting data for the alert
    rule_triggered = Column(String(100))  # Which rule/model fired
    status = Column(
        String(20), default="OPEN"
    )  # OPEN/ACKNOWLEDGED/RESOLVED/FALSE_POSITIVE
    acknowledged_at = Column(DateTime(timezone=True))
    resolved_at = Column(DateTime(timezone=True))
    created_at = Column(DateTime(timezone=True), server_default=func.now())

    transaction = relationship("Transaction", back_populates="alerts")
    case = relationship("Case", back_populates="alerts")

    __table_args__ = (
        Index("ix_alerts_type_severity", "alert_type", "severity"),
        Index("ix_alerts_status", "status"),
    )


# ── audit_log ─────────────────────────────────────────────────────────────────
class AuditLog(Base):
    """
    Append-only. Never update or delete rows — immutable compliance trail.
    No FK constraints so log survives if referenced entities are archived.
    Enforce immutability with a Postgres trigger in init-db.sql.
    """

    __tablename__ = "audit_log"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    event_id = Column(UUID(as_uuid=True), default=uuid.uuid4, unique=True)
    event_type = Column(
        String(100), nullable=False
    )  # GRAPH_NODE_EXECUTED/CASE_CREATED/etc.
    actor = Column(String(100), nullable=False)  # "SYSTEM" or user_id
    transaction_id = Column(String(100), index=True)
    case_id = Column(String(100), index=True)
    entity_id = Column(String(100), index=True)
    node_name = Column(String(100))  # LangGraph node that generated this
    before_state = Column(JSONB)  # State snapshot before change
    after_state = Column(JSONB)  # State snapshot after change
    delta = Column(JSONB)  # Only the changed fields
    ip_address = Column(String(45))
    user_agent = Column(String(500))
    metadata_ = Column("metadata", JSONB, default=dict)
    created_at = Column(
        DateTime(timezone=True), server_default=func.now(), index=True
    )
