"""Initial schema — all tables + audit log immutability trigger.

Revision ID: 001
Revises:
Create Date: 2026-03-09
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, UUID

revision: str = "001"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # Create risk_level enum type
    op.execute(
        "CREATE TYPE risk_level_enum AS ENUM ('LOW', 'MEDIUM', 'HIGH', 'CRITICAL')"
    )

    # ── transactions ──────────────────────────────────────────────────────────
    op.create_table(
        "transactions",
        sa.Column("id", UUID(as_uuid=True), primary_key=True),
        sa.Column("transaction_id", sa.String(100), unique=True, nullable=False),
        sa.Column("account_id", sa.String(100), nullable=False),
        sa.Column("merchant_id", sa.String(100), nullable=False),
        sa.Column("amount", sa.Float, nullable=False),
        sa.Column("currency", sa.String(3), nullable=False),
        sa.Column("payment_method", sa.String(20), nullable=False),
        sa.Column("country_origin", sa.String(2), nullable=False),
        sa.Column("country_dest", sa.String(2), nullable=False),
        sa.Column("ip_address", sa.String(45)),
        sa.Column("device_fp", sa.String(255)),
        sa.Column("raw_payload", JSONB, nullable=False),
        sa.Column(
            "risk_level",
            sa.Enum("LOW", "MEDIUM", "HIGH", "CRITICAL", name="risk_level_enum"),
        ),
        sa.Column("final_score", sa.Float),
        sa.Column("disposition", sa.String(20)),
        sa.Column("screener_signals", JSONB),
        sa.Column("aml_patterns", ARRAY(sa.String)),
        sa.Column("aml_score", sa.Float),
        sa.Column(
            "processed_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
        ),
    )
    op.create_index("ix_transactions_account_id", "transactions", ["account_id"])
    op.create_index(
        "ix_transactions_account_created", "transactions", ["account_id", "created_at"]
    )
    op.create_index("ix_transactions_risk_level", "transactions", ["risk_level"])
    op.create_index("ix_transactions_transaction_id", "transactions", ["transaction_id"])

    # ── entities ──────────────────────────────────────────────────────────────
    op.create_table(
        "entities",
        sa.Column("id", UUID(as_uuid=True), primary_key=True),
        sa.Column("entity_id", sa.String(100), unique=True, nullable=False),
        sa.Column("entity_type", sa.String(20), nullable=False),
        sa.Column("full_name", sa.String(500)),
        sa.Column("email", sa.String(255)),
        sa.Column("phone", sa.String(50)),
        sa.Column("date_of_birth", sa.String(10)),
        sa.Column("nationality", sa.String(2)),
        sa.Column("country_of_res", sa.String(2)),
        sa.Column("kyc_status", sa.String(20), nullable=False, server_default="PENDING"),
        sa.Column("kyc_verified_at", sa.DateTime(timezone=True)),
        sa.Column("risk_tier", sa.String(20), nullable=False, server_default="LOW"),
        sa.Column("risk_score", sa.Float, server_default="0.0"),
        sa.Column("pep_flag", sa.Boolean, server_default="false"),
        sa.Column("sanctions_flag", sa.Boolean, server_default="false"),
        sa.Column("sanctions_list", ARRAY(sa.String)),
        sa.Column("country_exposure", ARRAY(sa.String)),
        sa.Column("total_tx_count", sa.Integer, server_default="0"),
        sa.Column("total_tx_volume", sa.Float, server_default="0.0"),
        sa.Column("avg_monthly_vol", sa.Float, server_default="0.0"),
        sa.Column("last_seen_at", sa.DateTime(timezone=True)),
        sa.Column("extra_attributes", JSONB, server_default="{}"),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
        ),
        sa.Column("updated_at", sa.DateTime(timezone=True)),
    )
    op.create_index("ix_entities_entity_id", "entities", ["entity_id"])
    op.create_index("ix_entities_kyc_status", "entities", ["kyc_status"])
    op.create_index("ix_entities_risk_tier", "entities", ["risk_tier"])
    op.create_index(
        "ix_entities_pep_sanctions", "entities", ["pep_flag", "sanctions_flag"]
    )

    # ── cases ─────────────────────────────────────────────────────────────────
    op.create_table(
        "cases",
        sa.Column("id", UUID(as_uuid=True), primary_key=True),
        sa.Column("case_id", sa.String(100), unique=True, nullable=False),
        sa.Column("case_type", sa.String(20), nullable=False),
        sa.Column(
            "risk_level",
            sa.Enum("LOW", "MEDIUM", "HIGH", "CRITICAL", name="risk_level_enum"),
            nullable=False,
        ),
        sa.Column("status", sa.String(20), nullable=False, server_default="PENDING"),
        sa.Column("priority", sa.Integer, server_default="5"),
        sa.Column("account_id", sa.String(100), nullable=False),
        sa.Column("primary_tx_id", sa.String(100), nullable=False),
        sa.Column("related_tx_ids", ARRAY(sa.String)),
        sa.Column("assigned_agent", sa.String(100)),
        sa.Column("reviewer_id", sa.String(100)),
        sa.Column("reviewer_notes", sa.Text),
        sa.Column("final_decision", sa.String(20)),
        sa.Column("sar_id", sa.String(100)),
        sa.Column("sar_filed_at", sa.DateTime(timezone=True)),
        sa.Column("langgraph_thread_id", sa.String(255)),
        sa.Column("summary", sa.Text),
        sa.Column("opened_at", sa.DateTime(timezone=True), server_default=sa.text("now()")),
        sa.Column("closed_at", sa.DateTime(timezone=True)),
        sa.Column("sla_deadline", sa.DateTime(timezone=True)),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True)),
    )
    op.create_index("ix_cases_case_id", "cases", ["case_id"])
    op.create_index("ix_cases_account_id", "cases", ["account_id"])
    op.create_index("ix_cases_status_risk", "cases", ["status", "risk_level"])
    op.create_index("ix_cases_sla_deadline", "cases", ["sla_deadline"])
    op.create_index("ix_cases_langgraph_thread_id", "cases", ["langgraph_thread_id"])

    # ── alerts ────────────────────────────────────────────────────────────────
    op.create_table(
        "alerts",
        sa.Column("id", UUID(as_uuid=True), primary_key=True),
        sa.Column("alert_id", sa.String(100), unique=True, nullable=False),
        sa.Column("alert_type", sa.String(50), nullable=False),
        sa.Column("severity", sa.String(20), nullable=False),
        sa.Column("score", sa.Float),
        sa.Column(
            "transaction_id",
            sa.String(100),
            sa.ForeignKey("transactions.transaction_id"),
            nullable=False,
        ),
        sa.Column("case_id", sa.String(100), sa.ForeignKey("cases.case_id")),
        sa.Column("description", sa.Text),
        sa.Column("evidence", JSONB),
        sa.Column("rule_triggered", sa.String(100)),
        sa.Column("status", sa.String(20), server_default="OPEN"),
        sa.Column("acknowledged_at", sa.DateTime(timezone=True)),
        sa.Column("resolved_at", sa.DateTime(timezone=True)),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()")),
    )
    op.create_index("ix_alerts_alert_id", "alerts", ["alert_id"])
    op.create_index("ix_alerts_transaction_id", "alerts", ["transaction_id"])
    op.create_index("ix_alerts_case_id", "alerts", ["case_id"])
    op.create_index("ix_alerts_type_severity", "alerts", ["alert_type", "severity"])
    op.create_index("ix_alerts_status", "alerts", ["status"])

    # ── audit_log ─────────────────────────────────────────────────────────────
    op.create_table(
        "audit_log",
        sa.Column("id", sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column("event_id", UUID(as_uuid=True), unique=True),
        sa.Column("event_type", sa.String(100), nullable=False),
        sa.Column("actor", sa.String(100), nullable=False),
        sa.Column("transaction_id", sa.String(100)),
        sa.Column("case_id", sa.String(100)),
        sa.Column("entity_id", sa.String(100)),
        sa.Column("node_name", sa.String(100)),
        sa.Column("before_state", JSONB),
        sa.Column("after_state", JSONB),
        sa.Column("delta", JSONB),
        sa.Column("ip_address", sa.String(45)),
        sa.Column("user_agent", sa.String(500)),
        sa.Column("metadata", JSONB, server_default="{}"),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()")),
    )
    op.create_index("ix_audit_log_transaction_id", "audit_log", ["transaction_id"])
    op.create_index("ix_audit_log_case_id", "audit_log", ["case_id"])
    op.create_index("ix_audit_log_created_at", "audit_log", ["created_at"])

    # Immutability trigger for audit_log
    op.execute("""
        CREATE OR REPLACE FUNCTION prevent_audit_log_mutation()
        RETURNS TRIGGER AS $$
        BEGIN
            RAISE EXCEPTION 'audit_log is immutable: UPDATE and DELETE are not permitted';
        END;
        $$ LANGUAGE plpgsql;

        CREATE TRIGGER audit_log_immutable
        BEFORE UPDATE OR DELETE ON audit_log
        FOR EACH ROW EXECUTE FUNCTION prevent_audit_log_mutation();
    """)


def downgrade() -> None:
    op.execute("DROP TRIGGER IF EXISTS audit_log_immutable ON audit_log")
    op.execute("DROP FUNCTION IF EXISTS prevent_audit_log_mutation()")
    op.drop_table("audit_log")
    op.drop_table("alerts")
    op.drop_table("cases")
    op.drop_table("entities")
    op.drop_table("transactions")
    op.execute("DROP TYPE IF EXISTS risk_level_enum")
