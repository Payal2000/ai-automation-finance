from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    # ── OpenAI ────────────────────────────────────────────────────────────────
    OPENAI_API_KEY: str = ""
    OPENAI_MODEL: str = "gpt-4o"

    # ── LangSmith ─────────────────────────────────────────────────────────────
    LANGCHAIN_TRACING_V2: str = "true"
    LANGCHAIN_API_KEY: str = ""
    LANGCHAIN_PROJECT: str = "fraud-aml-detection"
    LANGCHAIN_ENDPOINT: str = "https://api.smith.langchain.com"

    # ── Postgres ──────────────────────────────────────────────────────────────
    # asyncpg driver for SQLAlchemy async ORM
    POSTGRES_URL: str = "postgresql+asyncpg://fraud_user:fraud_secret@localhost:5432/fraud_aml"
    # psycopg3 driver for LangGraph AsyncPostgresSaver (required by langgraph-checkpoint-postgres)
    POSTGRES_CHECKPOINT_URL: str = "postgresql+psycopg://fraud_user:fraud_secret@localhost:5432/fraud_aml"

    # ── Kafka ─────────────────────────────────────────────────────────────────
    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9093"

    # ── Elasticsearch ─────────────────────────────────────────────────────────
    ELASTICSEARCH_URL: str = "http://localhost:9200"

    # ── App ───────────────────────────────────────────────────────────────────
    ENVIRONMENT: str = "development"
    LOG_LEVEL: str = "INFO"
    API_HOST: str = "0.0.0.0"
    API_PORT: int = 8000

    class Config:
        env_file = ".env"
        extra = "ignore"


settings = Settings()
