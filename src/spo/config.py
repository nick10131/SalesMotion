"""Central configuration. Every service reads the same Settings object from env vars (prefix SPO_)."""
from __future__ import annotations

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="SPO_", env_file=".env", extra="ignore")

    service_name: str = "spo"
    environment: str = "dev"

    # Persistence
    database_url: str = "sqlite+aiosqlite:///./spo.db"
    vector_backend: str = "memory"  # memory | pgvector

    # Messaging
    bus_backend: str = "memory"  # memory | kafka
    kafka_bootstrap: str = "localhost:9092"
    topic_crm_events: str = "crm.events"
    topic_signals: str = "sales.signals"
    topic_dlq: str = "sales.signals.dlq"
    webhook_secret: str = "dev-secret"

    # Workflow engine
    workflow_engine: str = "local"  # local | temporal
    temporal_host: str = "localhost:7233"
    temporal_namespace: str = "default"
    temporal_task_queue: str = "sales-plays"
    # Local engine compresses waits: 1 "hour" of play wait = this many seconds
    local_seconds_per_hour: float = 0.01
    approval_timeout_hours: int = 48

    # Agent
    agent_url: str = "http://localhost:8001"
    llm_provider: str = "heuristic"  # heuristic | anthropic
    anthropic_model: str = "claude-sonnet-5-5"
    anthropic_api_key: str | None = None
    embedder: str = "hashing"  # hashing | sentence-transformers
    mcp_crm_url: str | None = None  # None => in-process MCP server
    retrieval_top_k: int = 4

    # Decision thresholds
    auto_execute_threshold: float = 0.80
    reject_threshold: float = 0.40
    max_discount_pct: int = 15
    allowed_link_domains: str = "calendly.com,docs.company.com,company.com"

    # Play library evolution
    eval_gate_enabled: bool = True

    # Observability
    otel_endpoint: str | None = None  # e.g. http://otel-collector:4317


@lru_cache
def get_settings() -> Settings:
    return Settings()
