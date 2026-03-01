"""Configuration management for transaction producer."""
import os
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""
    
    # Kafka settings
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    schema_registry_url: str = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
    topic_name: str = os.getenv("TOPIC_NAME", "tx.transactions")
    
    # Producer settings
    produce_interval_ms: int = int(os.getenv("PRODUCE_INTERVAL_MS", "1000"))
    
    # Logging
    log_level: str = os.getenv("LOG_LEVEL", "INFO")
    
    # Schema paths
    transaction_schema_path: str = "/app/schemas/transaction.avsc"
    
    class Config:
        env_file = ".env"
        case_sensitive = False


settings = Settings()
