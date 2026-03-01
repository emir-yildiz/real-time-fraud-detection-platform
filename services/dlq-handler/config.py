"""Configuration management for DLQ handler."""
import os
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""
    
    # Kafka settings
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    schema_registry_url: str = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
    dlq_topic: str = os.getenv("DLQ_TOPIC", "tx.dlq")
    consumer_group_id: str = os.getenv("CONSUMER_GROUP_ID", "dlq-handler-group")
    
    # Processing settings
    max_queue_size: int = int(os.getenv("MAX_QUEUE_SIZE", "50"))
    num_workers: int = int(os.getenv("NUM_WORKERS", "2"))
    
    # Logging
    log_level: str = os.getenv("LOG_LEVEL", "INFO")
    
    # Schema paths
    dlq_schema_path: str = "/app/schemas/dlq_message.avsc"
    
    class Config:
        env_file = ".env"
        case_sensitive = False


settings = Settings()
