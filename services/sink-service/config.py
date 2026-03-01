"""Configuration management for sink service."""
import os
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""
    
    # Kafka settings
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    schema_registry_url: str = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
    input_topic: str = os.getenv("INPUT_TOPIC", "tx.fraud_scores")
    dlq_topic: str = os.getenv("DLQ_TOPIC", "tx.dlq")
    consumer_group_id: str = os.getenv("CONSUMER_GROUP_ID", "sink-service-group")
    
    # Processing settings
    max_queue_size: int = int(os.getenv("MAX_QUEUE_SIZE", "50"))
    num_workers: int = int(os.getenv("NUM_WORKERS", "2"))
    
    # Logging
    log_level: str = os.getenv("LOG_LEVEL", "INFO")
    
    # Schema paths
    fraud_score_schema_path: str = "/app/schemas/fraud_score.avsc"
    dlq_schema_path: str = "/app/schemas/dlq_message.avsc"
    
    class Config:
        env_file = ".env"
        case_sensitive = False


settings = Settings()
