"""Transaction Producer Service - Generates realistic fake transactions."""
import asyncio
import logging
import signal
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Optional, Dict, Any

from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import StringSerializer

from faker import Faker
from fastapi import FastAPI
from prometheus_client import Counter, Histogram, Gauge, generate_latest, CONTENT_TYPE_LATEST
from starlette.responses import Response

from config import settings

# Configure logging
logging.basicConfig(
    level=getattr(logging, settings.log_level),
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Prometheus metrics
messages_produced = Counter('messages_produced_total', 'Total messages produced', ['service'])
produce_errors = Counter('messages_error_total', 'Total produce errors', ['service'])
produce_latency = Histogram('produce_latency_seconds', 'Produce latency', ['service'])
producer_status = Gauge('producer_status', 'Producer status (1=healthy, 0=unhealthy)', ['service'])

# Initialize Faker
fake = Faker()

# Global state
producer: Optional[SerializingProducer] = None
producing_task: Optional[asyncio.Task] = None
shutdown_event = asyncio.Event()


def load_avro_schema(schema_path: str) -> str:
    """Load Avro schema from file (UTF-8)."""
    with open(schema_path, 'r', encoding="utf-8") as f:
        return f.read()


def generate_transaction() -> Dict[str, Any]:
    """Generate a realistic fake transaction."""
    card_types = ["VISA", "MASTERCARD", "AMEX", "DISCOVER"]

    return {
        "transaction_id": str(uuid.uuid4()),
        "user_id": f"user_{fake.random_int(min=1000, max=9999)}",
        "amount": round(fake.random.uniform(1.0, 5000.0), 2),
        "merchant": fake.company(),
        "timestamp": int(datetime.now().timestamp() * 1000),
        "card_type": fake.random_element(card_types),
        "location": f"{fake.city()}, {fake.country()}",
    }


def delivery_report(err, msg):
    """Callback for delivery reports."""
    if err is not None:
        logger.error(f"Message delivery failed: {err}")
        produce_errors.labels(service='transaction-producer').inc()
        return

    # Başarı logunu debug tutmak iyi olur (çok log basmasın)
    logger.debug(f"Message delivered to {msg.topic()} [{msg.partition()}] @ {msg.offset()}")


async def produce_transactions():
    """Main producer loop."""
    logger.info("Starting transaction production...")
    producer_status.labels(service='transaction-producer').set(1)

    interval_seconds = settings.produce_interval_ms / 1000.0
    loop = asyncio.get_event_loop()

    try:
        while not shutdown_event.is_set():
            transaction = None
            start_time = time.time()

            try:
                transaction = generate_transaction()

                # Produce (sync call) -> run in executor to avoid blocking event loop
                await loop.run_in_executor(
                    None,
                    lambda: producer.produce(
                        topic=settings.topic_name,
                        key=transaction["transaction_id"],
                        value=transaction,
                        on_delivery=delivery_report
                    )
                )

                # Poll for callbacks (non-blocking)
                producer.poll(0)

                latency = time.time() - start_time
                produce_latency.labels(service='transaction-producer').observe(latency)
                messages_produced.labels(service='transaction-producer').inc()

                logger.info(
                    f"Produced transaction: {transaction['transaction_id']} "
                    f"amount=${transaction['amount']:.2f} user={transaction['user_id']}"
                )

                await asyncio.sleep(interval_seconds)

            except Exception as e:
                logger.error(f"Error producing transaction: {e}", exc_info=True)
                produce_errors.labels(service='transaction-producer').inc()

                # Kısa bekleme (broker / SR geçici sorunları için)
                await asyncio.sleep(1)

    except asyncio.CancelledError:
        logger.info("Producer task cancelled")
    finally:
        logger.info("Flushing producer...")
        try:
            producer.flush(timeout=10)
        except Exception as e:
            logger.error(f"Flush failed: {e}", exc_info=True)

        producer_status.labels(service='transaction-producer').set(0)
        logger.info("Producer shut down gracefully")


def init_producer():
    """Initialize Kafka producer with Avro serialization."""
    global producer

    logger.info("Initializing Schema Registry client...")
    schema_registry_client = SchemaRegistryClient({'url': settings.schema_registry_url})

    logger.info(f"Loading schema from {settings.transaction_schema_path}...")
    schema_str = load_avro_schema(settings.transaction_schema_path)

    avro_serializer = AvroSerializer(schema_registry_client, schema_str)

    producer_config = {
        'bootstrap.servers': settings.kafka_bootstrap_servers,
        'key.serializer': StringSerializer('utf_8'),
        'value.serializer': avro_serializer,
        'acks': 'all',
        'compression.type': 'snappy',
        'linger.ms': 10,
        'batch.size': 16384,

        # İsteğe bağlı sağlamlaştırma:
        # 'enable.idempotence': True,
        # 'max.in.flight.requests.per.connection': 5,
        # 'retries': 5,
    }

    logger.info("Creating Kafka producer...")
    producer = SerializingProducer(producer_config)
    logger.info("Kafka producer initialized successfully")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan manager."""
    global producing_task

    logger.info("Starting Transaction Producer Service...")

    try:
        init_producer()
        producing_task = asyncio.create_task(produce_transactions())
        logger.info("Service started successfully")
        yield
    finally:
        logger.info("Shutting down Transaction Producer Service...")
        shutdown_event.set()

        if producing_task:
            producing_task.cancel()
            try:
                await producing_task
            except asyncio.CancelledError:
                pass

        logger.info("Service shut down complete")


app = FastAPI(
    title="Transaction Producer Service",
    description="Generates realistic fake transactions for fraud detection",
    version="1.0.0",
    lifespan=lifespan
)


@app.get("/health")
async def health():
    return {"status": "healthy"}


@app.get("/ready")
async def ready():
    is_ready = producer is not None
    return {
        "ready": is_ready,
        "kafka": "connected" if is_ready else "disconnected",
        "schema_registry": "connected" if is_ready else "disconnected"
    }


@app.get("/metrics")
async def metrics():
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


def signal_handler(signum, frame):
    logger.info(f"Received signal {signum}")
    shutdown_event.set()


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)

    import uvicorn
    uvicorn.run(
        app,
        host="0.0.0.0",
        port=8000,
        log_level=settings.log_level.lower()
    )