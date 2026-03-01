"""Sink Service - Logs fraud scores and generates statistics."""
import asyncio
import logging
import signal
import time
from collections import defaultdict
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Optional, Dict, Any

from confluent_kafka import Consumer, SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer, AvroDeserializer
from confluent_kafka.serialization import (
    StringSerializer,
    SerializationContext,
    MessageField
)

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
messages_consumed = Counter('messages_consumed_total', 'Total messages consumed', ['service'])
messages_processed = Counter('messages_processed_total', 'Total messages processed', ['service'])
processing_errors = Counter('messages_error_total', 'Total processing errors', ['service'])
dlq_messages_sent = Counter('dlq_messages_sent_total', 'Total DLQ messages sent', ['service'])
processing_latency = Histogram('processing_latency_seconds', 'Processing latency', ['service'])
queue_size_metric = Gauge('queue_size', 'Current queue size', ['service'])
consumer_status = Gauge('consumer_status', 'Consumer status (1=healthy, 0=unhealthy)', ['service'])

# Global state
consumer: Optional[Consumer] = None
dlq_producer: Optional[SerializingProducer] = None
fraud_score_deserializer: Optional[AvroDeserializer] = None

message_queue: Optional[asyncio.Queue] = None
polling_task: Optional[asyncio.Task] = None
worker_tasks: list = []
shutdown_event = asyncio.Event()

# Statistics tracking
stats = {
    "total_processed": 0,
    "risk_buckets": defaultdict(int),  # low, medium, high, critical
    "total_amount": 0.0,
    "flagged_transactions": 0
}


def load_avro_schema(schema_path: str) -> str:
    """Load Avro schema from file."""
    with open(schema_path, 'r', encoding="utf-8") as f:
        return f.read()


async def send_to_dlq(
    source_topic: str,
    partition: int,
    offset: int,
    error_type: str,
    error_message: str,
    payload: bytes
):
    """Send failed message to DLQ (payload must be raw bytes)."""
    try:
        dlq_message = {
            "source_topic": source_topic,
            "partition": partition,
            "offset": offset,
            "error_type": error_type,
            "error_message": error_message,
            "timestamp": int(datetime.now().timestamp() * 1000),
            "payload": payload or b""
        }

        loop = asyncio.get_event_loop()
        await loop.run_in_executor(
            None,
            lambda: dlq_producer.produce(
                topic=settings.dlq_topic,
                key=f"{source_topic}_{partition}_{offset}",
                value=dlq_message
            )
        )
        dlq_producer.poll(0)
        dlq_messages_sent.labels(service='sink-service').inc()

        logger.warning(f"Sent message to DLQ: {error_type} - {error_message}")
    except Exception as e:
        logger.error(f"Failed to send message to DLQ: {e}", exc_info=True)


def categorize_risk(risk_score: float) -> str:
    """Categorize risk score into buckets."""
    if risk_score < 25:
        return "low"
    elif risk_score < 50:
        return "medium"
    elif risk_score < 75:
        return "high"
    else:
        return "critical"


async def process_fraud_score(fraud_score: Dict[str, Any], kafka_msg):
    """Process a fraud score message (already deserialized dict)."""
    start_time = time.time()

    try:
        # Update statistics
        stats["total_processed"] += 1
        stats["total_amount"] += float(fraud_score["amount"])

        risk_category = categorize_risk(float(fraud_score["risk_score"]))
        stats["risk_buckets"][risk_category] += 1

        if float(fraud_score["risk_score"]) >= 50:
            stats["flagged_transactions"] += 1

        # Log fraud score
        log_level = logging.WARNING if float(fraud_score["risk_score"]) >= 50 else logging.INFO
        logger.log(
            log_level,
            f"[{risk_category.upper()}] Transaction {fraud_score['transaction_id']}: "
            f"risk={float(fraud_score['risk_score']):.1f}, amount=${float(fraud_score['amount']):.2f}, "
            f"user={fraud_score['user_id']}, reason={fraud_score.get('reason','')}, "
            f"window_tx={fraud_score.get('window_tx_count','?')}"
        )

        # Periodic statistics summary
        if stats["total_processed"] % 100 == 0:
            logger.info(
                f"=== STATISTICS === Processed: {stats['total_processed']}, "
                f"Flagged: {stats['flagged_transactions']}, "
                f"Total Amount: ${stats['total_amount']:.2f}, "
                f"Risk Distribution: {dict(stats['risk_buckets'])}"
            )

        # Metrics
        latency = time.time() - start_time
        processing_latency.labels(service='sink-service').observe(latency)
        messages_processed.labels(service='sink-service').inc()

        # ✅ Commit AFTER successful processing
        loop = asyncio.get_event_loop()
        await loop.run_in_executor(
            None,
            lambda: consumer.commit(message=kafka_msg, asynchronous=False)
        )

    except Exception as e:
        logger.error(f"Error processing fraud score: {e}", exc_info=True)
        processing_errors.labels(service='sink-service').inc()

        # Send to DLQ with raw bytes payload
        await send_to_dlq(
            source_topic=kafka_msg.topic(),
            partition=kafka_msg.partition(),
            offset=kafka_msg.offset(),
            error_type="PROCESSING_ERROR",
            error_message=str(e),
            payload=kafka_msg.value() or b""
        )


async def worker(worker_id: int):
    """Worker coroutine that processes messages from the queue."""
    logger.info(f"Worker {worker_id} started")

    try:
        while not shutdown_event.is_set():
            msg_data = None
            try:
                msg_data = await asyncio.wait_for(message_queue.get(), timeout=1.0)

                fraud_score = msg_data["value"]  # dict
                kafka_msg = msg_data["msg"]      # confluent_kafka.Message

                await process_fraud_score(fraud_score, kafka_msg)

            except asyncio.TimeoutError:
                continue
            except Exception as e:
                logger.error(f"Worker {worker_id} error: {e}", exc_info=True)
                await asyncio.sleep(0.1)
            finally:
                if msg_data is not None:
                    message_queue.task_done()
                    queue_size_metric.labels(service='sink-service').set(message_queue.qsize())

    except asyncio.CancelledError:
        logger.info(f"Worker {worker_id} cancelled")
    finally:
        logger.info(f"Worker {worker_id} shut down")


async def poll_kafka():
    """Poll Kafka and put deserialized messages into the queue."""
    logger.info("Starting Kafka polling...")
    consumer_status.labels(service='sink-service').set(1)

    loop = asyncio.get_event_loop()

    try:
        while not shutdown_event.is_set():
            try:
                if message_queue.qsize() >= settings.max_queue_size:
                    logger.warning(f"Queue full ({message_queue.qsize()}), applying backpressure...")
                    await asyncio.sleep(0.1)
                    continue

                msg = await loop.run_in_executor(None, lambda: consumer.poll(timeout=1.0))
                if msg is None:
                    continue
                if msg.error():
                    logger.error(f"Consumer error: {msg.error()}")
                    continue

                messages_consumed.labels(service='sink-service').inc()

                # ✅ Deserialize Avro bytes -> dict
                try:
                    raw = msg.value()  # bytes
                    ctx = SerializationContext(msg.topic(), MessageField.VALUE)
                    fraud_score = fraud_score_deserializer(raw, ctx)  # dict

                    await message_queue.put({"value": fraud_score, "msg": msg})
                    queue_size_metric.labels(service='sink-service').set(message_queue.qsize())

                except Exception as e:
                    logger.error(f"Deserialization error: {e}", exc_info=True)
                    processing_errors.labels(service='sink-service').inc()

                    await send_to_dlq(
                        source_topic=msg.topic(),
                        partition=msg.partition(),
                        offset=msg.offset(),
                        error_type="DESERIALIZATION_ERROR",
                        error_message=str(e),
                        payload=msg.value() or b""
                    )

                    # Optional: commit bad message to avoid infinite loop
                    await loop.run_in_executor(
                        None,
                        lambda: consumer.commit(message=msg, asynchronous=False)
                    )

            except Exception as e:
                logger.error(f"Polling error: {e}", exc_info=True)
                await asyncio.sleep(1)

    except asyncio.CancelledError:
        logger.info("Polling task cancelled")
    finally:
        consumer_status.labels(service='sink-service').set(0)
        logger.info("Polling shut down gracefully")


def init_kafka():
    """Initialize Kafka consumer and producer."""
    global consumer, dlq_producer, message_queue, fraud_score_deserializer

    logger.info("Initializing Schema Registry client...")
    schema_registry_client = SchemaRegistryClient({'url': settings.schema_registry_url})

    logger.info("Loading schemas...")
    fraud_score_schema = load_avro_schema(settings.fraud_score_schema_path)
    dlq_schema = load_avro_schema(settings.dlq_schema_path)

    logger.info("Creating Avro deserializer/serializer...")
    fraud_score_deserializer = AvroDeserializer(schema_registry_client, fraud_score_schema)
    dlq_serializer = AvroSerializer(schema_registry_client, dlq_schema)

    consumer_config = {
        'bootstrap.servers': settings.kafka_bootstrap_servers,
        'group.id': settings.consumer_group_id,
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False,
        'max.poll.interval.ms': 300000,
        'session.timeout.ms': 30000
    }

    logger.info("Creating Kafka consumer...")
    consumer = Consumer(consumer_config)
    consumer.subscribe([settings.input_topic])

    dlq_producer_config = {
        'bootstrap.servers': settings.kafka_bootstrap_servers,
        'key.serializer': StringSerializer('utf_8'),
        'value.serializer': dlq_serializer,
        'acks': 'all'
    }

    logger.info("Creating DLQ producer...")
    dlq_producer = SerializingProducer(dlq_producer_config)

    logger.info(f"Creating message queue with max size {settings.max_queue_size}...")
    message_queue = asyncio.Queue(maxsize=settings.max_queue_size)

    logger.info("Kafka initialization complete")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan manager."""
    global polling_task, worker_tasks

    logger.info("Starting Sink Service...")

    try:
        init_kafka()

        polling_task = asyncio.create_task(poll_kafka())

        for i in range(settings.num_workers):
            worker_tasks.append(asyncio.create_task(worker(i)))

        logger.info(f"Service started with {settings.num_workers} workers")
        yield

    finally:
        logger.info("Shutting down Sink Service...")
        shutdown_event.set()

        if polling_task:
            polling_task.cancel()
            try:
                await polling_task
            except asyncio.CancelledError:
                pass

        for task in worker_tasks:
            task.cancel()
        await asyncio.gather(*worker_tasks, return_exceptions=True)

        if dlq_producer:
            logger.info("Flushing DLQ producer...")
            dlq_producer.flush(timeout=10)

        if consumer:
            logger.info("Closing consumer...")
            consumer.close()

        logger.info(
            f"=== FINAL STATISTICS === "
            f"Total Processed: {stats['total_processed']}, "
            f"Flagged: {stats['flagged_transactions']}, "
            f"Total Amount: ${stats['total_amount']:.2f}, "
            f"Risk Distribution: {dict(stats['risk_buckets'])}"
        )

        logger.info("Service shut down complete")


app = FastAPI(
    title="Sink Service",
    description="Logs fraud scores and generates statistics",
    version="1.0.0",
    lifespan=lifespan
)


@app.get("/health")
async def health():
    return {"status": "healthy"}


@app.get("/ready")
async def ready():
    is_ready = consumer is not None and fraud_score_deserializer is not None
    return {
        "ready": is_ready,
        "kafka": "connected" if consumer else "disconnected",
        "schema_registry": "configured" if fraud_score_deserializer else "not_configured"
    }


@app.get("/metrics")
async def metrics():
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/stats")
async def get_stats():
    return {
        "total_processed": stats["total_processed"],
        "flagged_transactions": stats["flagged_transactions"],
        "total_amount": round(stats["total_amount"], 2),
        "risk_distribution": dict(stats["risk_buckets"])
    }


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