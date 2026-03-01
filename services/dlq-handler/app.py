"""DLQ Handler Service - Monitors and reports Dead Letter Queue messages."""
import asyncio
import logging
import signal
import time
from collections import defaultdict
from contextlib import asynccontextmanager
from typing import Optional, Dict, Any

from confluent_kafka import Consumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField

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
messages_consumed = Counter('messages_consumed_total', 'Total DLQ messages consumed', ['service'])
messages_processed = Counter('messages_processed_total', 'Total DLQ messages processed', ['service'])
dlq_errors_by_type = Counter('dlq_errors_by_type', 'DLQ errors by type', ['service', 'error_type'])
processing_latency = Histogram('processing_latency_seconds', 'Processing latency', ['service'])
queue_size_metric = Gauge('queue_size', 'Current queue size', ['service'])
consumer_status = Gauge('consumer_status', 'Consumer status (1=healthy, 0=unhealthy)', ['service'])

# Global state
consumer: Optional[Consumer] = None
dlq_deserializer: Optional[AvroDeserializer] = None

message_queue: Optional[asyncio.Queue] = None
polling_task: Optional[asyncio.Task] = None
worker_tasks: list = []
shutdown_event = asyncio.Event()

# Error tracking
error_stats = {
    "total_errors": 0,
    "errors_by_type": defaultdict(int),
    "errors_by_topic": defaultdict(int)
}


def load_avro_schema(schema_path: str) -> str:
    """Load Avro schema from file."""
    with open(schema_path, 'r', encoding="utf-8") as f:
        return f.read()


async def process_dlq_message(dlq_msg: Dict[str, Any]):
    """Process a DLQ message (already deserialized to dict)."""
    start_time = time.time()

    try:
        # Update statistics
        error_stats["total_errors"] += 1

        error_type = dlq_msg.get("error_type", "unknown")
        source_topic = dlq_msg.get("source_topic", "unknown")

        error_stats["errors_by_type"][error_type] += 1
        error_stats["errors_by_topic"][source_topic] += 1

        # Record metric
        dlq_errors_by_type.labels(
            service='dlq-handler',
            error_type=error_type
        ).inc()

        payload = dlq_msg.get("payload", b"")
        payload_size = len(payload) if payload is not None else 0

        # Log DLQ message with full details
        logger.error(
            f"[DLQ] Error Type: {error_type}, "
            f"Source: {source_topic}[{dlq_msg.get('partition', '?')}]@{dlq_msg.get('offset', '?')}, "
            f"Error: {dlq_msg.get('error_message', '')}, "
            f"Payload Size: {payload_size} bytes"
        )

        # Periodic error summary
        if error_stats["total_errors"] % 10 == 0:
            logger.warning(
                f"=== DLQ STATISTICS === "
                f"Total Errors: {error_stats['total_errors']}, "
                f"By Type: {dict(error_stats['errors_by_type'])}, "
                f"By Topic: {dict(error_stats['errors_by_topic'])}"
            )

        # Record metrics
        latency = time.time() - start_time
        processing_latency.labels(service='dlq-handler').observe(latency)
        messages_processed.labels(service='dlq-handler').inc()

    except Exception as e:
        logger.error(f"Error processing DLQ message: {e}", exc_info=True)


async def worker(worker_id: int):
    """Worker coroutine that processes DLQ messages from the queue."""
    logger.info(f"Worker {worker_id} started")

    loop = asyncio.get_event_loop()

    try:
        while not shutdown_event.is_set():
            msg_data = None
            try:
                # Get message from queue with timeout
                msg_data = await asyncio.wait_for(message_queue.get(), timeout=1.0)

                dlq_msg = msg_data["value"]   # dict
                kafka_msg = msg_data["msg"]   # confluent_kafka.Message

                # Process message
                await process_dlq_message(dlq_msg)

                # ✅ Commit offset AFTER successful processing
                await loop.run_in_executor(
                    None,
                    lambda: consumer.commit(message=kafka_msg, asynchronous=False)
                )

            except asyncio.TimeoutError:
                continue
            except Exception as e:
                logger.error(f"Worker {worker_id} error: {e}", exc_info=True)
                await asyncio.sleep(0.1)
            finally:
                if msg_data is not None:
                    # Mark task done even if processing failed (istersen sadece başarılıda da yapabilirsin)
                    message_queue.task_done()
                    queue_size_metric.labels(service='dlq-handler').set(message_queue.qsize())

    except asyncio.CancelledError:
        logger.info(f"Worker {worker_id} cancelled")
    finally:
        logger.info(f"Worker {worker_id} shut down")


async def poll_kafka():
    """Poll Kafka DLQ topic and put deserialized messages into the queue."""
    logger.info("Starting DLQ monitoring...")
    consumer_status.labels(service='dlq-handler').set(1)

    loop = asyncio.get_event_loop()

    try:
        while not shutdown_event.is_set():
            try:
                # Backpressure
                if message_queue.qsize() >= settings.max_queue_size:
                    logger.warning(f"Queue full ({message_queue.qsize()}), applying backpressure...")
                    await asyncio.sleep(0.1)
                    continue

                # Poll (blocking) in executor
                msg = await loop.run_in_executor(None, lambda: consumer.poll(timeout=1.0))

                if msg is None:
                    continue

                if msg.error():
                    logger.error(f"Consumer error: {msg.error()}")
                    continue

                # ✅ Deserialize Avro -> dict
                try:
                    raw = msg.value()  # bytes
                    ctx = SerializationContext(msg.topic(), MessageField.VALUE)

                    # Debug: bytes mı geliyor?
                    # logger.info(f"type(msg.value())={type(raw)}")

                    dlq_message = dlq_deserializer(raw, ctx)  # dict

                    messages_consumed.labels(service='dlq-handler').inc()

                    await message_queue.put({"value": dlq_message, "msg": msg})
                    queue_size_metric.labels(service='dlq-handler').set(message_queue.qsize())

                except Exception as e:
                    logger.error(f"Error deserializing DLQ message: {e}", exc_info=True)

            except Exception as e:
                logger.error(f"Polling error: {e}", exc_info=True)
                await asyncio.sleep(1)

    except asyncio.CancelledError:
        logger.info("Polling task cancelled")
    finally:
        consumer_status.labels(service='dlq-handler').set(0)
        logger.info("DLQ monitoring shut down gracefully")


def init_kafka():
    """Initialize Kafka consumer and Avro deserializer."""
    global consumer, message_queue, dlq_deserializer

    logger.info("Initializing Schema Registry client...")
    schema_registry_client = SchemaRegistryClient({'url': settings.schema_registry_url})

    logger.info("Loading DLQ schema...")
    dlq_schema = load_avro_schema(settings.dlq_schema_path)

    logger.info("Creating Avro deserializer...")
    dlq_deserializer = AvroDeserializer(schema_registry_client, dlq_schema)

    consumer_config = {
        'bootstrap.servers': settings.kafka_bootstrap_servers,
        'group.id': settings.consumer_group_id,
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False,
        'max.poll.interval.ms': 300000,
        'session.timeout.ms': 30000
    }

    logger.info("Creating Kafka consumer for DLQ topic...")
    consumer = Consumer(consumer_config)
    consumer.subscribe([settings.dlq_topic])

    logger.info(f"Creating message queue with max size {settings.max_queue_size}...")
    message_queue = asyncio.Queue(maxsize=settings.max_queue_size)

    logger.info("DLQ handler initialization complete")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan manager."""
    global polling_task, worker_tasks

    logger.info("Starting DLQ Handler Service...")

    try:
        init_kafka()

        polling_task = asyncio.create_task(poll_kafka())

        for i in range(settings.num_workers):
            worker_tasks.append(asyncio.create_task(worker(i)))

        logger.info(f"Service started with {settings.num_workers} workers")
        yield

    finally:
        logger.info("Shutting down DLQ Handler Service...")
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

        if consumer:
            logger.info("Closing consumer...")
            consumer.close()

        logger.warning(
            f"=== FINAL DLQ STATISTICS === "
            f"Total Errors: {error_stats['total_errors']}, "
            f"By Type: {dict(error_stats['errors_by_type'])}, "
            f"By Topic: {dict(error_stats['errors_by_topic'])}"
        )

        logger.info("Service shut down complete")


app = FastAPI(
    title="DLQ Handler Service",
    description="Monitors and reports Dead Letter Queue errors",
    version="1.0.0",
    lifespan=lifespan
)


@app.get("/health")
async def health():
    return {"status": "healthy"}


@app.get("/ready")
async def ready():
    is_ready = consumer is not None and dlq_deserializer is not None
    return {
        "ready": is_ready,
        "kafka": "connected" if consumer else "disconnected",
        "schema_registry": "configured" if dlq_deserializer else "not_configured"
    }


@app.get("/metrics")
async def metrics():
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/stats")
async def get_stats():
    return {
        "total_errors": error_stats["total_errors"],
        "errors_by_type": dict(error_stats["errors_by_type"]),
        "errors_by_topic": dict(error_stats["errors_by_topic"])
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