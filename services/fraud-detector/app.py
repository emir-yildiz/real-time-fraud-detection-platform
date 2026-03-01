"""Fraud Detector Service - Analyzes transactions with sliding window."""
import asyncio
import logging
import signal
import time
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Optional, Dict, Any

from confluent_kafka import Consumer, SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer, AvroDeserializer
from confluent_kafka.serialization import StringSerializer, SerializationContext, MessageField

from fastapi import FastAPI
from prometheus_client import Counter, Histogram, Gauge, generate_latest, CONTENT_TYPE_LATEST
from starlette.responses import Response

from config import settings
from detector import FraudDetector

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
fraud_risk_score = Histogram(
    'fraud_risk_score',
    'Fraud risk scores',
    ['service'],
    buckets=[0, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100]
)
queue_size_metric = Gauge('queue_size', 'Current queue size', ['service'])
consumer_status = Gauge('consumer_status', 'Consumer status (1=healthy, 0=unhealthy)', ['service'])

# Global state
consumer: Optional[Consumer] = None

transaction_deserializer: Optional[AvroDeserializer] = None
fraud_producer: Optional[SerializingProducer] = None
dlq_producer: Optional[SerializingProducer] = None

fraud_detector: Optional[FraudDetector] = None
message_queue: Optional[asyncio.Queue] = None
polling_task: Optional[asyncio.Task] = None
worker_tasks: list = []
shutdown_event = asyncio.Event()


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

        # SerializingProducer.produce is sync, do it in executor to avoid blocking event loop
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
        dlq_messages_sent.labels(service='fraud-detector').inc()

        logger.warning(f"Sent message to DLQ: {error_type} - {error_message}")

    except Exception as e:
        logger.error(f"Failed to send message to DLQ: {e}", exc_info=True)


async def process_message(transaction: Dict[str, Any], kafka_msg):
    """Process a single transaction (already deserialized dict)."""
    start_time = time.time()

    try:
        # Calculate fraud risk score
        risk_score, reason, window_stats = fraud_detector.calculate_risk_score(transaction)

        fraud_score = {
            "transaction_id": transaction["transaction_id"],
            "user_id": transaction["user_id"],
            "amount": transaction["amount"],
            "risk_score": risk_score,
            "reason": reason,
            "timestamp": int(datetime.now().timestamp() * 1000),
            "window_tx_count": window_stats["window_tx_count"],
            "window_total_amount": window_stats["window_total_amount"]
        }

        # Produce fraud score (avoid blocking event loop)
        loop = asyncio.get_event_loop()
        await loop.run_in_executor(
            None,
            lambda: fraud_producer.produce(
                topic=settings.output_topic,
                key=fraud_score["transaction_id"],
                value=fraud_score
            )
        )
        fraud_producer.poll(0)

        # Metrics
        latency = time.time() - start_time
        processing_latency.labels(service='fraud-detector').observe(latency)
        fraud_risk_score.labels(service='fraud-detector').observe(risk_score)
        messages_processed.labels(service='fraud-detector').inc()

        logger.info(
            f"Processed tx {transaction['transaction_id']}: risk_score={risk_score:.1f}, "
            f"reason={reason}, window_tx={window_stats['window_tx_count']}"
        )

        # ✅ Commit AFTER successful processing
        await loop.run_in_executor(
            None,
            lambda: consumer.commit(message=kafka_msg, asynchronous=False)
        )

    except Exception as e:
        logger.error(f"Error processing message: {e}", exc_info=True)
        processing_errors.labels(service='fraud-detector').inc()

        # Send to DLQ with RAW payload bytes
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

                transaction = msg_data["value"]  # dict
                kafka_msg = msg_data["msg"]      # confluent_kafka.Message

                await process_message(transaction, kafka_msg)

            except asyncio.TimeoutError:
                continue
            except Exception as e:
                logger.error(f"Worker {worker_id} error: {e}", exc_info=True)
                await asyncio.sleep(0.1)
            finally:
                if msg_data is not None:
                    message_queue.task_done()
                    queue_size_metric.labels(service='fraud-detector').set(message_queue.qsize())

    except asyncio.CancelledError:
        logger.info(f"Worker {worker_id} cancelled")
    finally:
        logger.info(f"Worker {worker_id} shut down")


async def poll_kafka():
    """Poll Kafka and put deserialized messages into the queue (with backpressure)."""
    logger.info("Starting Kafka polling...")
    consumer_status.labels(service='fraud-detector').set(1)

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

                messages_consumed.labels(service='fraud-detector').inc()

                # ✅ Deserialize Avro bytes -> dict
                try:
                    raw = msg.value()  # bytes
                    ctx = SerializationContext(msg.topic(), MessageField.VALUE)
                    transaction = transaction_deserializer(raw, ctx)  # dict

                    await message_queue.put({"value": transaction, "msg": msg})
                    queue_size_metric.labels(service='fraud-detector').set(message_queue.qsize())

                except Exception as e:
                    logger.error(f"Deserialization error: {e}", exc_info=True)
                    processing_errors.labels(service='fraud-detector').inc()

                    # Send to DLQ with raw bytes
                    await send_to_dlq(
                        source_topic=msg.topic(),
                        partition=msg.partition(),
                        offset=msg.offset(),
                        error_type="DESERIALIZATION_ERROR",
                        error_message=str(e),
                        payload=msg.value() or b""
                    )

                    # Optional: commit bad message so it doesn't loop forever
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
        consumer_status.labels(service='fraud-detector').set(0)
        logger.info("Polling shut down gracefully")


def init_kafka():
    """Initialize Kafka consumer and producers."""
    global consumer, fraud_producer, dlq_producer, fraud_detector, message_queue, transaction_deserializer

    logger.info("Initializing Schema Registry client...")
    schema_registry_client = SchemaRegistryClient({'url': settings.schema_registry_url})

    logger.info("Loading schemas...")
    transaction_schema = load_avro_schema(settings.transaction_schema_path)
    fraud_score_schema = load_avro_schema(settings.fraud_score_schema_path)
    dlq_schema = load_avro_schema(settings.dlq_schema_path)

    logger.info("Creating Avro deserializer/serializers...")
    transaction_deserializer = AvroDeserializer(schema_registry_client, transaction_schema)
    fraud_score_serializer = AvroSerializer(schema_registry_client, fraud_score_schema)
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

    fraud_producer_config = {
        'bootstrap.servers': settings.kafka_bootstrap_servers,
        'key.serializer': StringSerializer('utf_8'),
        'value.serializer': fraud_score_serializer,
        'acks': 'all',
        'compression.type': 'snappy'
    }
    logger.info("Creating fraud score producer...")
    fraud_producer = SerializingProducer(fraud_producer_config)

    dlq_producer_config = {
        'bootstrap.servers': settings.kafka_bootstrap_servers,
        'key.serializer': StringSerializer('utf_8'),
        'value.serializer': dlq_serializer,
        'acks': 'all'
    }
    logger.info("Creating DLQ producer...")
    dlq_producer = SerializingProducer(dlq_producer_config)

    logger.info(f"Initializing fraud detector with {settings.window_size_seconds}s window...")
    fraud_detector = FraudDetector(window_size_seconds=settings.window_size_seconds)

    logger.info(f"Creating message queue with max size {settings.max_queue_size}...")
    message_queue = asyncio.Queue(maxsize=settings.max_queue_size)

    logger.info("Kafka initialization complete")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan manager."""
    global polling_task, worker_tasks

    logger.info("Starting Fraud Detector Service...")

    try:
        init_kafka()

        polling_task = asyncio.create_task(poll_kafka())

        for i in range(settings.num_workers):
            worker_tasks.append(asyncio.create_task(worker(i)))

        logger.info(f"Service started with {settings.num_workers} workers")
        yield

    finally:
        logger.info("Shutting down Fraud Detector Service...")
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

        if fraud_producer:
            logger.info("Flushing fraud producer...")
            fraud_producer.flush(timeout=10)

        if dlq_producer:
            logger.info("Flushing DLQ producer...")
            dlq_producer.flush(timeout=10)

        if consumer:
            logger.info("Closing consumer...")
            consumer.close()

        logger.info("Service shut down complete")


app = FastAPI(
    title="Fraud Detector Service",
    description="Analyzes transactions with sliding window aggregation",
    version="1.0.0",
    lifespan=lifespan
)


@app.get("/health")
async def health():
    return {"status": "healthy"}


@app.get("/ready")
async def ready():
    is_ready = consumer is not None and fraud_producer is not None and transaction_deserializer is not None
    return {
        "ready": is_ready,
        "kafka": "connected" if consumer else "disconnected",
        "schema_registry": "configured" if transaction_deserializer else "not_configured"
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