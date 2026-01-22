# POC: Auto-Recovery Testing
# Kafka producer and consumer utilities

from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import KafkaError, NoBrokersAvailable
from loguru import logger
import json
import os
import time
from typing import Optional, Callable


# Kafka configuration from environment
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TRAINING_TOPIC = os.getenv("TRAINING_TOPIC", "training-jobs")


def create_producer(max_retries: int = 10, retry_delay: int = 3) -> KafkaProducer:
    """
    Create Kafka producer for sending training job messages

    Retries connection to handle Kafka startup delays in Docker

    Args:
        max_retries: Maximum number of connection attempts
        retry_delay: Seconds to wait between retries

    Returns producer that serializes values as JSON
    """
    for attempt in range(1, max_retries + 1):
        try:
            logger.info(
                f"🔌 Attempting to connect to Kafka (attempt {attempt}/{max_retries})",
                extra={"broker": KAFKA_BROKER}
            )

            producer = KafkaProducer(
                bootstrap_servers=[KAFKA_BROKER],
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                acks='all',  # Wait for all replicas to acknowledge
                retries=3
            )

            logger.success(
                f"✅ Kafka producer created successfully",
                extra={"broker": KAFKA_BROKER, "topic": TRAINING_TOPIC}
            )

            return producer

        except NoBrokersAvailable as e:
            if attempt == max_retries:
                logger.error(
                    f"❌ Failed to connect to Kafka after {max_retries} attempts",
                    extra={"broker": KAFKA_BROKER, "error": str(e)}
                )
                raise

            logger.warning(
                f"⏳ Kafka not ready yet, retrying in {retry_delay}s...",
                extra={"attempt": attempt, "max_retries": max_retries}
            )
            time.sleep(retry_delay)


def send_training_job(
    producer: KafkaProducer,
    job_id: str,
    duration_seconds: int,
    mode: str
) -> bool:
    """
    Send training job message to Kafka

    Returns True if successful, False otherwise
    """
    message = {
        "job_id": job_id,
        "duration_seconds": duration_seconds,
        "mode": mode
    }

    try:
        future = producer.send(TRAINING_TOPIC, value=message)
        # Wait for send to complete (synchronous for simplicity)
        record_metadata = future.get(timeout=10)

        logger.info(
            f"📤 [{job_id}] Sent to Kafka topic={record_metadata.topic} partition={record_metadata.partition} offset={record_metadata.offset}",
            extra={
                "job_id": job_id,
                "topic": record_metadata.topic,
                "partition": record_metadata.partition,
                "offset": record_metadata.offset
            }
        )

        return True

    except KafkaError as e:
        logger.error(
            f"❌ [{job_id}] Failed to send to Kafka: {str(e)}",
            extra={"job_id": job_id, "error": str(e)}
        )
        return False


def create_consumer(
    group_id: str,
    enable_auto_commit: bool = True,
    auto_offset_reset: str = "earliest",
    max_retries: int = 10,
    retry_delay: int = 3
) -> KafkaConsumer:
    """
    Create Kafka consumer for receiving training job messages

    Retries connection to handle Kafka startup delays in Docker

    Args:
        group_id: Consumer group ID
        enable_auto_commit: If True, auto-commit (baseline). If False, manual commit (approach 1 & 3)
        auto_offset_reset: Where to start reading ('earliest' or 'latest')
        max_retries: Maximum number of connection attempts
        retry_delay: Seconds to wait between retries

    Returns configured KafkaConsumer
    """
    for attempt in range(1, max_retries + 1):
        try:
            logger.info(
                f"🔌 Attempting to connect to Kafka consumer (attempt {attempt}/{max_retries})",
                extra={"broker": KAFKA_BROKER, "group_id": group_id}
            )

            consumer_kwargs = {
                "bootstrap_servers": [KAFKA_BROKER],
                "group_id": group_id,
                "enable_auto_commit": enable_auto_commit,
                "auto_offset_reset": auto_offset_reset,
                "value_deserializer": lambda m: json.loads(m.decode("utf-8")),
                "consumer_timeout_ms": 1000,  # Return control every 1s if no message
                "max_poll_records": 1,  # Process one job at a time
            }
            if enable_auto_commit:
                consumer_kwargs["auto_commit_interval_ms"] = 5000

            consumer = KafkaConsumer(TRAINING_TOPIC, **consumer_kwargs)

            logger.success(
                f"✅ Kafka consumer created successfully",
                extra={
                    "broker": KAFKA_BROKER,
                    "topic": TRAINING_TOPIC,
                    "group_id": group_id,
                    "auto_commit": enable_auto_commit
                }
            )

            return consumer

        except NoBrokersAvailable as e:
            if attempt == max_retries:
                logger.error(
                    f"❌ Failed to connect to Kafka after {max_retries} attempts",
                    extra={"broker": KAFKA_BROKER, "group_id": group_id, "error": str(e)}
                )
                raise

            logger.warning(
                f"⏳ Kafka not ready yet, retrying in {retry_delay}s...",
                extra={"attempt": attempt, "max_retries": max_retries}
            )
            time.sleep(retry_delay)


def consume_and_process(
    consumer: KafkaConsumer,
    process_fn: Callable[[dict], bool],
    manual_commit: bool = False
) -> None:
    """
    Main consumer loop: consume messages and process them

    Args:
        consumer: KafkaConsumer instance
        process_fn: Function to process each message. Should return True if successful.
        manual_commit: If True, only commit after successful processing (approach 1 & 3)

    This function runs indefinitely until interrupted.
    """
    logger.info(
        f"🔄 Starting consumer loop",
        extra={"manual_commit": manual_commit}
    )

    try:
        # Keep running indefinitely, polling for messages
        while True:
            for message in consumer:
                job_data = message.value
                job_id = job_data.get("job_id")

                logger.info(
                    f"📥 [{job_id}] Received from Kafka partition={message.partition} offset={message.offset}",
                    extra={
                        "job_id": job_id,
                        "partition": message.partition,
                        "offset": message.offset,
                        "manual_commit": manual_commit
                    }
                )

                # Process the job
                success = process_fn(job_data)

                # Manual commit only if processing succeeded (approach 1 & 3)
                if manual_commit and success:
                    consumer.commit()
                    logger.info(
                        f"✅ [{job_id}] Manually committed offset={message.offset}",
                        extra={
                            "job_id": job_id,
                            "offset": message.offset
                        }
                    )
                elif manual_commit and not success:
                    logger.warning(
                        f"⚠️ [{job_id}] Processing failed, NOT committing offset (will retry)",
                        extra={
                            "job_id": job_id,
                            "offset": message.offset
                        }
                    )

            # The for loop exits when consumer timeout happens (no messages)
            # Continue the while loop to keep polling

    except KeyboardInterrupt:
        logger.info("🛑 Consumer interrupted, shutting down...")
    finally:
        consumer.close()
        logger.info("✅ Consumer closed")


def close_producer(producer: KafkaProducer) -> None:
    """Flush and close Kafka producer"""
    producer.flush()
    producer.close()
    logger.info("✅ Producer closed")
