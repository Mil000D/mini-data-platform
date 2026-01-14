"""
Kafka Consumer Script

Reads and validates JSON messages from Debezium CDC topics.
Used for testing and validating the data pipeline.
"""

import json
import os
import sys
import time

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable


def create_consumer(bootstrap_servers: str, topics: list[str]) -> KafkaConsumer:
    """Create a Kafka consumer with JSON deserialization."""
    max_retries = 10
    retry_delay = 5

    for attempt in range(max_retries):
        try:
            consumer = KafkaConsumer(
                *topics,
                bootstrap_servers=bootstrap_servers,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                group_id=f"validation-consumer-{int(time.time())}",
                value_deserializer=lambda m: json.loads(m.decode("utf-8")) if m else None,
                key_deserializer=lambda m: json.loads(m.decode("utf-8")) if m else None,
                consumer_timeout_ms=30000,  # 30 second timeout
            )
            print(f"Connected to Kafka at {bootstrap_servers}")
            return consumer
        except NoBrokersAvailable:
            if attempt < max_retries - 1:
                print(f"Waiting for Kafka broker... (attempt {attempt + 1}/{max_retries})")
                time.sleep(retry_delay)
            else:
                raise


def validate_message(message) -> bool:
    """Validate incoming CDC message structure."""
    if message.value is None:
        return False

    # For Debezium with ExtractNewRecordState, we get the flattened record
    value = message.value

    # Check if it's a valid record (has expected fields for our tables)
    expected_fields = {
        "customers": ["id", "name", "email"],
        "products": ["id", "name", "price"],
        "orders": ["id", "customer_id", "product_id"],
    }

    # Determine table from topic name
    topic = message.topic
    for table, fields in expected_fields.items():
        if table in topic:
            for field in fields:
                if field not in value:
                    print(f"Missing field '{field}' in {table} message")
                    return False
            return True

    return True


def consume_messages(consumer: KafkaConsumer, max_messages: int = 100) -> None:
    """Consume and display messages from Kafka topics."""
    message_count = 0

    print("\nWaiting for messages...")
    print("-" * 60)

    try:
        for message in consumer:
            message_count += 1

            # Validate message
            is_valid = validate_message(message)
            status = "✓" if is_valid else "✗"

            # Display message info
            print(f"\n[{status}] Message #{message_count}")
            print(f"   Topic: {message.topic}")
            print(f"   Partition: {message.partition}, Offset: {message.offset}")
            print(f"   Key: {message.key}")
            print(f"   Value: {json.dumps(message.value, indent=2)[:200]}...")

            if message_count >= max_messages:
                print(f"\nReached max messages ({max_messages}). Stopping.")
                break

    except KeyboardInterrupt:
        print("\nConsumer interrupted by user.")

    print(f"\n{'=' * 60}")
    print(f"Total messages consumed: {message_count}")


def main() -> None:
    """Main entry point."""
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

    # CDC topics for our tables
    topics = [
        "platform.public.customers",
        "platform.public.products",
        "platform.public.orders",
    ]

    print("Kafka CDC Message Consumer")
    print("=" * 60)
    print(f"Bootstrap servers: {bootstrap_servers}")
    print(f"Topics: {', '.join(topics)}")

    try:
        consumer = create_consumer(bootstrap_servers, topics)
        consume_messages(consumer)
        consumer.close()
    except Exception as e:
        print(f"Error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
