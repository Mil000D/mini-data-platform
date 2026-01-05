"""
Spark Structured Streaming Processor

Reads JSON messages from Kafka (Debezium CDC), performs transformations,
and writes to MinIO in Delta Lake format.

Follows KISS principle - minimal but complete implementation.
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    current_timestamp,
    lit,
    when,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DecimalType,
    TimestampType,
)


def get_spark_session() -> SparkSession:
    """Create and configure Spark session with Delta Lake support."""
    return (
        SparkSession.builder
        .appName("CDC-Stream-Processor")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoints")
        .getOrCreate()
    )


def get_schema_for_table(table_name: str) -> StructType:
    """Return the schema for a specific table."""
    schemas = {
        "customers": StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("email", StringType(), True),
            StructField("created_at", StringType(), True),
            StructField("__deleted", StringType(), True),
        ]),
        "products": StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("price", DecimalType(10, 2), True),
            StructField("category", StringType(), True),
            StructField("__deleted", StringType(), True),
        ]),
        "orders": StructType([
            StructField("id", IntegerType(), False),
            StructField("customer_id", IntegerType(), True),
            StructField("product_id", IntegerType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("order_date", StringType(), True),
            StructField("__deleted", StringType(), True),
        ]),
    }
    return schemas.get(table_name)


def create_kafka_stream(spark: SparkSession, topic: str):
    """Create a Kafka streaming DataFrame for a topic."""
    kafka_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")

    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )


def transform_stream(df, table_name: str):
    """Apply transformations to the streaming DataFrame."""
    schema = get_schema_for_table(table_name)

    if schema is None:
        raise ValueError(f"Unknown table: {table_name}")

    # Parse JSON value from Kafka message
    parsed_df = (
        df.selectExpr("CAST(value AS STRING) as json_value")
        .select(from_json(col("json_value"), schema).alias("data"))
        .select("data.*")
    )

    # Add metadata columns for data lake
    enriched_df = (
        parsed_df
        .withColumn("_ingestion_timestamp", current_timestamp())
        .withColumn("_source_table", lit(table_name))
        .withColumn(
            "_is_deleted",
            when(col("__deleted") == "true", True).otherwise(False),
        )
        .drop("__deleted")
    )

    return enriched_df


def write_to_delta(df, table_name: str, checkpoint_path: str):
    """Write streaming DataFrame to Delta Lake in MinIO."""
    minio_bucket = os.getenv("MINIO_BUCKET", "datalake")
    output_path = f"s3a://{minio_bucket}/bronze/{table_name}"

    return (
        df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .option("mergeSchema", "true")
        .start(output_path)
    )


def process_table(spark: SparkSession, table_name: str):
    """Process a single table's CDC stream."""
    topic = f"platform.public.{table_name}"
    checkpoint_path = f"/tmp/checkpoints/{table_name}"

    print(f"Starting stream for table: {table_name}")
    print(f"  Topic: {topic}")
    print(f"  Checkpoint: {checkpoint_path}")

    # Create, transform, and write stream
    raw_stream = create_kafka_stream(spark, topic)
    transformed_stream = transform_stream(raw_stream, table_name)
    query = write_to_delta(transformed_stream, table_name, checkpoint_path)

    return query


def main():
    """Main entry point - start streaming for all tables."""
    print("=" * 60)
    print("Spark Structured Streaming - CDC Processor")
    print("=" * 60)

    # Configuration
    tables = ["customers", "products", "orders"]

    # Create Spark session
    spark = get_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print(f"\nKafka: {os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092')}")
    print(f"MinIO: {os.getenv('MINIO_ENDPOINT', 'http://minio:9000')}")
    print(f"Bucket: {os.getenv('MINIO_BUCKET', 'datalake')}")
    print(f"\nProcessing tables: {', '.join(tables)}")
    print("-" * 60)

    # Start a streaming query for each table
    queries = []
    for table in tables:
        try:
            query = process_table(spark, table)
            queries.append(query)
            print(f"✓ Stream started for: {table}")
        except Exception as e:
            print(f"✗ Failed to start stream for {table}: {e}")

    if not queries:
        print("No streams started. Exiting.")
        return

    print(f"\n{len(queries)} streams running. Waiting for termination...")
    print("Press Ctrl+C to stop.")

    # Wait for all queries to terminate
    try:
        for query in queries:
            query.awaitTermination()
    except KeyboardInterrupt:
        print("\nShutting down streams...")
        for query in queries:
            query.stop()
        print("Streams stopped.")

    spark.stop()


if __name__ == "__main__":
    main()
