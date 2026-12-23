"""
Spark Structured Streaming consumer for processing order events.
Writes raw orders and windowed aggregates to Delta Lake, and the latest aggregates to Redis.
"""
import logging
from datetime import datetime, timezone
from typing import Optional

import pyspark
import redis
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    approx_count_distinct, avg, col, count, current_timestamp, date_format,
    expr, from_json, lit, sum as spark_sum, to_timestamp, unix_timestamp,
    when, window
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    IntegerType, TimestampType, ArrayType, BooleanType,
    MapType
)
from delta import DeltaTable, configure_spark_with_delta_pip

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Second source for the Kafka and Delta jars. Maven Central can refuse requests from
# shared addresses such as CI machines.
MAVEN_MIRROR = "https://maven-central.storage-download.googleapis.com/maven2/"

# Sorts chronologically as text
ISO_FORMAT = "yyyy-MM-dd'T'HH:mm:ss'Z'"

LATEST_FIELDS = (
    "window_start", "window_end", "order_count", "total_revenue", "avg_order_value",
    "unique_customers", "new_customer_count", "total_items", "total_discount", "updated_at",
)


class OrderStreamProcessor:
    """
    High-performance Spark Structured Streaming processor for order events.
    Aggregate writes are idempotent, so a batch that Spark retries is not counted twice.
    """

    # Order event schema matching the producer models
    ORDER_SCHEMA = StructType([
        StructField("event_id", StringType(), False),
        StructField("order_id", StringType(), False),
        StructField("event_timestamp", StringType(), False),
        StructField("order_timestamp", StringType(), False),
        StructField("event_type", StringType(), True),
        StructField("event_version", StringType(), True),
        StructField("source_system", StringType(), True),
        StructField("status", StringType(), True),
        StructField("items", ArrayType(StructType([
            StructField("item_id", StringType(), False),
            StructField("product_id", StringType(), False),
            StructField("product_name", StringType(), True),
            StructField("category", StringType(), True),
            StructField("subcategory", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("unit_price", DoubleType(), True),
            StructField("discount_percent", DoubleType(), True)
        ])), True),
        StructField("customer", StructType([
            StructField("customer_id", StringType(), False),
            StructField("email", StringType(), True),
            StructField("segment", StringType(), True),
            StructField("region", StringType(), True),
            StructField("country_code", StringType(), True),
            StructField("is_new_customer", BooleanType(), True),
            StructField("lifetime_value", DoubleType(), True)
        ]), True),
        StructField("currency", StringType(), True),
        StructField("subtotal", DoubleType(), True),
        StructField("tax_amount", DoubleType(), True),
        StructField("shipping_amount", DoubleType(), True),
        StructField("discount_amount", DoubleType(), True),
        StructField("total_amount", DoubleType(), False),
        StructField("payment_method", StringType(), True),
        StructField("shipping_method", StringType(), True),
        StructField("shipping_address_country", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("referrer", StringType(), True),
        StructField("campaign_id", StringType(), True),
        StructField("metadata", MapType(StringType(), StringType()), True)
    ])

    def __init__(
        self,
        app_name: str = "OrderStreamProcessor",
        kafka_bootstrap_servers: str = "localhost:9092",
        kafka_topic: str = "orders",
        delta_path: str = "/data/delta",
        checkpoint_path: str = "/data/checkpoints",
        redis_host: str = "localhost",
        redis_port: int = 6379,
        enable_adaptive_query: bool = True,
        max_offsets_per_trigger: int = 100000,
        processing_time: str = "10 seconds",
        hourly_processing_time: str = "1 minute",
        starting_offsets: str = "earliest",
        shuffle_partitions: int = 200
    ):
        """
        Initialize the stream processor.

        Args:
            app_name: Spark application name
            kafka_bootstrap_servers: Kafka broker addresses
            kafka_topic: Source Kafka topic
            delta_path: Base path for Delta Lake tables
            checkpoint_path: Base path for stream checkpoints
            redis_host: Redis host for real-time metrics
            redis_port: Redis port
            enable_adaptive_query: Enable Spark AQE
            max_offsets_per_trigger: Max Kafka offsets per micro-batch
            processing_time: Trigger interval
            hourly_processing_time: Trigger interval for hourly aggregates
            starting_offsets: Where to start when there is no checkpoint yet
            shuffle_partitions: Number of Spark shuffle partitions
        """
        self.kafka_bootstrap_servers = kafka_bootstrap_servers
        self.kafka_topic = kafka_topic
        self.delta_path = delta_path
        self.checkpoint_path = checkpoint_path
        self.redis_host = redis_host
        self.redis_port = redis_port
        self.max_offsets_per_trigger = max_offsets_per_trigger
        self.processing_time = processing_time
        self.hourly_processing_time = hourly_processing_time
        self.starting_offsets = starting_offsets
        self.queries = {}

        # Initialize Spark with Delta Lake
        builder = SparkSession.builder \
            .appName(app_name) \
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
            .config("spark.sql.streaming.checkpointLocation", checkpoint_path) \
            .config("spark.jars.repositories", MAVEN_MIRROR) \
            .config("spark.sql.session.timeZone", "UTC") \
            .config("spark.sql.adaptive.enabled", str(enable_adaptive_query).lower()) \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .config("spark.sql.shuffle.partitions", str(shuffle_partitions)) \
            .config("spark.streaming.kafka.maxRatePerPartition", "10000") \
            .config("spark.sql.streaming.stateStore.stateSchemaCheck", "false")

        # Used when started with plain Python; spark-submit takes --packages instead.
        kafka_package = f"org.apache.spark:spark-sql-kafka-0-10_2.12:{pyspark.__version__}"
        self.spark = configure_spark_with_delta_pip(
            builder, extra_packages=[kafka_package]
        ).getOrCreate()
        self.spark.sparkContext.setLogLevel("WARN")

        logger.info(f"Initialized Spark session: {app_name}")
        logger.info(f"Delta Lake path: {delta_path}")
        logger.info(f"Checkpoint path: {checkpoint_path}")

        # Initialize Delta tables
        self._initialize_delta_tables()

    def _initialize_delta_tables(self):
        """Create Delta Lake tables if they don't exist."""
        # Raw orders table
        raw_orders_path = f"{self.delta_path}/raw_orders"
        if not DeltaTable.isDeltaTable(self.spark, raw_orders_path):
            logger.info(f"Creating raw orders Delta table at {raw_orders_path}")
            self.spark.sql(f"""
                CREATE TABLE IF NOT EXISTS delta.`{raw_orders_path}` (
                    event_id STRING,
                    order_id STRING,
                    event_timestamp TIMESTAMP,
                    order_timestamp TIMESTAMP,
                    event_type STRING,
                    status STRING,
                    customer_id STRING,
                    customer_segment STRING,
                    customer_region STRING,
                    customer_country STRING,
                    is_new_customer BOOLEAN,
                    num_items INT,
                    subtotal DOUBLE,
                    tax_amount DOUBLE,
                    shipping_amount DOUBLE,
                    discount_amount DOUBLE,
                    total_amount DOUBLE,
                    currency STRING,
                    payment_method STRING,
                    shipping_method STRING,
                    channel STRING,
                    referrer STRING,
                    campaign_id STRING,
                    processing_timestamp TIMESTAMP,
                    partition_date DATE
                )
                USING DELTA
                PARTITIONED BY (partition_date)
                TBLPROPERTIES (
                    'delta.autoOptimize.optimizeWrite' = 'true',
                    'delta.autoOptimize.autoCompact' = 'true'
                )
            """)

        # Order items table (exploded)
        items_path = f"{self.delta_path}/order_items"
        if not DeltaTable.isDeltaTable(self.spark, items_path):
            logger.info(f"Creating order items Delta table at {items_path}")
            self.spark.sql(f"""
                CREATE TABLE IF NOT EXISTS delta.`{items_path}` (
                    order_id STRING,
                    item_id STRING,
                    product_id STRING,
                    product_name STRING,
                    category STRING,
                    subcategory STRING,
                    quantity INT,
                    unit_price DOUBLE,
                    discount_percent DOUBLE,
                    item_total DOUBLE,
                    order_timestamp TIMESTAMP,
                    partition_date DATE
                )
                USING DELTA
                PARTITIONED BY (partition_date, category)
                TBLPROPERTIES (
                    'delta.autoOptimize.optimizeWrite' = 'true',
                    'delta.autoOptimize.autoCompact' = 'true'
                )
            """)

        # Aggregations table
        agg_path = f"{self.delta_path}/aggregations"
        if not DeltaTable.isDeltaTable(self.spark, agg_path):
            logger.info(f"Creating aggregations Delta table at {agg_path}")
            self.spark.sql(f"""
                CREATE TABLE IF NOT EXISTS delta.`{agg_path}` (
                    window_start TIMESTAMP,
                    window_end TIMESTAMP,
                    granularity STRING,
                    dimension_type STRING,
                    dimension_value STRING,
                    order_count BIGINT,
                    total_revenue DOUBLE,
                    avg_order_value DOUBLE,
                    unique_customers BIGINT,
                    new_customer_count BIGINT,
                    total_items BIGINT,
                    total_discount DOUBLE,
                    updated_at TIMESTAMP
                )
                USING DELTA
                PARTITIONED BY (granularity)
                TBLPROPERTIES (
                    'delta.autoOptimize.optimizeWrite' = 'true'
                )
            """)

        logger.info("Delta tables initialized")

    def _read_kafka_stream(self) -> DataFrame:
        """Create Kafka streaming DataFrame."""
        return self.spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", self.kafka_bootstrap_servers) \
            .option("subscribe", self.kafka_topic) \
            .option("startingOffsets", self.starting_offsets) \
            .option("maxOffsetsPerTrigger", self.max_offsets_per_trigger) \
            .option("failOnDataLoss", "false") \
            .load()

    def _parse_orders(self, kafka_df: DataFrame) -> DataFrame:
        """Parse JSON orders from Kafka messages."""
        return kafka_df \
            .selectExpr("CAST(value AS STRING) as json_value", "timestamp as kafka_timestamp") \
            .select(
                from_json(col("json_value"), self.ORDER_SCHEMA).alias("order"),
                col("kafka_timestamp")
            ) \
            .select(
                col("order.*"),
                col("kafka_timestamp"),
                to_timestamp(col("order.event_timestamp")).alias("event_ts"),
                to_timestamp(col("order.order_timestamp")).alias("order_ts")
            )

    def _transform_raw_orders(self, orders_df: DataFrame) -> DataFrame:
        """Transform orders for raw storage."""
        return orders_df.select(
            col("event_id"),
            col("order_id"),
            col("event_ts").alias("event_timestamp"),
            col("order_ts").alias("order_timestamp"),
            col("event_type"),
            col("status"),
            col("customer.customer_id").alias("customer_id"),
            col("customer.segment").alias("customer_segment"),
            col("customer.region").alias("customer_region"),
            col("customer.country_code").alias("customer_country"),
            col("customer.is_new_customer").alias("is_new_customer"),
            expr("size(items)").alias("num_items"),
            col("subtotal"),
            col("tax_amount"),
            col("shipping_amount"),
            col("discount_amount"),
            col("total_amount"),
            col("currency"),
            col("payment_method"),
            col("shipping_method"),
            col("channel"),
            col("referrer"),
            col("campaign_id"),
            current_timestamp().alias("processing_timestamp"),
            date_format(col("order_ts"), "yyyy-MM-dd").cast("date").alias("partition_date")
        )

    def _explode_items(self, orders_df: DataFrame) -> DataFrame:
        """Explode order items for item-level analysis."""
        return orders_df.select(
            col("order_id"),
            col("order_ts").alias("order_timestamp"),
            expr("explode(items)").alias("item"),
            date_format(col("order_ts"), "yyyy-MM-dd").cast("date").alias("partition_date")
        ).select(
            col("order_id"),
            col("item.item_id").alias("item_id"),
            col("item.product_id").alias("product_id"),
            col("item.product_name").alias("product_name"),
            col("item.category").alias("category"),
            col("item.subcategory").alias("subcategory"),
            col("item.quantity").alias("quantity"),
            col("item.unit_price").alias("unit_price"),
            col("item.discount_percent").alias("discount_percent"),
            (col("item.quantity") * col("item.unit_price") *
             (1 - col("item.discount_percent") / 100)).alias("item_total"),
            col("order_timestamp"),
            col("partition_date")
        )

    def _create_minute_aggregations(self, orders_df: DataFrame) -> DataFrame:
        """Create 1-minute window aggregations."""
        return orders_df \
            .filter(col("event_type") == "order_created") \
            .withWatermark("order_ts", "2 minutes") \
            .groupBy(
                window(col("order_ts"), "1 minute"),
                col("customer.region").alias("dimension_value")
            ) \
            .agg(
                count("*").alias("order_count"),
                spark_sum("total_amount").alias("total_revenue"),
                avg("total_amount").alias("avg_order_value"),
                approx_count_distinct("customer.customer_id").alias("unique_customers"),
                spark_sum(when(col("customer.is_new_customer"), 1).otherwise(0)).alias("new_customer_count"),
                spark_sum(expr("size(items)")).alias("total_items"),
                spark_sum("discount_amount").alias("total_discount")
            ) \
            .select(
                col("window.start").alias("window_start"),
                col("window.end").alias("window_end"),
                lit("1_minute").alias("granularity"),
                lit("region").alias("dimension_type"),
                col("dimension_value"),
                col("order_count"),
                col("total_revenue"),
                col("avg_order_value"),
                col("unique_customers"),
                col("new_customer_count"),
                col("total_items"),
                col("total_discount"),
                current_timestamp().alias("updated_at")
            )

    def _create_hourly_aggregations(self, orders_df: DataFrame) -> DataFrame:
        """Create 1-hour window aggregations."""
        return orders_df \
            .filter(col("event_type") == "order_created") \
            .withWatermark("order_ts", "2 hours") \
            .groupBy(
                window(col("order_ts"), "1 hour"),
                col("channel").alias("dimension_value")
            ) \
            .agg(
                count("*").alias("order_count"),
                spark_sum("total_amount").alias("total_revenue"),
                avg("total_amount").alias("avg_order_value"),
                approx_count_distinct("customer.customer_id").alias("unique_customers"),
                spark_sum(when(col("customer.is_new_customer"), 1).otherwise(0)).alias("new_customer_count"),
                spark_sum(expr("size(items)")).alias("total_items"),
                spark_sum("discount_amount").alias("total_discount")
            ) \
            .select(
                col("window.start").alias("window_start"),
                col("window.end").alias("window_end"),
                lit("1_hour").alias("granularity"),
                lit("channel").alias("dimension_type"),
                col("dimension_value"),
                col("order_count"),
                col("total_revenue"),
                col("avg_order_value"),
                col("unique_customers"),
                col("new_customer_count"),
                col("total_items"),
                col("total_discount"),
                current_timestamp().alias("updated_at")
            )

    def _write_to_redis(self, batch_df: DataFrame, batch_id: int):
        """
        Write the latest aggregates to Redis for the API.

        Every write sets a value instead of incrementing it. Spark emits a window's
        running total each time it changes, so adding those up would count orders repeatedly.
        """
        rows = batch_df \
            .withColumn("start_epoch", unix_timestamp("window_start")) \
            .withColumn("window_start", date_format("window_start", ISO_FORMAT)) \
            .withColumn("window_end", date_format("window_end", ISO_FORMAT)) \
            .withColumn("updated_at", date_format("updated_at", ISO_FORMAT)) \
            .orderBy("start_epoch") \
            .collect()

        try:
            with redis.Redis(host=self.redis_host, port=self.redis_port, decode_responses=True) as r:
                pipe = r.pipeline()
                for row in rows:
                    base_key = f"metrics:{row['granularity']}:{row['dimension_type']}:{row['dimension_value']}"
                    ttl = 3600 if row['granularity'] == '1_minute' else 86400

                    # A late order can update an old window, which must not replace the latest one.
                    latest_key = f"{base_key}:latest"
                    if row['window_start'] >= (r.hget(latest_key, "window_start") or ""):
                        pipe.hset(latest_key, mapping={name: str(row[name]) for name in LATEST_FIELDS})
                        pipe.expire(latest_key, ttl)

                    # Replace this window's point in the time series. The value ends with the
                    # window start because Redis would merge two windows with equal values.
                    ts_key = f"{base_key}:timeseries"
                    value = (f"{row['order_count']}:{row['total_revenue']:.2f}:"
                             f"{row['avg_order_value']:.2f}:{row['start_epoch']}")
                    pipe.zremrangebyscore(ts_key, row['start_epoch'], row['start_epoch'])
                    pipe.zadd(ts_key, {value: row['start_epoch']})
                    pipe.expire(ts_key, 86400)  # 24 hour retention

                pipe.execute()
        except redis.RedisError as e:
            # Delta has the data, and later batches write to Redis again.
            logger.error(f"Batch {batch_id}: could not write to Redis: {e}")

    def _write_global_totals(self, batch_id: int):
        """Recalculate the all-time totals from Delta, so they can't drift."""
        totals = self.spark.read.format("delta").load(f"{self.delta_path}/aggregations") \
            .filter(col("granularity") == "1_minute") \
            .agg(spark_sum("order_count").alias("orders"), spark_sum("total_revenue").alias("revenue")) \
            .first()

        try:
            with redis.Redis(host=self.redis_host, port=self.redis_port, decode_responses=True) as r:
                r.mset({
                    "metrics:global:total_orders": totals["orders"] or 0,
                    "metrics:global:total_revenue": round(totals["revenue"] or 0, 2),
                    "metrics:global:last_update": datetime.now(timezone.utc).isoformat(),
                })
        except redis.RedisError as e:
            logger.error(f"Batch {batch_id}: could not write totals to Redis: {e}")

    def start_processing(self):
        """Start all streaming queries."""
        logger.info("Starting order stream processing...")

        # Read from Kafka
        kafka_df = self._read_kafka_stream()
        orders_df = self._parse_orders(kafka_df)

        # 1. Write raw orders to Delta Lake
        raw_orders = self._transform_raw_orders(orders_df)
        raw_query = raw_orders.writeStream \
            .format("delta") \
            .outputMode("append") \
            .option("checkpointLocation", f"{self.checkpoint_path}/raw_orders") \
            .option("mergeSchema", "true") \
            .trigger(processingTime=self.processing_time) \
            .start(f"{self.delta_path}/raw_orders")

        logger.info("Raw orders stream started")

        # 2. Write exploded items to Delta Lake
        items_df = self._explode_items(orders_df)
        items_query = items_df.writeStream \
            .format("delta") \
            .outputMode("append") \
            .option("checkpointLocation", f"{self.checkpoint_path}/order_items") \
            .partitionBy("partition_date", "category") \
            .trigger(processingTime=self.processing_time) \
            .start(f"{self.delta_path}/order_items")

        logger.info("Order items stream started")

        # 3. Write minute aggregations to Delta Lake and Redis
        minute_agg = self._create_minute_aggregations(orders_df)
        minute_query = minute_agg.writeStream \
            .outputMode("update") \
            .foreachBatch(lambda df, id: self._write_aggregations_batch(df, id, "1_minute")) \
            .option("checkpointLocation", f"{self.checkpoint_path}/minute_aggregations") \
            .trigger(processingTime=self.processing_time) \
            .start()

        logger.info("Minute aggregations stream started")

        # 4. Write hourly aggregations to Delta Lake and Redis
        hourly_agg = self._create_hourly_aggregations(orders_df)
        hourly_query = hourly_agg.writeStream \
            .outputMode("update") \
            .foreachBatch(lambda df, id: self._write_aggregations_batch(df, id, "1_hour")) \
            .option("checkpointLocation", f"{self.checkpoint_path}/hourly_aggregations") \
            .trigger(processingTime=self.hourly_processing_time) \
            .start()

        logger.info("Hourly aggregations stream started")

        # Store query references
        self.queries = {
            "raw_orders": raw_query,
            "order_items": items_query,
            "minute_aggregations": minute_query,
            "hourly_aggregations": hourly_query
        }

        logger.info("All streams started successfully")

        return self.queries

    def _write_aggregations_batch(self, batch_df: DataFrame, batch_id: int, granularity: str):
        """Write one batch of aggregates. Running it again with the same batch changes nothing."""
        batch_df.persist()
        try:
            if batch_df.isEmpty():
                return

            # Matching on a literal granularity keeps the minute and hourly queries in
            # separate partitions, so their merges don't conflict.
            DeltaTable.forPath(self.spark, f"{self.delta_path}/aggregations").alias("t") \
                .merge(
                    batch_df.alias("s"),
                    f"""t.granularity = '{granularity}'
                        AND t.window_start = s.window_start
                        AND t.dimension_type = s.dimension_type
                        AND t.dimension_value <=> s.dimension_value"""
                ) \
                .whenMatchedUpdateAll() \
                .whenNotMatchedInsertAll() \
                .execute()

            self._write_to_redis(batch_df, batch_id)
            if granularity == "1_minute":
                self._write_global_totals(batch_id)

            logger.info(f"Batch {batch_id} ({granularity}): processed")
        finally:
            batch_df.unpersist()

    def await_termination(self, timeout: Optional[int] = None):
        """Wait until any streaming query stops, and raise if it failed."""
        self.spark.streams.awaitAnyTermination(timeout)

    def stop(self):
        """Stop all streaming queries gracefully."""
        logger.info("Stopping all streaming queries...")
        for name, query in self.queries.items():
            try:
                query.stop()
                logger.info(f"Stopped {name} query")
            except Exception as e:
                logger.error(f"Error stopping {name} query: {e}")

        self.spark.stop()
        logger.info("Spark session stopped")


def main():
    """Main entry point."""
    import argparse

    parser = argparse.ArgumentParser(description='Order Stream Processor')
    parser.add_argument('--kafka-servers', default='localhost:9092',
                        help='Kafka bootstrap servers')
    parser.add_argument('--kafka-topic', default='orders',
                        help='Kafka topic to consume')
    parser.add_argument('--delta-path', default='/data/delta',
                        help='Delta Lake base path')
    parser.add_argument('--checkpoint-path', default='/data/checkpoints',
                        help='Checkpoint base path')
    parser.add_argument('--redis-host', default='localhost',
                        help='Redis host')
    parser.add_argument('--redis-port', type=int, default=6379,
                        help='Redis port')
    parser.add_argument('--shuffle-partitions', type=int, default=200,
                        help='Spark shuffle partitions; use a few when running on one machine')

    args = parser.parse_args()

    processor = OrderStreamProcessor(
        kafka_bootstrap_servers=args.kafka_servers,
        kafka_topic=args.kafka_topic,
        delta_path=args.delta_path,
        checkpoint_path=args.checkpoint_path,
        redis_host=args.redis_host,
        redis_port=args.redis_port,
        shuffle_partitions=args.shuffle_partitions
    )

    try:
        processor.start_processing()
        processor.await_termination()
    except KeyboardInterrupt:
        logger.info("Received interrupt signal")
    finally:
        processor.stop()


if __name__ == '__main__':
    main()
