"""
Kafka producer for generating realistic e-commerce order events.
Supports configurable throughput and realistic data distribution.
"""
import asyncio
import json
import logging
import random
import signal
import sys
import time
from datetime import datetime, timedelta
from typing import List, Optional, Callable
from uuid import uuid4

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from prometheus_client import Counter, Histogram, Gauge, start_http_server

from .models import (
    OrderEvent, OrderItem, CustomerInfo,
    OrderStatus, PaymentMethod, Currency
)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Prometheus metrics
ORDERS_PRODUCED = Counter(
    'orders_produced_total',
    'Total number of orders produced',
    ['status', 'channel', 'region']
)
PRODUCTION_LATENCY = Histogram(
    'order_production_latency_seconds',
    'Time to produce an order to Kafka',
    buckets=[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0]
)
ORDERS_PER_SECOND = Gauge(
    'orders_per_second',
    'Current orders per second rate'
)
PRODUCTION_ERRORS = Counter(
    'order_production_errors_total',
    'Total number of production errors',
    ['error_type']
)


class DataGenerator:
    """Generates realistic e-commerce data with configurable distributions."""

    # Product catalog with realistic categories and prices
    PRODUCTS = [
        {"id": "ELEC-001", "name": "Wireless Earbuds Pro", "category": "Electronics", "subcategory": "Audio", "price": 149.99},
        {"id": "ELEC-002", "name": "Smart Watch Series 5", "category": "Electronics", "subcategory": "Wearables", "price": 399.99},
        {"id": "ELEC-003", "name": "4K Webcam", "category": "Electronics", "subcategory": "Cameras", "price": 129.99},
        {"id": "ELEC-004", "name": "Mechanical Keyboard RGB", "category": "Electronics", "subcategory": "Accessories", "price": 89.99},
        {"id": "ELEC-005", "name": "27\" Gaming Monitor", "category": "Electronics", "subcategory": "Displays", "price": 349.99},
        {"id": "CLOTH-001", "name": "Premium Cotton T-Shirt", "category": "Clothing", "subcategory": "Tops", "price": 29.99},
        {"id": "CLOTH-002", "name": "Slim Fit Jeans", "category": "Clothing", "subcategory": "Bottoms", "price": 79.99},
        {"id": "CLOTH-003", "name": "Running Shoes Pro", "category": "Clothing", "subcategory": "Footwear", "price": 129.99},
        {"id": "CLOTH-004", "name": "Winter Jacket", "category": "Clothing", "subcategory": "Outerwear", "price": 199.99},
        {"id": "HOME-001", "name": "Smart LED Bulb Pack", "category": "Home", "subcategory": "Lighting", "price": 49.99},
        {"id": "HOME-002", "name": "Robot Vacuum Cleaner", "category": "Home", "subcategory": "Appliances", "price": 299.99},
        {"id": "HOME-003", "name": "Memory Foam Pillow", "category": "Home", "subcategory": "Bedding", "price": 59.99},
        {"id": "HOME-004", "name": "Air Purifier HEPA", "category": "Home", "subcategory": "Air Quality", "price": 179.99},
        {"id": "BEAUTY-001", "name": "Skincare Set Premium", "category": "Beauty", "subcategory": "Skincare", "price": 89.99},
        {"id": "BEAUTY-002", "name": "Hair Dryer Professional", "category": "Beauty", "subcategory": "Hair Care", "price": 149.99},
        {"id": "SPORTS-001", "name": "Yoga Mat Premium", "category": "Sports", "subcategory": "Fitness", "price": 39.99},
        {"id": "SPORTS-002", "name": "Dumbbell Set 50lb", "category": "Sports", "subcategory": "Weights", "price": 199.99},
        {"id": "BOOKS-001", "name": "Best Seller Novel", "category": "Books", "subcategory": "Fiction", "price": 24.99},
        {"id": "BOOKS-002", "name": "Programming Guide", "category": "Books", "subcategory": "Technical", "price": 49.99},
    ]

    # Region distribution (weighted by e-commerce volume)
    REGIONS = [
        {"region": "North America", "country": "US", "weight": 35},
        {"region": "North America", "country": "CA", "weight": 5},
        {"region": "Europe", "country": "GB", "weight": 10},
        {"region": "Europe", "country": "DE", "weight": 8},
        {"region": "Europe", "country": "FR", "weight": 6},
        {"region": "Asia Pacific", "country": "JP", "weight": 8},
        {"region": "Asia Pacific", "country": "AU", "weight": 5},
        {"region": "Asia Pacific", "country": "SG", "weight": 3},
        {"region": "Latin America", "country": "BR", "weight": 5},
        {"region": "Latin America", "country": "MX", "weight": 5},
        {"region": "Middle East", "country": "AE", "weight": 5},
        {"region": "Middle East", "country": "SA", "weight": 5},
    ]

    CHANNELS = ["web", "mobile_app", "marketplace", "social"]
    CHANNEL_WEIGHTS = [45, 35, 15, 5]

    CUSTOMER_SEGMENTS = ["standard", "premium", "vip"]
    SEGMENT_WEIGHTS = [70, 25, 5]

    SHIPPING_METHODS = ["standard", "express", "next_day", "pickup"]

    REFERRERS = [
        "google.com", "facebook.com", "instagram.com", "tiktok.com",
        "twitter.com", "youtube.com", "direct", "email", None
    ]

    @classmethod
    def generate_customer(cls) -> CustomerInfo:
        """Generate a realistic customer."""
        region_data = random.choices(
            cls.REGIONS,
            weights=[r["weight"] for r in cls.REGIONS]
        )[0]

        segment = random.choices(
            cls.CUSTOMER_SEGMENTS,
            weights=cls.SEGMENT_WEIGHTS
        )[0]

        # VIP customers have higher lifetime value
        ltv_ranges = {
            "standard": (100, 2000),
            "premium": (2000, 10000),
            "vip": (10000, 100000)
        }
        ltv_range = ltv_ranges[segment]

        customer_id = f"CUST-{uuid4().hex[:12].upper()}"

        return CustomerInfo(
            customer_id=customer_id,
            email=f"{customer_id.lower()}@example.com",
            segment=segment,
            region=region_data["region"],
            country_code=region_data["country"],
            is_new_customer=random.random() < 0.15,  # 15% new customers
            lifetime_value=round(random.uniform(*ltv_range), 2)
        )

    @classmethod
    def generate_items(cls, num_items: int = None) -> List[OrderItem]:
        """Generate order items with realistic distribution."""
        if num_items is None:
            # Most orders have 1-3 items, occasionally more
            num_items = random.choices(
                [1, 2, 3, 4, 5, 6],
                weights=[40, 30, 15, 8, 5, 2]
            )[0]

        items = []
        selected_products = random.sample(cls.PRODUCTS, min(num_items, len(cls.PRODUCTS)))

        for product in selected_products:
            # Quantity distribution: mostly 1, sometimes more
            quantity = random.choices(
                [1, 2, 3, 4, 5],
                weights=[60, 25, 10, 3, 2]
            )[0]

            # Discount: 70% no discount, 30% some discount
            discount = 0.0
            if random.random() < 0.3:
                discount = random.choice([5, 10, 15, 20, 25, 30])

            items.append(OrderItem(
                item_id=f"ITEM-{uuid4().hex[:8].upper()}",
                product_id=product["id"],
                product_name=product["name"],
                category=product["category"],
                subcategory=product["subcategory"],
                quantity=quantity,
                unit_price=product["price"],
                discount_percent=discount
            ))

        return items

    @classmethod
    def generate_order(cls) -> OrderEvent:
        """Generate a complete realistic order event."""
        customer = cls.generate_customer()
        items = cls.generate_items()

        # Calculate financials
        subtotal = sum(item.total_price for item in items)

        # Tax rate varies by region
        tax_rates = {"US": 0.08, "CA": 0.13, "GB": 0.20, "DE": 0.19, "FR": 0.20,
                     "JP": 0.10, "AU": 0.10, "SG": 0.08, "BR": 0.17, "MX": 0.16,
                     "AE": 0.05, "SA": 0.15}
        tax_rate = tax_rates.get(customer.country_code, 0.10)
        tax_amount = round(subtotal * tax_rate, 2)

        # Shipping based on subtotal and method
        shipping_method = random.choice(cls.SHIPPING_METHODS)
        shipping_rates = {"standard": 5.99, "express": 12.99, "next_day": 24.99, "pickup": 0.0}
        shipping_amount = shipping_rates[shipping_method]

        # Free shipping for orders over $100
        if subtotal > 100:
            shipping_amount = 0.0

        # Order-level discount for premium/vip customers
        discount_amount = 0.0
        if customer.segment == "premium" and subtotal > 50:
            discount_amount = round(subtotal * 0.05, 2)
        elif customer.segment == "vip" and subtotal > 50:
            discount_amount = round(subtotal * 0.10, 2)

        total_amount = round(subtotal + tax_amount + shipping_amount - discount_amount, 2)

        # Channel and attribution
        channel = random.choices(cls.CHANNELS, weights=cls.CHANNEL_WEIGHTS)[0]
        referrer = random.choice(cls.REFERRERS)
        campaign_id = f"CAMP-{random.randint(1000, 9999)}" if random.random() < 0.3 else None

        # Payment method distribution
        payment_method = random.choices(
            list(PaymentMethod),
            weights=[35, 20, 20, 10, 10, 4, 1]
        )[0]

        # Currency based on region
        currency_map = {"US": Currency.USD, "CA": Currency.CAD, "GB": Currency.GBP,
                        "DE": Currency.EUR, "FR": Currency.EUR, "JP": Currency.JPY,
                        "AU": Currency.AUD}
        currency = currency_map.get(customer.country_code, Currency.USD)

        order_timestamp = datetime.utcnow() - timedelta(seconds=random.randint(0, 60))

        return OrderEvent(
            order_id=f"ORD-{uuid4().hex[:12].upper()}",
            order_timestamp=order_timestamp,
            event_type="order_created",
            status=OrderStatus.PENDING,
            items=items,
            customer=customer,
            currency=currency,
            subtotal=round(subtotal, 2),
            tax_amount=tax_amount,
            shipping_amount=shipping_amount,
            discount_amount=discount_amount,
            total_amount=total_amount,
            payment_method=payment_method,
            shipping_method=shipping_method,
            shipping_address_country=customer.country_code,
            channel=channel,
            referrer=referrer,
            campaign_id=campaign_id,
            metadata={
                "user_agent": "Mozilla/5.0",
                "ip_country": customer.country_code,
                "session_id": str(uuid4())
            }
        )


class OrderProducer:
    """
    High-performance Kafka producer for order events.
    Supports configurable throughput, batching, and exactly-once semantics.
    """

    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        topic: str = "orders",
        enable_idempotence: bool = True,
        acks: str = "all",
        batch_size: int = 16384,
        linger_ms: int = 5,
        compression_type: str = "snappy",
        metrics_port: int = 8000,
        create_topic: bool = True,
        num_partitions: int = 12,
        replication_factor: int = 3
    ):
        """
        Initialize the Kafka producer.

        Args:
            bootstrap_servers: Kafka bootstrap servers
            topic: Target Kafka topic
            enable_idempotence: Enable the idempotent producer
            acks: Acknowledgment level (all for durability)
            batch_size: Batch size in bytes
            linger_ms: Time to wait for batch to fill
            compression_type: Compression algorithm
            metrics_port: Port for Prometheus metrics
            create_topic: Create topic if not exists
            num_partitions: Number of partitions for new topic
            replication_factor: Replication factor for new topic
        """
        self.topic = topic
        self.bootstrap_servers = bootstrap_servers
        self.running = False
        self._delivery_callbacks: List[Callable] = []

        # Producer configuration optimized for throughput and reliability
        self.config = {
            'bootstrap.servers': bootstrap_servers,
            'client.id': f'order-producer-{uuid4().hex[:8]}',
            'acks': acks,
            'enable.idempotence': enable_idempotence,
            'batch.size': batch_size,
            'linger.ms': linger_ms,
            'compression.type': compression_type,
            'max.in.flight.requests.per.connection': 5 if enable_idempotence else 1000000,
            'retries': 2147483647,  # Infinite retries with idempotence
            'delivery.timeout.ms': 120000,
            'request.timeout.ms': 30000,
            # Performance tuning
            'queue.buffering.max.messages': 100000,
            'queue.buffering.max.kbytes': 1048576,
        }

        self.producer = Producer(self.config)
        logger.info(f"Initialized Kafka producer with config: {self.config}")

        # Create topic if needed
        if create_topic:
            self._ensure_topic_exists(num_partitions, replication_factor)

        # Start metrics server
        try:
            start_http_server(metrics_port)
            logger.info(f"Prometheus metrics server started on port {metrics_port}")
        except Exception as e:
            logger.warning(f"Could not start metrics server: {e}")

    def _ensure_topic_exists(self, num_partitions: int, replication_factor: int):
        """Create topic if it doesn't exist."""
        admin = AdminClient({'bootstrap.servers': self.bootstrap_servers})

        try:
            metadata = admin.list_topics(timeout=10)
            if self.topic not in metadata.topics:
                logger.info(f"Creating topic {self.topic}")
                new_topic = NewTopic(
                    self.topic,
                    num_partitions=num_partitions,
                    replication_factor=replication_factor,
                    config={
                        'retention.ms': str(7 * 24 * 60 * 60 * 1000),  # 7 days
                        'cleanup.policy': 'delete',
                        'compression.type': 'snappy',
                        'min.insync.replicas': str(min(2, replication_factor))
                    }
                )
                futures = admin.create_topics([new_topic])
                for topic, future in futures.items():
                    try:
                        future.result()
                        logger.info(f"Topic {topic} created successfully")
                    except Exception as e:
                        logger.warning(f"Topic creation failed: {e}")
            else:
                logger.info(f"Topic {self.topic} already exists")
        except Exception as e:
            logger.warning(f"Could not check/create topic: {e}")

    def _delivery_report(self, err, msg):
        """Callback for delivery confirmation."""
        if err is not None:
            logger.error(f"Message delivery failed: {err}")
            PRODUCTION_ERRORS.labels(error_type=str(type(err).__name__)).inc()
        else:
            # Call any registered callbacks
            for callback in self._delivery_callbacks:
                try:
                    callback(msg)
                except Exception as e:
                    logger.error(f"Callback error: {e}")

    def produce_order(self, order: OrderEvent) -> bool:
        """
        Produce a single order event to Kafka.

        Args:
            order: Order event to produce

        Returns:
            bool: True if successfully queued
        """
        start_time = time.time()

        try:
            # Serialize to JSON
            value = json.dumps(order.to_kafka_message()).encode('utf-8')

            # Use customer_id as key for consistent partitioning
            key = order.customer.customer_id.encode('utf-8')

            # Produce with headers for traceability
            headers = [
                ('event_id', order.event_id.encode('utf-8')),
                ('event_type', order.event_type.encode('utf-8')),
                ('event_version', order.event_version.encode('utf-8')),
                ('source_system', order.source_system.encode('utf-8')),
                ('produced_at', datetime.utcnow().isoformat().encode('utf-8'))
            ]

            self.producer.produce(
                topic=self.topic,
                value=value,
                key=key,
                headers=headers,
                callback=self._delivery_report
            )

            # Record metrics
            latency = time.time() - start_time
            PRODUCTION_LATENCY.observe(latency)
            ORDERS_PRODUCED.labels(
                status=order.status,
                channel=order.channel,
                region=order.customer.region
            ).inc()

            return True

        except Exception as e:
            logger.error(f"Error producing order: {e}")
            PRODUCTION_ERRORS.labels(error_type=type(e).__name__).inc()
            return False

    def flush(self, timeout: float = 30.0):
        """Flush pending messages."""
        remaining = self.producer.flush(timeout)
        if remaining > 0:
            logger.warning(f"{remaining} messages still in queue after flush")
        return remaining

    async def run_continuous(
        self,
        target_rate: float = 100.0,
        duration_seconds: Optional[float] = None,
        burst_enabled: bool = True,
        burst_probability: float = 0.05,
        burst_multiplier: float = 3.0
    ):
        """
        Run continuous order production at target rate.

        Args:
            target_rate: Target orders per second
            duration_seconds: Run duration (None for infinite)
            burst_enabled: Enable random traffic bursts
            burst_probability: Probability of burst per second
            burst_multiplier: Rate multiplier during burst
        """
        self.running = True
        start_time = time.time()
        orders_produced = 0

        logger.info(f"Starting continuous production at {target_rate} orders/sec")

        # Setup graceful shutdown
        def signal_handler(sig, frame):
            logger.info("Shutdown signal received")
            self.running = False

        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)

        try:
            while self.running:
                loop_start = time.time()

                # Check duration limit
                if duration_seconds and (loop_start - start_time) >= duration_seconds:
                    logger.info("Duration limit reached")
                    break

                # Calculate current rate (with potential burst)
                current_rate = target_rate
                if burst_enabled and random.random() < burst_probability:
                    current_rate *= burst_multiplier
                    logger.info(f"Traffic burst! Rate: {current_rate:.0f}/sec")

                # Produce orders for this second
                orders_this_second = int(current_rate)
                interval = 1.0 / orders_this_second if orders_this_second > 0 else 1.0

                for i in range(orders_this_second):
                    if not self.running:
                        break

                    order = DataGenerator.generate_order()
                    self.produce_order(order)
                    orders_produced += 1

                    # Poll for callbacks
                    self.producer.poll(0)

                    # Rate limiting
                    elapsed = time.time() - loop_start
                    expected = (i + 1) * interval
                    if elapsed < expected:
                        await asyncio.sleep(expected - elapsed)

                # Update metrics
                actual_rate = orders_this_second / max(time.time() - loop_start, 0.001)
                ORDERS_PER_SECOND.set(actual_rate)

                # Log progress
                if orders_produced % 1000 == 0:
                    elapsed = time.time() - start_time
                    logger.info(
                        f"Produced {orders_produced:,} orders in {elapsed:.1f}s "
                        f"({orders_produced/elapsed:.1f} orders/sec)"
                    )

        finally:
            logger.info("Flushing remaining messages...")
            self.flush()
            logger.info(f"Production complete. Total orders: {orders_produced:,}")

    def run_batch(self, num_orders: int, parallel_factor: int = 10) -> int:
        """
        Produce a batch of orders as fast as possible.

        Args:
            num_orders: Number of orders to produce
            parallel_factor: Number of orders to queue before polling

        Returns:
            int: Number of orders produced
        """
        logger.info(f"Starting batch production of {num_orders:,} orders")
        start_time = time.time()
        produced = 0

        for i in range(num_orders):
            order = DataGenerator.generate_order()
            self.produce_order(order)
            produced += 1

            # Periodic polling and progress
            if produced % parallel_factor == 0:
                self.producer.poll(0)

            if produced % 10000 == 0:
                elapsed = time.time() - start_time
                rate = produced / elapsed
                logger.info(f"Progress: {produced:,}/{num_orders:,} ({rate:.0f}/sec)")

        self.flush()

        elapsed = time.time() - start_time
        rate = produced / elapsed
        logger.info(f"Batch complete: {produced:,} orders in {elapsed:.2f}s ({rate:.0f}/sec)")

        return produced

    def close(self):
        """Close the producer."""
        self.running = False
        self.flush()
        logger.info("Producer closed")


def main():
    """Main entry point for the producer."""
    import argparse

    parser = argparse.ArgumentParser(description='Order Event Producer')
    parser.add_argument('--bootstrap-servers', default='localhost:9092',
                        help='Kafka bootstrap servers')
    parser.add_argument('--topic', default='orders', help='Kafka topic')
    parser.add_argument('--rate', type=float, default=100.0,
                        help='Target orders per second')
    parser.add_argument('--duration', type=float, default=None,
                        help='Duration in seconds (default: infinite)')
    parser.add_argument('--batch', type=int, default=None,
                        help='Batch mode: produce N orders and exit')
    parser.add_argument('--metrics-port', type=int, default=8000,
                        help='Prometheus metrics port')

    parser.add_argument('--partitions', type=int, default=12,
                        help='Partitions, if the topic has to be created')
    parser.add_argument('--replication-factor', type=int, default=3,
                        help='Replicas, if the topic has to be created')

    args = parser.parse_args()

    producer = OrderProducer(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        metrics_port=args.metrics_port,
        num_partitions=args.partitions,
        replication_factor=args.replication_factor
    )

    try:
        if args.batch:
            producer.run_batch(args.batch)
        else:
            asyncio.run(producer.run_continuous(
                target_rate=args.rate,
                duration_seconds=args.duration
            ))
    finally:
        producer.close()


if __name__ == '__main__':
    main()
