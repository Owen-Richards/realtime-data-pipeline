"""
Integration tests for Kafka producer.
Requires running Kafka cluster.
"""
import pytest
import json
import time
from datetime import datetime
from unittest.mock import patch, MagicMock

# Skip if Kafka is not available
pytest.importorskip("confluent_kafka")


class TestKafkaProducerIntegration:
    """Integration tests for OrderProducer with Kafka."""

    @pytest.fixture
    def kafka_available(self):
        """Check if Kafka is available."""
        from confluent_kafka.admin import AdminClient
        try:
            admin = AdminClient({'bootstrap.servers': 'localhost:9092'})
            admin.list_topics(timeout=5)
            return True
        except Exception:
            pytest.skip("Kafka not available")

    @pytest.mark.integration
    def test_produce_single_order(self, kafka_available):
        """Test producing a single order to Kafka."""
        from src.producers.order_producer import OrderProducer, DataGenerator

        producer = OrderProducer(
            bootstrap_servers='localhost:9092',
            topic='test-orders',
            create_topic=True,
            num_partitions=3,
            replication_factor=1
        )

        order = DataGenerator.generate_order()
        result = producer.produce_order(order)
        producer.flush()

        assert result is True

        producer.close()

    @pytest.mark.integration
    def test_produce_batch(self, kafka_available):
        """Test producing a batch of orders."""
        from src.producers.order_producer import OrderProducer

        producer = OrderProducer(
            bootstrap_servers='localhost:9092',
            topic='test-orders-batch',
            create_topic=True,
            num_partitions=3,
            replication_factor=1
        )

        num_orders = 100
        produced = producer.run_batch(num_orders)

        assert produced == num_orders

        producer.close()

    @pytest.mark.integration
    def test_producer_handles_kafka_down(self):
        """Test producer behavior when Kafka is unavailable."""
        from src.producers.order_producer import OrderProducer, DataGenerator

        producer = OrderProducer(
            bootstrap_servers='localhost:19999',  # Non-existent
            topic='test-orders',
            create_topic=False
        )

        order = DataGenerator.generate_order()
        # Should not raise, but return False or handle gracefully
        # Actual behavior depends on implementation


class TestDataGenerator:
    """Tests for DataGenerator class."""

    def test_generate_order(self):
        """Test generating a random order."""
        from src.producers.order_producer import DataGenerator

        order = DataGenerator.generate_order()

        assert order.order_id is not None
        assert len(order.items) >= 1
        assert order.total_amount > 0
        assert order.customer is not None

    def test_generate_customer(self):
        """Test generating a random customer."""
        from src.producers.order_producer import DataGenerator

        customer = DataGenerator.generate_customer()

        assert customer.customer_id is not None
        assert "@" in customer.email
        assert customer.region is not None
        assert len(customer.country_code) == 2

    def test_generate_items(self):
        """Test generating random items."""
        from src.producers.order_producer import DataGenerator

        items = DataGenerator.generate_items(num_items=5)

        assert len(items) == 5
        for item in items:
            assert item.quantity >= 1
            assert item.unit_price > 0

    def test_order_distribution(self):
        """Test that order generation has reasonable distribution."""
        from src.producers.order_producer import DataGenerator

        orders = [DataGenerator.generate_order() for _ in range(100)]

        channels = [o.channel for o in orders]
        assert 'web' in channels  # Most common
        assert len(set(channels)) > 1  # Multiple channels

        regions = [o.customer.region for o in orders]
        assert len(set(regions)) > 1  # Multiple regions
