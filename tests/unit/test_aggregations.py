"""
Unit tests for aggregation logic.
"""
import pytest
from datetime import datetime, timedelta
from unittest.mock import MagicMock, patch

from src.aggregations.metrics import (
    MetricsAggregator, AggregationWindow, WindowMetrics
)


class TestAggregationWindow:
    """Tests for AggregationWindow enum."""

    def test_window_seconds(self):
        """Test window duration in seconds."""
        assert AggregationWindow.SECOND.seconds == 1
        assert AggregationWindow.MINUTE.seconds == 60
        assert AggregationWindow.FIVE_MINUTES.seconds == 300
        assert AggregationWindow.HOUR.seconds == 3600
        assert AggregationWindow.DAY.seconds == 86400


class TestWindowMetrics:
    """Tests for WindowMetrics class."""

    def test_create_empty_window(self):
        """Test creating an empty window."""
        now = datetime.utcnow()
        window = WindowMetrics(
            window_start=now,
            window_end=now + timedelta(minutes=1)
        )

        assert window.order_count == 0
        assert window.total_revenue == 0.0
        assert window.avg_order_value == 0.0
        assert window.unique_customer_count == 0

    def test_avg_order_value_calculation(self):
        """Test average order value calculation."""
        now = datetime.utcnow()
        window = WindowMetrics(
            window_start=now,
            window_end=now + timedelta(minutes=1),
            order_count=10,
            total_revenue=1000.0
        )

        assert window.avg_order_value == 100.0

    def test_unique_customer_count(self):
        """Test unique customer counting."""
        now = datetime.utcnow()
        window = WindowMetrics(
            window_start=now,
            window_end=now + timedelta(minutes=1)
        )

        window.unique_customers.add("CUST-001")
        window.unique_customers.add("CUST-002")
        window.unique_customers.add("CUST-001")  # Duplicate

        assert window.unique_customer_count == 2

    def test_to_dict(self):
        """Test conversion to dictionary."""
        now = datetime.utcnow()
        window = WindowMetrics(
            window_start=now,
            window_end=now + timedelta(minutes=1),
            order_count=5,
            total_revenue=500.0,
            total_items=10,
            new_customers=2,
            order_values=[80.0, 100.0, 120.0, 100.0, 100.0]
        )

        result = window.to_dict()

        assert result['order_count'] == 5
        assert result['total_revenue'] == 500.0
        assert result['avg_order_value'] == 100.0
        assert result['total_items'] == 10
        assert result['new_customers'] == 2
        assert 'p50_order_value' in result
        assert 'p95_order_value' in result
        assert 'p99_order_value' in result


class TestMetricsAggregator:
    """Tests for MetricsAggregator class."""

    @pytest.fixture
    def mock_redis(self):
        """Create a mock Redis client."""
        with patch('src.aggregations.metrics.redis') as mock:
            mock_client = MagicMock()
            mock.Redis.return_value = mock_client
            yield mock_client

    def test_aggregator_initialization(self, mock_redis):
        """Test aggregator initialization."""
        aggregator = MetricsAggregator(
            redis_host="localhost",
            redis_port=6379,
            windows=[AggregationWindow.MINUTE]
        )

        assert AggregationWindow.MINUTE in aggregator.windows

    def test_process_order_updates_metrics(self, mock_redis):
        """Test that processing an order updates metrics."""
        aggregator = MetricsAggregator(
            redis_host="localhost",
            redis_port=6379,
            windows=[AggregationWindow.MINUTE]
        )

        order = {
            'order_id': 'ORD-001',
            'order_timestamp': datetime.utcnow().isoformat(),
            'total_amount': 100.0,
            'discount_amount': 10.0,
            'customer': {
                'customer_id': 'CUST-001',
                'region': 'North America',
                'is_new_customer': True
            },
            'items': [
                {'quantity': 2, 'category': 'Electronics'}
            ],
            'channel': 'web',
            'payment_method': 'credit_card'
        }

        aggregator.process_order(order)

        metrics = aggregator.get_current_metrics(AggregationWindow.MINUTE)

        assert metrics['order_count'] == 1
        assert metrics['total_revenue'] == 100.0

    def test_get_historical_metrics(self, mock_redis):
        """Test retrieving historical metrics."""
        aggregator = MetricsAggregator(
            redis_host="localhost",
            redis_port=6379,
            windows=[AggregationWindow.MINUTE],
            max_windows_per_type=10
        )

        history = aggregator.get_historical_metrics(
            AggregationWindow.MINUTE,
            num_windows=5
        )

        assert isinstance(history, list)

    def test_dimensional_breakdowns(self, mock_redis):
        """Test that dimensional breakdowns are tracked."""
        aggregator = MetricsAggregator(
            redis_host="localhost",
            redis_port=6379,
            windows=[AggregationWindow.MINUTE]
        )

        orders = [
            {
                'order_id': 'ORD-001',
                'order_timestamp': datetime.utcnow().isoformat(),
                'total_amount': 100.0,
                'discount_amount': 0.0,
                'customer': {
                    'customer_id': 'CUST-001',
                    'region': 'North America',
                    'is_new_customer': False
                },
                'items': [{'quantity': 1, 'category': 'Electronics'}],
                'channel': 'web',
                'payment_method': 'credit_card'
            },
            {
                'order_id': 'ORD-002',
                'order_timestamp': datetime.utcnow().isoformat(),
                'total_amount': 200.0,
                'discount_amount': 0.0,
                'customer': {
                    'customer_id': 'CUST-002',
                    'region': 'Europe',
                    'is_new_customer': False
                },
                'items': [{'quantity': 2, 'category': 'Clothing'}],
                'channel': 'mobile_app',
                'payment_method': 'paypal'
            }
        ]

        for order in orders:
            aggregator.process_order(order)

        metrics = aggregator.get_current_metrics(AggregationWindow.MINUTE)

        assert metrics['orders_by_channel']['web'] == 1
        assert metrics['orders_by_channel']['mobile_app'] == 1
        assert metrics['orders_by_region']['North America'] == 1
        assert metrics['orders_by_region']['Europe'] == 1
