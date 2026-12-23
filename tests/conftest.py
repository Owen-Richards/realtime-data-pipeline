"""
Pytest configuration and fixtures.
"""
import os
import sys
import pytest
from datetime import datetime

# Add src to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

# Spark workers must use the same Python as the tests
os.environ.setdefault('PYSPARK_PYTHON', sys.executable)


def pytest_configure(config):
    """Configure pytest with custom markers."""
    config.addinivalue_line(
        "markers", "integration: marks tests as integration tests (deselect with '-m \"not integration\"')"
    )
    config.addinivalue_line(
        "markers", "slow: marks tests as slow (deselect with '-m \"not slow\"')"
    )


@pytest.fixture
def sample_order():
    """Create a sample order for testing."""
    return {
        'event_id': 'evt-123',
        'order_id': 'ord-123',
        'event_timestamp': datetime.utcnow().isoformat(),
        'order_timestamp': datetime.utcnow().isoformat(),
        'event_type': 'order_created',
        'status': 'pending',
        'items': [
            {
                'item_id': 'item-1',
                'product_id': 'prod-1',
                'product_name': 'Test Product',
                'category': 'Electronics',
                'subcategory': 'Audio',
                'quantity': 2,
                'unit_price': 99.99,
                'discount_percent': 10.0
            }
        ],
        'customer': {
            'customer_id': 'cust-1',
            'email': 'test@example.com',
            'segment': 'premium',
            'region': 'North America',
            'country_code': 'US',
            'is_new_customer': False,
            'lifetime_value': 5000.0
        },
        'currency': 'USD',
        'subtotal': 179.98,
        'tax_amount': 14.40,
        'shipping_amount': 0.0,
        'discount_amount': 18.00,
        'total_amount': 176.38,
        'payment_method': 'credit_card',
        'shipping_method': 'express',
        'shipping_address_country': 'US',
        'channel': 'web',
        'referrer': 'google.com',
        'campaign_id': 'CAMP-123',
        'metadata': {}
    }


@pytest.fixture
def sample_aggregation():
    """Create a sample aggregation result for testing."""
    return {
        'window_start': '2024-01-01T00:00:00',
        'window_end': '2024-01-01T00:01:00',
        'granularity': '1_minute',
        'dimension_type': 'region',
        'dimension_value': 'North America',
        'order_count': 150,
        'total_revenue': 15000.00,
        'avg_order_value': 100.00,
        'unique_customers': 120,
        'new_customers': 15,
        'total_items': 350,
        'total_discount': 1500.00
    }
