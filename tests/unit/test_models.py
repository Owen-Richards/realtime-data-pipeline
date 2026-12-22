"""
Unit tests for order event models.
"""
import pytest
from datetime import datetime
from uuid import uuid4

from src.producers.models import (
    OrderEvent, OrderItem, CustomerInfo,
    OrderStatus, PaymentMethod, Currency
)


class TestOrderItem:
    """Tests for OrderItem model."""

    def test_create_valid_item(self):
        """Test creating a valid order item."""
        item = OrderItem(
            item_id="ITEM-001",
            product_id="PROD-001",
            product_name="Test Product",
            category="Electronics",
            subcategory="Audio",
            quantity=2,
            unit_price=99.99,
            discount_percent=10.0
        )

        assert item.item_id == "ITEM-001"
        assert item.quantity == 2
        assert item.unit_price == 99.99
        assert item.discount_percent == 10.0

    def test_total_price_calculation(self):
        """Test total price calculation with discount."""
        item = OrderItem(
            item_id="ITEM-001",
            product_id="PROD-001",
            product_name="Test Product",
            category="Electronics",
            quantity=2,
            unit_price=100.00,
            discount_percent=20.0
        )

        # 2 * 100 * (1 - 0.20) = 160.00
        assert item.total_price == 160.00

    def test_total_price_no_discount(self):
        """Test total price without discount."""
        item = OrderItem(
            item_id="ITEM-001",
            product_id="PROD-001",
            product_name="Test Product",
            category="Electronics",
            quantity=3,
            unit_price=50.00,
            discount_percent=0.0
        )

        assert item.total_price == 150.00

    def test_invalid_quantity(self):
        """Test that invalid quantity raises error."""
        with pytest.raises(ValueError):
            OrderItem(
                item_id="ITEM-001",
                product_id="PROD-001",
                product_name="Test Product",
                category="Electronics",
                quantity=0,  # Invalid: must be >= 1
                unit_price=99.99
            )

    def test_invalid_discount(self):
        """Test that discount over 100% raises error."""
        with pytest.raises(ValueError):
            OrderItem(
                item_id="ITEM-001",
                product_id="PROD-001",
                product_name="Test Product",
                category="Electronics",
                quantity=1,
                unit_price=99.99,
                discount_percent=150.0  # Invalid: max 100%
            )


class TestCustomerInfo:
    """Tests for CustomerInfo model."""

    def test_create_valid_customer(self):
        """Test creating a valid customer."""
        customer = CustomerInfo(
            customer_id="CUST-001",
            email="test@example.com",
            segment="premium",
            region="North America",
            country_code="US",
            is_new_customer=True,
            lifetime_value=5000.0
        )

        assert customer.customer_id == "CUST-001"
        assert customer.email == "test@example.com"
        assert customer.segment == "premium"
        assert customer.is_new_customer is True

    def test_invalid_email(self):
        """Test that invalid email raises error."""
        with pytest.raises(ValueError):
            CustomerInfo(
                customer_id="CUST-001",
                email="invalid-email",  # Invalid email format
                region="North America",
                country_code="US"
            )

    def test_invalid_country_code(self):
        """Test that invalid country code raises error."""
        with pytest.raises(ValueError):
            CustomerInfo(
                customer_id="CUST-001",
                email="test@example.com",
                region="North America",
                country_code="USA"  # Invalid: must be 2 chars
            )


class TestOrderEvent:
    """Tests for OrderEvent model."""

    @pytest.fixture
    def valid_customer(self):
        """Create a valid customer for testing."""
        return CustomerInfo(
            customer_id="CUST-001",
            email="test@example.com",
            segment="standard",
            region="North America",
            country_code="US"
        )

    @pytest.fixture
    def valid_items(self):
        """Create valid items for testing."""
        return [
            OrderItem(
                item_id="ITEM-001",
                product_id="PROD-001",
                product_name="Test Product",
                category="Electronics",
                quantity=1,
                unit_price=100.00
            )
        ]

    def test_create_valid_order(self, valid_customer, valid_items):
        """Test creating a valid order event."""
        order = OrderEvent(
            order_id="ORD-001",
            order_timestamp=datetime.utcnow(),
            items=valid_items,
            customer=valid_customer,
            subtotal=100.00,
            tax_amount=8.00,
            shipping_amount=5.99,
            discount_amount=0.00,
            total_amount=113.99,
            payment_method=PaymentMethod.CREDIT_CARD,
            shipping_address_country='US'
        )

        assert order.order_id == "ORD-001"
        assert order.status == OrderStatus.PENDING
        assert order.currency == Currency.USD
        assert len(order.items) == 1

    def test_order_to_kafka_message(self, valid_customer, valid_items):
        """Test converting order to Kafka message format."""
        order = OrderEvent(
            order_id="ORD-001",
            order_timestamp=datetime.utcnow(),
            items=valid_items,
            customer=valid_customer,
            subtotal=100.00,
            total_amount=100.00,
            payment_method=PaymentMethod.PAYPAL,
            shipping_address_country='US'
        )

        message = order.to_kafka_message()

        assert isinstance(message, dict)
        assert message['order_id'] == "ORD-001"
        assert isinstance(message['event_timestamp'], str)
        assert isinstance(message['order_timestamp'], str)

    def test_order_requires_items(self, valid_customer):
        """Test that order requires at least one item."""
        with pytest.raises(ValueError):
            OrderEvent(
                order_id="ORD-001",
                order_timestamp=datetime.utcnow(),
                items=[],  # Invalid: must have at least 1 item
                customer=valid_customer,
                subtotal=0.00,
                total_amount=0.00,
                payment_method=PaymentMethod.CREDIT_CARD,
                shipping_address_country='US'
            )

    def test_event_id_auto_generated(self, valid_customer, valid_items):
        """Test that event_id is auto-generated."""
        order = OrderEvent(
            order_id="ORD-001",
            order_timestamp=datetime.utcnow(),
            items=valid_items,
            customer=valid_customer,
            subtotal=100.00,
            total_amount=100.00,
            payment_method=PaymentMethod.CREDIT_CARD,
            shipping_address_country='US'
        )

        assert order.event_id is not None
        assert len(order.event_id) == 36  # UUID format


class TestEnums:
    """Tests for enum types."""

    def test_order_status_values(self):
        """Test OrderStatus enum values."""
        assert OrderStatus.PENDING.value == "pending"
        assert OrderStatus.CONFIRMED.value == "confirmed"
        assert OrderStatus.DELIVERED.value == "delivered"
        assert OrderStatus.CANCELLED.value == "cancelled"

    def test_payment_method_values(self):
        """Test PaymentMethod enum values."""
        assert PaymentMethod.CREDIT_CARD.value == "credit_card"
        assert PaymentMethod.PAYPAL.value == "paypal"
        assert PaymentMethod.CRYPTO.value == "crypto"

    def test_currency_values(self):
        """Test Currency enum values."""
        assert Currency.USD.value == "USD"
        assert Currency.EUR.value == "EUR"
        assert Currency.GBP.value == "GBP"
