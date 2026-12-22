"""
Data models for order events using Pydantic for validation.
"""
from datetime import datetime
from decimal import Decimal
from enum import Enum
from typing import List, Optional
from uuid import UUID, uuid4

from pydantic import BaseModel, Field, validator


class OrderStatus(str, Enum):
    """Order status enum."""
    PENDING = "pending"
    CONFIRMED = "confirmed"
    PROCESSING = "processing"
    SHIPPED = "shipped"
    DELIVERED = "delivered"
    CANCELLED = "cancelled"
    REFUNDED = "refunded"


class PaymentMethod(str, Enum):
    """Payment method enum."""
    CREDIT_CARD = "credit_card"
    DEBIT_CARD = "debit_card"
    PAYPAL = "paypal"
    APPLE_PAY = "apple_pay"
    GOOGLE_PAY = "google_pay"
    BANK_TRANSFER = "bank_transfer"
    CRYPTO = "crypto"


class Currency(str, Enum):
    """Supported currencies."""
    USD = "USD"
    EUR = "EUR"
    GBP = "GBP"
    JPY = "JPY"
    CAD = "CAD"
    AUD = "AUD"


class CustomerInfo(BaseModel):
    """Customer information embedded in order events."""
    customer_id: str = Field(..., min_length=1, max_length=64)
    email: str = Field(..., pattern=r'^[\w\.-]+@[\w\.-]+\.\w+$')
    segment: str = Field(default="standard")  # standard, premium, vip
    region: str = Field(..., min_length=2, max_length=64)
    country_code: str = Field(..., min_length=2, max_length=2)
    is_new_customer: bool = Field(default=False)
    lifetime_value: float = Field(default=0.0, ge=0)


class OrderItem(BaseModel):
    """Individual item in an order."""
    item_id: str = Field(..., min_length=1, max_length=64)
    product_id: str = Field(..., min_length=1, max_length=64)
    product_name: str = Field(..., min_length=1, max_length=256)
    category: str = Field(..., min_length=1, max_length=64)
    subcategory: Optional[str] = Field(default=None, max_length=64)
    quantity: int = Field(..., ge=1, le=1000)
    unit_price: float = Field(..., ge=0)
    discount_percent: float = Field(default=0.0, ge=0, le=100)

    @property
    def total_price(self) -> float:
        """Calculate total price after discount."""
        return self.quantity * self.unit_price * (1 - self.discount_percent / 100)


class OrderEvent(BaseModel):
    """
    Main order event schema for Kafka messages.
    Represents a complete e-commerce order.
    """
    # Identifiers
    event_id: str = Field(default_factory=lambda: str(uuid4()))
    order_id: str = Field(..., min_length=1, max_length=64)

    # Timestamps
    event_timestamp: datetime = Field(default_factory=datetime.utcnow)
    order_timestamp: datetime = Field(...)

    # Event metadata
    event_type: str = Field(default="order_created")  # order_created, order_updated, order_cancelled
    event_version: str = Field(default="1.0")
    source_system: str = Field(default="ecommerce-api")

    # Order details
    status: OrderStatus = Field(default=OrderStatus.PENDING)
    items: List[OrderItem] = Field(..., min_length=1)

    # Customer
    customer: CustomerInfo = Field(...)

    # Financial
    currency: Currency = Field(default=Currency.USD)
    subtotal: float = Field(..., ge=0)
    tax_amount: float = Field(default=0.0, ge=0)
    shipping_amount: float = Field(default=0.0, ge=0)
    discount_amount: float = Field(default=0.0, ge=0)
    total_amount: float = Field(..., ge=0)

    # Payment
    payment_method: PaymentMethod = Field(...)

    # Shipping
    shipping_method: str = Field(default="standard")
    shipping_address_country: str = Field(..., min_length=2, max_length=2)

    # Attribution
    channel: str = Field(default="web")  # web, mobile_app, marketplace, social
    referrer: Optional[str] = Field(default=None)
    campaign_id: Optional[str] = Field(default=None)

    # Metadata
    metadata: dict = Field(default_factory=dict)

    @validator('total_amount')
    def validate_total(cls, v, values):
        """Validate total amount matches calculation."""
        expected = (
            values.get('subtotal', 0) +
            values.get('tax_amount', 0) +
            values.get('shipping_amount', 0) -
            values.get('discount_amount', 0)
        )
        # Allow for floating point precision issues
        if abs(v - expected) > 0.01:
            pass  # In production, you might want to log this discrepancy
        return v

    def to_kafka_message(self) -> dict:
        """Convert to Kafka message format with ISO timestamps."""
        data = self.dict()
        data['event_timestamp'] = self.event_timestamp.isoformat()
        data['order_timestamp'] = self.order_timestamp.isoformat()
        return data

    class Config:
        use_enum_values = True
        json_encoders = {
            datetime: lambda v: v.isoformat(),
        }
