"""
Real-time metrics aggregation logic.
Provides utilities for computing various business metrics from order streams.
"""
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum
from typing import Dict, List, Optional, Tuple
from collections import defaultdict
import threading
import time

import redis
from prometheus_client import Counter, Gauge, Histogram, Summary

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Prometheus metrics
AGGREGATION_LATENCY = Histogram(
    'aggregation_latency_seconds',
    'Time to compute aggregations',
    ['aggregation_type'],
    buckets=[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0]
)
AGGREGATION_ERRORS = Counter(
    'aggregation_errors_total',
    'Total aggregation errors',
    ['error_type']
)
CURRENT_WINDOW_ORDERS = Gauge(
    'current_window_orders',
    'Orders in current aggregation window',
    ['window_type', 'dimension']
)


class AggregationWindow(Enum):
    """Supported aggregation window sizes."""
    SECOND = "1_second"
    MINUTE = "1_minute"
    FIVE_MINUTES = "5_minutes"
    FIFTEEN_MINUTES = "15_minutes"
    HOUR = "1_hour"
    DAY = "1_day"

    @property
    def seconds(self) -> int:
        """Get window duration in seconds."""
        mapping = {
            "1_second": 1,
            "1_minute": 60,
            "5_minutes": 300,
            "15_minutes": 900,
            "1_hour": 3600,
            "1_day": 86400
        }
        return mapping[self.value]


@dataclass
class WindowMetrics:
    """Metrics for a single aggregation window."""
    window_start: datetime
    window_end: datetime
    order_count: int = 0
    total_revenue: float = 0.0
    total_items: int = 0
    unique_customers: set = field(default_factory=set)
    new_customers: int = 0
    total_discount: float = 0.0
    orders_by_channel: Dict[str, int] = field(default_factory=lambda: defaultdict(int))
    orders_by_region: Dict[str, int] = field(default_factory=lambda: defaultdict(int))
    orders_by_payment: Dict[str, int] = field(default_factory=lambda: defaultdict(int))
    revenue_by_category: Dict[str, float] = field(default_factory=lambda: defaultdict(float))
    order_values: List[float] = field(default_factory=list)

    @property
    def avg_order_value(self) -> float:
        """Calculate average order value."""
        return self.total_revenue / self.order_count if self.order_count > 0 else 0.0

    @property
    def unique_customer_count(self) -> int:
        """Get unique customer count."""
        return len(self.unique_customers)

    @property
    def conversion_rate(self) -> float:
        """Estimate conversion rate (placeholder - would need session data)."""
        return 0.0

    def to_dict(self) -> dict:
        """Convert to dictionary for serialization."""
        return {
            "window_start": self.window_start.isoformat(),
            "window_end": self.window_end.isoformat(),
            "order_count": self.order_count,
            "total_revenue": round(self.total_revenue, 2),
            "avg_order_value": round(self.avg_order_value, 2),
            "total_items": self.total_items,
            "unique_customers": self.unique_customer_count,
            "new_customers": self.new_customers,
            "total_discount": round(self.total_discount, 2),
            "orders_by_channel": dict(self.orders_by_channel),
            "orders_by_region": dict(self.orders_by_region),
            "orders_by_payment": dict(self.orders_by_payment),
            "revenue_by_category": {k: round(v, 2) for k, v in self.revenue_by_category.items()},
            "p50_order_value": round(self._percentile(50), 2) if self.order_values else 0,
            "p95_order_value": round(self._percentile(95), 2) if self.order_values else 0,
            "p99_order_value": round(self._percentile(99), 2) if self.order_values else 0
        }

    def _percentile(self, p: int) -> float:
        """Calculate percentile of order values."""
        if not self.order_values:
            return 0.0
        sorted_values = sorted(self.order_values)
        index = int(len(sorted_values) * p / 100)
        return sorted_values[min(index, len(sorted_values) - 1)]


class MetricsAggregator:
    """
    Real-time metrics aggregator with multiple window sizes.
    Maintains rolling windows and publishes to Redis.
    """

    def __init__(
        self,
        redis_host: str = "localhost",
        redis_port: int = 6379,
        windows: List[AggregationWindow] = None,
        max_windows_per_type: int = 60
    ):
        """
        Initialize the aggregator.

        Args:
            redis_host: Redis host
            redis_port: Redis port
            windows: List of window types to maintain
            max_windows_per_type: Maximum windows to keep per type
        """
        self.redis = redis.Redis(host=redis_host, port=redis_port, decode_responses=True)
        self.windows = windows or [
            AggregationWindow.MINUTE,
            AggregationWindow.FIVE_MINUTES,
            AggregationWindow.HOUR
        ]
        self.max_windows = max_windows_per_type

        # In-memory window storage
        self._windows: Dict[AggregationWindow, List[WindowMetrics]] = {
            w: [] for w in self.windows
        }
        self._current_windows: Dict[AggregationWindow, WindowMetrics] = {}
        self._lock = threading.Lock()

        # Initialize current windows
        self._initialize_windows()

        # Start background cleanup thread
        self._cleanup_thread = threading.Thread(target=self._cleanup_loop, daemon=True)
        self._cleanup_thread.start()

        logger.info(f"MetricsAggregator initialized with windows: {[w.value for w in self.windows]}")

    def _initialize_windows(self):
        """Initialize current windows for all window types."""
        now = datetime.utcnow()
        for window_type in self.windows:
            window_seconds = window_type.seconds
            # Align to window boundary
            window_start = now.replace(
                second=0, microsecond=0
            ) if window_seconds >= 60 else now.replace(microsecond=0)

            self._current_windows[window_type] = WindowMetrics(
                window_start=window_start,
                window_end=window_start + timedelta(seconds=window_seconds)
            )

    def _get_window_for_timestamp(self, timestamp: datetime, window_type: AggregationWindow) -> Tuple[datetime, datetime]:
        """Calculate window boundaries for a timestamp."""
        window_seconds = window_type.seconds

        if window_seconds >= 86400:  # Daily
            start = timestamp.replace(hour=0, minute=0, second=0, microsecond=0)
        elif window_seconds >= 3600:  # Hourly
            start = timestamp.replace(minute=0, second=0, microsecond=0)
        elif window_seconds >= 60:  # Minute-based
            minutes = (timestamp.minute // (window_seconds // 60)) * (window_seconds // 60)
            start = timestamp.replace(minute=minutes, second=0, microsecond=0)
        else:  # Second-based
            seconds = (timestamp.second // window_seconds) * window_seconds
            start = timestamp.replace(second=seconds, microsecond=0)

        end = start + timedelta(seconds=window_seconds)
        return start, end

    def process_order(self, order: dict):
        """
        Process a single order event and update all windows.

        Args:
            order: Order event dictionary
        """
        start_time = time.time()

        try:
            with self._lock:
                order_timestamp = datetime.fromisoformat(order.get('order_timestamp', datetime.utcnow().isoformat()))
                total_amount = float(order.get('total_amount', 0))
                customer = order.get('customer', {})
                items = order.get('items', [])

                for window_type in self.windows:
                    current = self._current_windows[window_type]

                    # Check if we need to rotate windows
                    if order_timestamp >= current.window_end:
                        self._rotate_window(window_type, order_timestamp)
                        current = self._current_windows[window_type]

                    # Update metrics
                    current.order_count += 1
                    current.total_revenue += total_amount
                    current.order_values.append(total_amount)
                    current.total_items += sum(item.get('quantity', 0) for item in items)
                    current.unique_customers.add(customer.get('customer_id', ''))
                    current.total_discount += float(order.get('discount_amount', 0))

                    if customer.get('is_new_customer', False):
                        current.new_customers += 1

                    # Dimensional breakdowns
                    channel = order.get('channel', 'unknown')
                    current.orders_by_channel[channel] += 1

                    region = customer.get('region', 'unknown')
                    current.orders_by_region[region] += 1

                    payment = order.get('payment_method', 'unknown')
                    current.orders_by_payment[payment] += 1

                    # Revenue by category
                    for item in items:
                        category = item.get('category', 'unknown')
                        item_revenue = (
                            item.get('quantity', 0) *
                            item.get('unit_price', 0) *
                            (1 - item.get('discount_percent', 0) / 100)
                        )
                        current.revenue_by_category[category] += item_revenue

                    # Update Prometheus gauge
                    CURRENT_WINDOW_ORDERS.labels(
                        window_type=window_type.value,
                        dimension="total"
                    ).set(current.order_count)

            # Record latency
            AGGREGATION_LATENCY.labels(aggregation_type="process_order").observe(time.time() - start_time)

        except Exception as e:
            logger.error(f"Error processing order: {e}")
            AGGREGATION_ERRORS.labels(error_type=type(e).__name__).inc()

    def _rotate_window(self, window_type: AggregationWindow, current_time: datetime):
        """Rotate to a new window and archive the old one."""
        old_window = self._current_windows[window_type]

        # Archive completed window
        if old_window.order_count > 0:
            self._windows[window_type].append(old_window)
            self._publish_to_redis(window_type, old_window)

        # Trim old windows
        if len(self._windows[window_type]) > self.max_windows:
            self._windows[window_type] = self._windows[window_type][-self.max_windows:]

        # Create new window
        window_start, window_end = self._get_window_for_timestamp(current_time, window_type)
        self._current_windows[window_type] = WindowMetrics(
            window_start=window_start,
            window_end=window_end
        )

        logger.debug(f"Rotated {window_type.value} window: {window_start} -> {window_end}")

    def _publish_to_redis(self, window_type: AggregationWindow, metrics: WindowMetrics):
        """Publish completed window metrics to Redis."""
        try:
            pipe = self.redis.pipeline()

            # Key prefix for this window type
            prefix = f"aggregations:{window_type.value}"

            # Store latest metrics as hash
            metrics_dict = metrics.to_dict()
            pipe.hset(f"{prefix}:latest", mapping={
                k: str(v) if not isinstance(v, (dict, list)) else str(v)
                for k, v in metrics_dict.items()
            })

            # Add to time series (sorted set)
            ts_score = metrics.window_start.timestamp()
            pipe.zadd(
                f"{prefix}:history",
                {f"{ts_score}": ts_score}
            )

            # Store full metrics data
            import json
            pipe.set(
                f"{prefix}:window:{int(ts_score)}",
                json.dumps(metrics_dict),
                ex=86400 * 7  # 7 day retention
            )

            # Update real-time counters
            pipe.set(f"{prefix}:last_order_count", metrics.order_count)
            pipe.set(f"{prefix}:last_revenue", f"{metrics.total_revenue:.2f}")
            pipe.set(f"{prefix}:last_avg_value", f"{metrics.avg_order_value:.2f}")
            pipe.set(f"{prefix}:updated_at", datetime.utcnow().isoformat())

            pipe.execute()

            logger.debug(f"Published {window_type.value} metrics to Redis")

        except Exception as e:
            logger.error(f"Error publishing to Redis: {e}")
            AGGREGATION_ERRORS.labels(error_type="redis_publish").inc()

    def get_current_metrics(self, window_type: AggregationWindow = AggregationWindow.MINUTE) -> dict:
        """Get current (in-progress) window metrics."""
        with self._lock:
            current = self._current_windows.get(window_type)
            if current:
                return current.to_dict()
            return {}

    def get_historical_metrics(
        self,
        window_type: AggregationWindow = AggregationWindow.MINUTE,
        num_windows: int = 10
    ) -> List[dict]:
        """Get historical completed window metrics."""
        with self._lock:
            windows = self._windows.get(window_type, [])
            return [w.to_dict() for w in windows[-num_windows:]]

    def get_summary_stats(self, window_type: AggregationWindow = AggregationWindow.HOUR) -> dict:
        """Get summary statistics across recent windows."""
        with self._lock:
            windows = self._windows.get(window_type, [])

            if not windows:
                return {}

            total_orders = sum(w.order_count for w in windows)
            total_revenue = sum(w.total_revenue for w in windows)
            all_values = [v for w in windows for v in w.order_values]

            return {
                "window_type": window_type.value,
                "num_windows": len(windows),
                "total_orders": total_orders,
                "total_revenue": round(total_revenue, 2),
                "avg_orders_per_window": round(total_orders / len(windows), 2),
                "avg_revenue_per_window": round(total_revenue / len(windows), 2),
                "overall_avg_order_value": round(total_revenue / total_orders, 2) if total_orders else 0,
                "min_order_value": round(min(all_values), 2) if all_values else 0,
                "max_order_value": round(max(all_values), 2) if all_values else 0
            }

    def _cleanup_loop(self):
        """Background thread to cleanup old data and publish pending metrics."""
        while True:
            try:
                time.sleep(60)  # Run every minute

                with self._lock:
                    now = datetime.utcnow()

                    # Force rotate any stale windows
                    for window_type in self.windows:
                        current = self._current_windows[window_type]
                        if now >= current.window_end:
                            self._rotate_window(window_type, now)

                    # Cleanup Redis old data
                    self._cleanup_redis_data()

            except Exception as e:
                logger.error(f"Error in cleanup loop: {e}")

    def _cleanup_redis_data(self):
        """Remove old Redis data beyond retention period."""
        try:
            cutoff = (datetime.utcnow() - timedelta(days=7)).timestamp()

            for window_type in self.windows:
                prefix = f"aggregations:{window_type.value}"

                # Remove old history entries
                self.redis.zremrangebyscore(f"{prefix}:history", 0, cutoff)

        except Exception as e:
            logger.error(f"Error cleaning up Redis: {e}")
