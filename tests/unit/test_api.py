"""
Unit tests for FastAPI endpoints.
"""
import pytest
from datetime import datetime
from unittest.mock import MagicMock, patch
from fastapi.testclient import TestClient

from src.api.main import create_app, get_redis


@pytest.fixture
def mock_redis():
    """Create a mock Redis client."""
    mock = MagicMock()
    mock.ping.return_value = True
    mock.get.return_value = None
    mock.hgetall.return_value = {}
    mock.keys.return_value = []
    mock.scan_iter.return_value = iter([])
    return mock


@pytest.fixture
def client(mock_redis):
    """Create a test client with mocked Redis."""
    app = create_app()
    app.dependency_overrides[get_redis] = lambda: mock_redis
    return TestClient(app)


class TestHealthEndpoint:
    """Tests for health check endpoint."""

    def test_health_check_healthy(self, client, mock_redis):
        """Test health check when Redis is connected."""
        mock_redis.ping.return_value = True

        response = client.get("/health")

        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "healthy"
        assert data["redis_connected"] is True
        assert "timestamp" in data

    def test_health_check_degraded(self, client, mock_redis):
        """Test health check when Redis is disconnected."""
        mock_redis.ping.side_effect = Exception("Connection refused")

        response = client.get("/health")

        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "degraded"
        assert data["redis_connected"] is False


class TestGlobalStatsEndpoint:
    """Tests for global statistics endpoint."""

    def test_get_global_stats(self, client, mock_redis):
        """Test fetching global stats."""
        mock_redis.get.side_effect = lambda key: {
            "metrics:global:total_orders": "1000",
            "metrics:global:total_revenue": "50000.00",
            "metrics:global:last_update": datetime.utcnow().isoformat()
        }.get(key)

        response = client.get("/api/v1/stats/global")

        assert response.status_code == 200
        data = response.json()
        assert data["total_orders"] == 1000
        assert data["total_revenue"] == 50000.00
        assert data["avg_order_value"] == 50.00

    def test_get_global_stats_empty(self, client, mock_redis):
        """Test fetching global stats when empty."""
        mock_redis.get.return_value = None

        response = client.get("/api/v1/stats/global")

        assert response.status_code == 200
        data = response.json()
        assert data["total_orders"] == 0
        assert data["total_revenue"] == 0


class TestMetricsSummaryEndpoint:
    """Tests for metrics summary endpoint."""

    def test_get_metrics_summary(self, client, mock_redis):
        """Test fetching metrics summary."""
        mock_redis.hgetall.return_value = {
            "window_start": "2024-01-01T00:00:00",
            "window_end": "2024-01-01T00:01:00",
            "order_count": "100",
            "total_revenue": "5000.00",
            "avg_order_value": "50.00",
            "unique_customers": "80",
            "new_customer_count": "10",
            "total_items": "250",
            "total_discount": "500.00"
        }

        response = client.get(
            "/api/v1/metrics/summary",
            params={
                "granularity": "1_minute",
                "dimension_type": "region",
                "dimension_value": "North America"
            }
        )

        assert response.status_code == 200
        data = response.json()
        assert data["order_count"] == 100
        assert data["total_revenue"] == 5000.00
        assert data["unique_customers"] == 80

    def test_get_metrics_summary_not_found(self, client, mock_redis):
        """Test fetching metrics when no data exists."""
        mock_redis.hgetall.return_value = {}

        response = client.get(
            "/api/v1/metrics/summary",
            params={
                "granularity": "1_minute",
                "dimension_type": "region",
                "dimension_value": "Unknown"
            }
        )

        assert response.status_code == 200
        data = response.json()
        assert data["order_count"] == 0


class TestTimeseriesEndpoint:
    """Tests for time series endpoint."""

    def test_get_timeseries(self, client, mock_redis):
        """Test fetching time series data."""
        mock_redis.zrevrange.return_value = [
            ("100:5000.00:50.00", 1704067200.0),
            ("90:4500.00:50.00", 1704067140.0)
        ]

        response = client.get(
            "/api/v1/metrics/timeseries",
            params={
                "metric": "order_count",
                "granularity": "1_minute",
                "dimension_type": "region",
                "dimension_value": "North America",
                "limit": 10
            }
        )

        assert response.status_code == 200
        data = response.json()
        assert data["metric"] == "order_count"
        assert data["granularity"] == "1_minute"
        assert len(data["data"]) == 2


class TestDimensionsEndpoint:
    """Tests for dimensions endpoint."""

    def test_get_dimensions(self, client, mock_redis):
        """Test fetching available dimensions."""
        mock_redis.scan_iter.side_effect = [
            iter(["metrics:1_minute:region:North America:latest", "metrics:1_minute:region:Europe:latest"]),
            iter(["metrics:1_minute:channel:web:latest", "metrics:1_minute:channel:mobile:latest"])
        ]

        response = client.get("/api/v1/dimensions")

        assert response.status_code == 200


class TestBreakdownEndpoint:
    """Tests for breakdown endpoint."""

    def test_get_breakdown(self, client, mock_redis):
        """Test fetching breakdown by dimension."""
        def scan_iter_side_effect(pattern):
            if "region" in pattern:
                return iter([
                    "metrics:1_hour:region:North America:latest",
                    "metrics:1_hour:region:Europe:latest"
                ])
            return iter([])

        mock_redis.scan_iter.side_effect = scan_iter_side_effect
        mock_redis.hgetall.side_effect = [
            {"order_count": "500"},
            {"order_count": "300"}
        ]

        response = client.get(
            "/api/v1/breakdown/region",
            params={"metric": "order_count", "granularity": "1_hour"}
        )

        assert response.status_code == 200
        data = response.json()
        assert data["dimension"] == "region"


class TestPrometheusMetrics:
    """Tests for Prometheus metrics endpoint."""

    def test_prometheus_metrics(self, client):
        """Test Prometheus metrics endpoint."""
        response = client.get("/metrics")

        assert response.status_code == 200
        assert "text/plain" in response.headers["content-type"] or "text/plain" in str(response.headers)
