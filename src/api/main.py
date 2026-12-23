"""
FastAPI application for serving real-time e-commerce metrics.
Provides REST API for dashboard and external integrations.
"""
import logging
import os
from datetime import datetime, timezone
from typing import Dict, List, Optional
from contextlib import asynccontextmanager

import redis
from fastapi import FastAPI, HTTPException, Query, Depends
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
from starlette.responses import Response

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Prometheus metrics
API_REQUESTS = Counter(
    'api_requests_total',
    'Total API requests',
    ['endpoint', 'method', 'status']
)
API_LATENCY = Histogram(
    'api_request_latency_seconds',
    'API request latency',
    ['endpoint'],
    buckets=[0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5]
)


# Pydantic models for API responses
class HealthResponse(BaseModel):
    status: str
    timestamp: datetime
    redis_connected: bool
    version: str = "1.0.0"


class MetricsSummary(BaseModel):
    window_type: str
    window_start: Optional[str] = None
    window_end: Optional[str] = None
    order_count: int = 0
    total_revenue: float = 0.0
    avg_order_value: float = 0.0
    unique_customers: int = 0
    new_customers: int = 0
    total_items: int = 0
    total_discount: float = 0.0


class DimensionBreakdown(BaseModel):
    dimension: str
    values: Dict[str, float]


class RealtimeMetrics(BaseModel):
    timestamp: datetime
    orders_per_minute: float
    revenue_per_minute: float
    active_regions: List[str]
    top_channels: Dict[str, int]


class TimeSeriesPoint(BaseModel):
    timestamp: datetime
    value: float


class TimeSeriesResponse(BaseModel):
    metric: str
    granularity: str
    data: List[TimeSeriesPoint]


class GlobalStats(BaseModel):
    total_orders: int
    total_revenue: float
    avg_order_value: float
    last_update: Optional[datetime] = None


# Redis connection pool
class RedisConnection:
    """Redis connection manager."""

    _pool: Optional[redis.ConnectionPool] = None

    @classmethod
    def get_pool(cls) -> redis.ConnectionPool:
        if cls._pool is None:
            redis_host = os.getenv("REDIS_HOST", "localhost")
            redis_port = int(os.getenv("REDIS_PORT", 6379))
            cls._pool = redis.ConnectionPool(
                host=redis_host,
                port=redis_port,
                decode_responses=True,
                max_connections=50
            )
        return cls._pool

    @classmethod
    def get_client(cls) -> redis.Redis:
        return redis.Redis(connection_pool=cls.get_pool())


def get_redis() -> redis.Redis:
    """Dependency for Redis client."""
    return RedisConnection.get_client()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan handler."""
    logger.info("Starting Metrics API...")
    # Test Redis connection
    try:
        r = RedisConnection.get_client()
        r.ping()
        logger.info("Redis connection established")
    except Exception as e:
        logger.error(f"Redis connection failed: {e}")

    yield

    logger.info("Shutting down Metrics API...")


def create_app() -> FastAPI:
    """Create and configure the FastAPI application."""

    app = FastAPI(
        title="E-commerce Real-time Metrics API",
        description="Real-time analytics API for e-commerce order data",
        version="1.0.0",
        docs_url="/docs",
        redoc_url="/redoc",
        lifespan=lifespan
    )

    # CORS middleware
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],  # Configure appropriately for production
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    # Register routes
    register_routes(app)

    return app


def register_routes(app: FastAPI):
    """Register all API routes."""

    @app.get("/health", response_model=HealthResponse, tags=["Health"])
    async def health_check(r: redis.Redis = Depends(get_redis)):
        """Health check endpoint."""
        redis_connected = False
        try:
            r.ping()
            redis_connected = True
        except:
            pass

        return HealthResponse(
            status="healthy" if redis_connected else "degraded",
            timestamp=datetime.utcnow(),
            redis_connected=redis_connected
        )

    @app.get("/metrics", tags=["Monitoring"])
    async def prometheus_metrics():
        """Prometheus metrics endpoint."""
        return Response(
            content=generate_latest(),
            media_type=CONTENT_TYPE_LATEST
        )

    @app.get("/api/v1/stats/global", response_model=GlobalStats, tags=["Statistics"])
    async def get_global_stats(r: redis.Redis = Depends(get_redis)):
        """Get global statistics (all-time totals)."""
        try:
            total_orders = int(r.get("metrics:global:total_orders") or 0)
            total_revenue = float(r.get("metrics:global:total_revenue") or 0)
            last_update_str = r.get("metrics:global:last_update")
            last_update = datetime.fromisoformat(last_update_str) if last_update_str else None

            return GlobalStats(
                total_orders=total_orders,
                total_revenue=round(total_revenue, 2),
                avg_order_value=round(total_revenue / total_orders, 2) if total_orders > 0 else 0,
                last_update=last_update
            )
        except Exception as e:
            logger.error(f"Error fetching global stats: {e}")
            raise HTTPException(status_code=500, detail=str(e))

    @app.get("/api/v1/metrics/realtime", response_model=RealtimeMetrics, tags=["Metrics"])
    async def get_realtime_metrics(r: redis.Redis = Depends(get_redis)):
        """Get real-time metrics (last minute)."""
        try:
            # Add up the regions that have orders in the most recent minute
            regions = {
                key.split(":")[3]: r.hgetall(key)
                for key in r.scan_iter("metrics:1_minute:region:*:latest")
            }
            newest = max((d.get("window_start", "") for d in regions.values()), default="")
            current = {name: d for name, d in regions.items() if d.get("window_start", "") == newest}

            # Channels are only aggregated by the hour
            channels = {}
            for channel in ["web", "mobile_app", "marketplace", "social"]:
                data = r.hgetall(f"metrics:1_hour:channel:{channel}:latest")
                if data:
                    channels[channel] = int(data.get("order_count", 0))

            return RealtimeMetrics(
                timestamp=datetime.utcnow(),
                orders_per_minute=sum(float(d.get("order_count", 0)) for d in current.values()),
                revenue_per_minute=sum(float(d.get("total_revenue", 0)) for d in current.values()),
                active_regions=sorted(current),
                top_channels=channels
            )
        except Exception as e:
            logger.error(f"Error fetching realtime metrics: {e}")
            raise HTTPException(status_code=500, detail=str(e))

    @app.get("/api/v1/metrics/summary", response_model=MetricsSummary, tags=["Metrics"])
    async def get_metrics_summary(
        granularity: str = Query("1_minute", description="Window granularity"),
        dimension_type: str = Query("region", description="Dimension type"),
        dimension_value: str = Query("North America", description="Dimension value"),
        r: redis.Redis = Depends(get_redis)
    ):
        """Get metrics summary for a specific dimension."""
        try:
            key = f"metrics:{granularity}:{dimension_type}:{dimension_value}:latest"
            data = r.hgetall(key)

            if not data:
                return MetricsSummary(window_type=granularity)

            return MetricsSummary(
                window_type=granularity,
                window_start=data.get("window_start"),
                window_end=data.get("window_end"),
                order_count=int(data.get("order_count", 0)),
                total_revenue=float(data.get("total_revenue", 0)),
                avg_order_value=float(data.get("avg_order_value", 0)),
                unique_customers=int(data.get("unique_customers", 0)),
                new_customers=int(data.get("new_customer_count", 0)),
                total_items=int(data.get("total_items", 0)),
                total_discount=float(data.get("total_discount", 0))
            )
        except Exception as e:
            logger.error(f"Error fetching metrics summary: {e}")
            raise HTTPException(status_code=500, detail=str(e))

    @app.get("/api/v1/metrics/timeseries", response_model=TimeSeriesResponse, tags=["Metrics"])
    async def get_timeseries(
        metric: str = Query("order_count", description="Metric name"),
        granularity: str = Query("1_minute", description="Window granularity"),
        dimension_type: str = Query("region", description="Dimension type"),
        dimension_value: str = Query("North America", description="Dimension value"),
        limit: int = Query(60, ge=1, le=1440, description="Number of data points"),
        r: redis.Redis = Depends(get_redis)
    ):
        """Get time series data for a metric."""
        try:
            ts_key = f"metrics:{granularity}:{dimension_type}:{dimension_value}:timeseries"

            # Get recent entries from sorted set
            entries = r.zrevrange(ts_key, 0, limit - 1, withscores=True)

            data = []
            for entry, score in entries:
                # Parse the stored value (format: count:revenue:avg:window_start)
                parts = entry.split(":")
                value_map = {
                    "order_count": float(parts[0]) if len(parts) > 0 else 0,
                    "total_revenue": float(parts[1]) if len(parts) > 1 else 0,
                    "avg_order_value": float(parts[2]) if len(parts) > 2 else 0
                }
                data.append(TimeSeriesPoint(
                    timestamp=datetime.fromtimestamp(score, tz=timezone.utc),
                    value=value_map.get(metric, 0)
                ))

            # Reverse to chronological order
            data.reverse()

            return TimeSeriesResponse(
                metric=metric,
                granularity=granularity,
                data=data
            )
        except Exception as e:
            logger.error(f"Error fetching timeseries: {e}")
            raise HTTPException(status_code=500, detail=str(e))

    @app.get("/api/v1/dimensions", tags=["Dimensions"])
    async def get_dimensions(r: redis.Redis = Depends(get_redis)):
        """Get available dimensions and their values."""
        try:
            # Scan for dimension keys
            dimensions = {
                "region": [],
                "channel": [],
                "payment_method": []
            }

            # Get unique regions
            for key in r.scan_iter("metrics:*:region:*:latest"):
                parts = key.split(":")
                if len(parts) >= 4:
                    region = parts[3]
                    if region not in dimensions["region"]:
                        dimensions["region"].append(region)

            # Get unique channels
            for key in r.scan_iter("metrics:*:channel:*:latest"):
                parts = key.split(":")
                if len(parts) >= 4:
                    channel = parts[3]
                    if channel not in dimensions["channel"]:
                        dimensions["channel"].append(channel)

            return dimensions
        except Exception as e:
            logger.error(f"Error fetching dimensions: {e}")
            raise HTTPException(status_code=500, detail=str(e))

    @app.get("/api/v1/breakdown/{dimension_type}", response_model=DimensionBreakdown, tags=["Breakdown"])
    async def get_breakdown(
        dimension_type: str,
        metric: str = Query("order_count", description="Metric to aggregate"),
        granularity: str = Query("1_hour", description="Window granularity"),
        r: redis.Redis = Depends(get_redis)
    ):
        """Get breakdown by dimension type."""
        try:
            values = {}

            # Scan for all values of this dimension
            pattern = f"metrics:{granularity}:{dimension_type}:*:latest"
            for key in r.scan_iter(pattern):
                parts = key.split(":")
                if len(parts) >= 4:
                    dim_value = parts[3]
                    data = r.hgetall(key)
                    if data and metric in data:
                        values[dim_value] = float(data[metric])

            return DimensionBreakdown(
                dimension=dimension_type,
                values=values
            )
        except Exception as e:
            logger.error(f"Error fetching breakdown: {e}")
            raise HTTPException(status_code=500, detail=str(e))


# Create the application instance
app = create_app()


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8080,
        reload=True,
        workers=4
    )
