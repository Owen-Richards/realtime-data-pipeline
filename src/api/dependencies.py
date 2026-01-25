"""
FastAPI dependencies for the metrics API.
"""
import os
from typing import Generator

import redis
from functools import lru_cache


class Settings:
    """Application settings loaded from environment."""

    def __init__(self):
        self.redis_host: str = os.getenv("REDIS_HOST", "localhost")
        self.redis_port: int = int(os.getenv("REDIS_PORT", 6379))
        self.redis_db: int = int(os.getenv("REDIS_DB", 0))
        self.redis_password: str = os.getenv("REDIS_PASSWORD", "")

        self.api_title: str = "E-commerce Metrics API"
        self.api_version: str = "1.0.0"
        self.debug: bool = os.getenv("DEBUG", "false").lower() == "true"

        self.cors_origins: list = os.getenv("CORS_ORIGINS", "*").split(",")

        # Rate limiting
        self.rate_limit_per_minute: int = int(os.getenv("RATE_LIMIT", 1000))

        # Cache settings
        self.cache_ttl_seconds: int = int(os.getenv("CACHE_TTL", 5))


@lru_cache()
def get_settings() -> Settings:
    """Get cached settings instance."""
    return Settings()


class RedisPool:
    """Redis connection pool manager."""

    _instance = None
    _pool = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
            cls._pool = None
        return cls._instance

    def get_pool(self) -> redis.ConnectionPool:
        """Get or create Redis connection pool."""
        if self._pool is None:
            settings = get_settings()
            self._pool = redis.ConnectionPool(
                host=settings.redis_host,
                port=settings.redis_port,
                db=settings.redis_db,
                password=settings.redis_password if settings.redis_password else None,
                decode_responses=True,
                max_connections=100,
                socket_timeout=5.0,
                socket_connect_timeout=5.0,
                retry_on_timeout=True
            )
        return self._pool

    def get_client(self) -> redis.Redis:
        """Get a Redis client from the pool."""
        return redis.Redis(connection_pool=self.get_pool())


def get_redis_client() -> Generator[redis.Redis, None, None]:
    """Dependency that provides a Redis client."""
    pool = RedisPool()
    client = pool.get_client()
    try:
        yield client
    finally:
        # Connection is returned to pool automatically
        pass


def get_redis_pipeline(client: redis.Redis = None) -> redis.client.Pipeline:
    """Get a Redis pipeline for batch operations."""
    if client is None:
        client = RedisPool().get_client()
    return client.pipeline()
