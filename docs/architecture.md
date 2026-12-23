# Architecture Documentation

## System Overview

This document describes the architecture of the Real-time E-commerce Analytics Pipeline, a learning project that processes order events as a stream.

## Architecture Diagram

```mermaid
flowchart LR
    A[Order generator] --> B[Kafka]
    B --> C[Spark Structured Streaming]
    C --> D[(Delta Lake)]
    C --> E[(Redis)]
    E --> F[FastAPI]
```

The sections below also describe a larger production design (several brokers, AWS, monitoring) that has not been built.

## Component Details

### 1. Event Producers

**Order Producer** (`src/producers/order_producer.py`)
- Generates realistic e-commerce order events
- Configurable throughput (default: 100 orders/sec)
- Uses the idempotent Kafka producer
- Exposes Prometheus metrics on port 8000

**Data Model** (`src/producers/models.py`)
- Pydantic models for type-safe event schemas
- Supports order lifecycle events (created, updated, cancelled)
- Rich customer and item metadata

### 2. Apache Kafka

**Configuration:**
- 3 brokers for high availability (production)
- 12 partitions per topic for parallelism
- Replication factor of 3
- Snappy compression for efficiency
- 7-day retention

**Topics:**
- `orders` - Main order events
- `orders-dlq` - Dead letter queue for failed processing

### 3. Stream Processing

**Spark Structured Streaming** (`src/consumers/order_consumer.py`)
- Reads from Kafka with checkpointed offsets
- Uses Delta Lake checkpointing for fault tolerance
- Processes multiple output streams:
  - Raw order storage (append)
  - Order items (exploded, partitioned by category)
  - Minute aggregations (windowed)
  - Hourly aggregations (windowed)

**Processing Flow:**
```
Kafka Source
    │
    ▼
Parse JSON (Schema Validation)
    │
    ├──► Raw Orders (Delta Lake)
    │
    ├──► Exploded Items (Delta Lake)
    │
    ├──► Minute Aggregations ──► Delta Lake + Redis
    │
    └──► Hourly Aggregations ──► Delta Lake + Redis
```

### 4. Data Storage

**Delta Lake** (S3/MinIO)
- ACID transactions
- Time travel (7-day history)
- Schema evolution support
- Optimized writes with auto-compaction

**Tables:**
| Table | Partitioning | Purpose |
|-------|--------------|---------|
| raw_orders | partition_date | Complete order records |
| order_items | partition_date, category | Item-level analysis |
| aggregations | granularity | Pre-computed metrics |

**Redis**
- Real-time metrics cache
- Sub-millisecond latency
- 24-hour retention for time series
- LRU eviction policy

### 5. API Layer

**FastAPI** (`src/api/main.py`)
- REST API for metrics access
- Endpoints:
  - `/health` - Health check
  - `/api/v1/stats/global` - Global statistics
  - `/api/v1/metrics/summary` - Aggregated metrics
  - `/api/v1/metrics/timeseries` - Time series data
  - `/api/v1/breakdown/{dimension}` - Dimensional analysis
- Built-in Prometheus metrics
- CORS support for dashboard integration

### 6. Monitoring & Alerting

**Prometheus**
- Scrapes metrics from all components
- 15-day retention
- Custom recording rules for efficiency

**Grafana**
- Pre-built dashboards for:
  - Pipeline overview
  - Business metrics
  - Infrastructure health
- Redis datasource for real-time data

**Alert Rules:**
- Kafka consumer lag
- Processing delays
- Error rates
- Resource utilization

## Data Flow

### Order Event Lifecycle

```
1. Order Created
   └─► Kafka (orders topic)
       └─► Spark Consumer
           ├─► raw_orders (Delta Lake)
           ├─► order_items (Delta Lake)
           ├─► aggregations (Delta Lake)
           └─► Redis (real-time cache)
               └─► FastAPI
                   └─► Dashboard
```

### Aggregation Windows

| Window | Watermark | Use Case |
|--------|-----------|----------|
| 1 minute | 2 minutes | Real-time dashboard |
| 5 minutes | 5 minutes | Short-term trends |
| 1 hour | 2 hours | Hourly reports |
| 1 day | 4 hours | Daily summaries |

## Delivery Semantics

See [Delivery Semantics](../README.md#delivery-semantics) in the README.

## Scalability

### Horizontal Scaling

| Component | Scaling Strategy |
|-----------|------------------|
| Kafka | Add brokers, rebalance partitions |
| Spark | Add executors, increase parallelism |
| Redis | Redis Cluster or read replicas |
| API | Kubernetes HPA on CPU/memory |

## Failure Handling

### Component Failures

| Component | Impact | Recovery |
|-----------|--------|----------|
| Kafka broker | Minimal (replication) | Automatic |
| Spark executor | Job restart | Automatic checkpoint recovery |
| Redis | Dashboard degraded | Fallback to Delta Lake |
| API | Service unavailable | Load balancer failover |

### Data Quality

- Schema validation at ingestion
- Dead letter queue for malformed events
- Monitoring for data freshness
- Automated alerts for anomalies

## Security

### Network Security
- VPC isolation
- Security groups per component
- TLS for inter-service communication

### Data Security
- Encryption at rest (S3, Redis)
- Encryption in transit (TLS 1.3)
- IAM roles for AWS access
- Secrets management (AWS Secrets Manager)

### Access Control
- API authentication (optional)
- Grafana RBAC
- Kafka ACLs (optional)
