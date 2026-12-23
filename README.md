# Real-time E-commerce Analytics Pipeline

[![CI](https://github.com/Owen-Richards/realtime-data-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/Owen-Richards/realtime-data-pipeline/actions/workflows/ci.yml)

A streaming pipeline design for e-commerce orders: a Kafka producer, a Spark Structured Streaming job that writes to Delta Lake and Redis, and a FastAPI service that reads the aggregates.

## Status

This is a learning project and is not finished.

| Part | State |
|------|-------|
| Producer, Kafka, Spark job, Delta Lake, Redis, API | Tested end to end in CI, including a restart |
| Quick Start below | Run in CI on every change |
| Event models, aggregations, API | 34 unit tests |
| Prometheus, Grafana, and runbook files | Written for a larger setup and never used |
| Terraform for AWS | Written, never applied |

## Architecture

```mermaid
flowchart LR
    A[Order generator] --> B[Kafka]
    B --> C[Spark Structured Streaming]
    C --> D[(Delta Lake)]
    C --> E[(Redis)]
    E --> F[FastAPI]
```

## Features

- **Ingestion**: idempotent Kafka producer with a synthetic order generator
- **Aggregation**: one-minute windows by region and one-hour windows by sales channel
- **Storage**: Delta Lake for history, Redis for the latest aggregates
- **Metrics**: the producer and API expose Prometheus metrics

## Data Flow

```
Order Event → Kafka Producer → Kafka Topic → Spark Streaming
                                                    ↓
                              ┌─────────────────────┼─────────────────────┐
                              ↓                     ↓                     ↓
                         Raw Storage          Aggregations          Real-time
                        (Delta Lake)          (Delta Lake)          (Redis)
                              ↓                     ↓                     ↓
                         Analytics              Reports              Dashboard
```

### Order Event Schema

```json
{
  "event_id": "uuid",
  "order_id": "ORD-123456",
  "event_timestamp": "2024-01-15T10:30:00Z",
  "order_timestamp": "2024-01-15T10:29:55Z",
  "event_type": "order_created",
  "status": "pending",
  "customer": {
    "customer_id": "CUST-789",
    "email": "customer@example.com",
    "segment": "premium",
    "region": "North America",
    "country_code": "US",
    "is_new_customer": false
  },
  "items": [
    {
      "product_id": "PROD-001",
      "product_name": "Wireless Earbuds",
      "category": "Electronics",
      "quantity": 2,
      "unit_price": 149.99,
      "discount_percent": 10
    }
  ],
  "total_amount": 269.98,
  "payment_method": "credit_card",
  "channel": "web"
}
```

## Quick Start

You need Docker with Compose and about 4 GB of free memory.

```bash
git clone https://github.com/Owen-Richards/realtime-data-pipeline.git
cd realtime-data-pipeline
docker compose -f infrastructure/docker/docker-compose.yml up -d --build
```

This starts Kafka, Redis, a producer sending 20 orders per second, the Spark job, and the API. The first results arrive within a minute or two of the build finishing.

### Query the API

```bash
# Health check
curl http://localhost:8085/health

# Global statistics
curl http://localhost:8085/api/v1/stats/global

# Metrics summary
curl "http://localhost:8085/api/v1/metrics/summary?granularity=1_minute&dimension_type=region&dimension_value=North%20America"

# Time series
curl "http://localhost:8085/api/v1/metrics/timeseries?metric=order_count&granularity=1_minute&limit=60"
```

## Project Structure

```
├── src/
│   ├── producers/          # Kafka producers
│   │   ├── models.py       # Pydantic data models
│   │   └── order_producer.py
│   ├── consumers/          # Spark streaming jobs
│   │   └── order_consumer.py
│   ├── aggregations/       # Real-time aggregation logic
│   │   └── metrics.py
│   └── api/                # FastAPI application
│       └── main.py
├── infrastructure/
│   ├── docker/             # Docker Compose setup
│   │   ├── docker-compose.yml
│   │   ├── Dockerfile.api
│   │   ├── Dockerfile.producer
│   │   └── Dockerfile.consumer
│   └── terraform/          # AWS infrastructure
│       ├── main.tf
│       ├── variables.tf
│       └── outputs.tf
├── monitoring/
│   ├── grafana/            # Dashboard definitions
│   └── prometheus/         # Alert rules
├── tests/
│   ├── unit/
│   └── integration/
└── docs/
    ├── architecture.md
    └── runbook.md
```

## Delivery Semantics

Each order in Kafka is counted once in the aggregates, even when Spark retries a batch or the job restarts.

- **Raw orders and items** go through Delta's streaming sink, which skips a batch it has already committed.
- **Aggregates** are merged into Delta by window and dimension. Spark re-emits a window's running total each time it changes, so writing it again replaces the old row.
- **Redis** values are set and never incremented. All-time totals are recalculated from Delta after each minute batch, which also repairs them after a Redis outage.

Limits:

- The producer's own retries are deduplicated by Kafka. An order sent twice by a restarted producer is counted twice.
- Orders more than two minutes late are left out of the minute windows, and so out of the all-time totals. The raw table still has them.
- Recalculating the totals reads every minute row. That is fine at this size, but a long-running job would need daily rollups.
- Revenue adds up amounts in different currencies without converting them.

## AWS Deployment

### Example Configuration

```hcl
# terraform.tfvars
environment = "production"

# MSK (Kafka)
msk_instance_type     = "kafka.m5.2xlarge"
msk_broker_count      = 6
msk_ebs_volume_size   = 500  # GB

# EMR (Spark)
emr_master_instance_type = "m5.2xlarge"
emr_core_instance_type   = "m5.2xlarge"
emr_core_instance_count  = 4

# ElastiCache (Redis)
redis_node_type          = "cache.r6g.xlarge"
redis_num_cache_clusters = 3
```

### Deploy to AWS

```bash
cd infrastructure/terraform

# Initialize
terraform init

# Plan
terraform plan -var-file=production.tfvars -out=tfplan

# Apply
terraform apply tfplan

# Get outputs
terraform output application_config
```

## API Reference

### Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/health` | Health check |
| GET | `/metrics` | Prometheus metrics |
| GET | `/api/v1/stats/global` | Global statistics |
| GET | `/api/v1/metrics/realtime` | Real-time metrics |
| GET | `/api/v1/metrics/summary` | Aggregated metrics by dimension |
| GET | `/api/v1/metrics/timeseries` | Time series data |
| GET | `/api/v1/dimensions` | Available dimensions |
| GET | `/api/v1/breakdown/{dimension}` | Breakdown by dimension |

### Example Response

```json
{
  "window_type": "1_minute",
  "window_start": "2024-01-15T10:30:00Z",
  "window_end": "2024-01-15T10:31:00Z",
  "order_count": 156,
  "total_revenue": 15234.56,
  "avg_order_value": 97.66,
  "unique_customers": 142,
  "new_customers": 18,
  "total_items": 312,
  "total_discount": 1523.45
}
```

## Development

### Running Tests

```bash
# Install dev dependencies
pip install -r requirements-dev.txt

# Run unit tests
pytest tests/unit/ -v

# Run the end-to-end Spark tests (requires Docker and Java 17)
pip install -r requirements-spark.txt "testcontainers[redis]"
pytest tests/integration/test_order_consumer.py -v

# Run with coverage
pytest --cov=src --cov-report=html
```

### Code Quality

```bash
# Linting
ruff check src/ tests/

# Formatting
black src/ tests/

# Type checking
mypy src/
```

## Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.
