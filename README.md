# Real-time E-commerce Analytics Pipeline

[![CI](https://github.com/Owen-Richards/realtime-data-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/Owen-Richards/realtime-data-pipeline/actions/workflows/ci.yml)

A streaming pipeline design for e-commerce orders: a Kafka producer, a Spark Structured Streaming job that writes to Delta Lake and Redis, and a FastAPI service that reads the aggregates.

## Status

This is a learning project and is not finished.

| Part | State |
|------|-------|
| Event models, aggregations, API | Covered by 34 unit tests in CI |
| Kafka producer | Written; integration tests need a local broker and are not run in CI |
| Spark job | Written, not yet verified end to end |
| Terraform for AWS | Written, never applied |

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        A[E-commerce API]
        B[Mobile Apps]
        C[Marketplaces]
    end

    subgraph Ingestion
        D[Kafka Producers]
        E[Schema Registry]
    end

    subgraph Streaming
        F[Apache Kafka]
        G[Spark Structured Streaming]
    end

    subgraph Storage
        H[(Delta Lake)]
        I[(Redis)]
    end

    subgraph Serving
        J[FastAPI]
        K[Grafana]
    end

    A --> D
    B --> D
    C --> D
    D --> E
    D --> F
    F --> G
    G --> H
    G --> I
    H --> J
    I --> J
    I --> K
```

## Features

- **Ingestion**: idempotent Kafka producer with a synthetic order generator
- **Aggregation**: one-minute and hourly windows by region, channel, and payment method
- **Storage**: Delta Lake for history, Redis for the latest aggregates
- **Monitoring**: Prometheus metrics, alert rules, and a Grafana dashboard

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

### Prerequisites

- Docker Desktop 4.0+
- Docker Compose 2.0+
- Python 3.11+ (for local development)
- 16GB RAM recommended

### Local Development

```bash
# Clone the repository
git clone https://github.com/Owen-Richards/realtime-data-pipeline.git
cd realtime-data-pipeline

# Start all services
docker-compose -f infrastructure/docker/docker-compose.yml up -d

# Wait for services to be healthy (about 2 minutes)
docker-compose -f infrastructure/docker/docker-compose.yml ps

# Access services
# - Kafka UI:        http://localhost:8080
# - Spark Master:    http://localhost:8082
# - Redis Commander: http://localhost:8083
# - API:             http://localhost:8085
# - Grafana:         http://localhost:3000 (admin/admin)
# - Prometheus:      http://localhost:9090
```

### Run the Producer

```bash
# Install dependencies
pip install -r requirements.txt

# Run producer (100 orders/sec)
python -m src.producers.order_producer \
  --bootstrap-servers localhost:9092 \
  --topic orders \
  --rate 100
```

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

Processing is **at least once** overall. The producer is idempotent and the Spark queries use checkpoints, but aggregate batches are appended to Delta and incremented in Redis without checking the batch ID. A retried batch can therefore be counted twice. Making those writes idempotent is the main open task.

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

## Monitoring

The Grafana dashboard is defined in `monitoring/grafana/dashboards/pipeline-overview.json`.

### Critical Alerts

- `KafkaConsumerLagCritical`: Lag > 100,000 messages
- `SparkStreamingBatchDelayed`: Batch delay > 60 seconds
- `RedisMemoryCritical`: Memory usage > 95%
- `NoOrdersReceived`: No orders in 10 minutes

## Development

### Running Tests

```bash
# Install dev dependencies
pip install -r requirements-dev.txt

# Run unit tests
pytest tests/unit/ -v

# Run integration tests (requires running services)
pytest tests/integration/ -v -m integration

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
