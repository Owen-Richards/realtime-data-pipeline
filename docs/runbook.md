# Operations Runbook

> **Not in use.** This describes a larger deployment that was never run. To run the project, use the Quick Start in the [README](../README.md).

## Table of Contents
1. [Quick Reference](#quick-reference)
2. [Local Development](#local-development)
3. [Production Deployment](#production-deployment)
4. [Monitoring](#monitoring)
5. [Troubleshooting](#troubleshooting)
6. [Maintenance](#maintenance)

---

## Quick Reference

### Key URLs (Local Development)
| Service | URL |
|---------|-----|
| Kafka UI | http://localhost:8080 |
| Spark Master | http://localhost:8082 |
| Redis Commander | http://localhost:8083 |
| API | http://localhost:8085 |
| MinIO Console | http://localhost:9001 |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3000 |

### Default Credentials
| Service | Username | Password |
|---------|----------|----------|
| Grafana | admin | admin |
| MinIO | minioadmin | minioadmin123 |
| PostgreSQL | pipeline | pipeline_secret |

### Key Commands
```bash
# Start all services
docker-compose -f infrastructure/docker/docker-compose.yml up -d

# View logs
docker-compose -f infrastructure/docker/docker-compose.yml logs -f [service]

# Scale producers
docker-compose -f infrastructure/docker/docker-compose.yml up -d --scale producer=3

# Stop all services
docker-compose -f infrastructure/docker/docker-compose.yml down
```

---

## Local Development

### Prerequisites
- Docker Desktop 4.0+
- Docker Compose 2.0+
- Python 3.11+
- 16GB RAM recommended

### Initial Setup

1. **Clone and setup:**
```bash
git clone <repository>
cd realtime-data-pipeline
python -m venv venv
source venv/bin/activate  # or `venv\Scripts\activate` on Windows
pip install -r requirements.txt
pip install -r requirements-dev.txt
```

2. **Start infrastructure:**
```bash
cd infrastructure/docker
docker-compose up -d
```

3. **Wait for services to be healthy:**
```bash
docker-compose ps
# All services should show "healthy" status
```

4. **Create Kafka topic (if not auto-created):**
```bash
docker exec -it kafka-1 kafka-topics \
  --bootstrap-server localhost:9092 \
  --create \
  --topic orders \
  --partitions 12 \
  --replication-factor 2
```

5. **Verify setup:**
```bash
# Check Kafka
curl -s http://localhost:8080/api/clusters | jq

# Check Redis
docker exec -it redis redis-cli ping

# Check API
curl http://localhost:8085/health
```

### Running Components Locally

**Producer:**
```bash
python -m src.producers.order_producer \
  --bootstrap-servers localhost:9092 \
  --topic orders \
  --rate 100
```

**Consumer (requires Spark):**
```bash
# Submit to local Spark cluster
spark-submit \
  --master spark://localhost:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,io.delta:delta-spark_2.12:3.0.0 \
  src/consumers/order_consumer.py
```

**API:**
```bash
uvicorn src.api.main:app --host 0.0.0.0 --port 8080 --reload
```

### Running Tests

```bash
# All tests
pytest

# Unit tests only
pytest tests/unit/ -v

# Integration tests (requires running services)
pytest tests/integration/ -v -m integration

# With coverage
pytest --cov=src --cov-report=html
```

---

## Production Deployment

### AWS Infrastructure

1. **Configure Terraform:**
```bash
cd infrastructure/terraform

# Create terraform.tfvars
cat > terraform.tfvars << EOF
aws_region = "us-east-1"
environment = "production"
msk_instance_type = "kafka.m5.2xlarge"
msk_broker_count = 6
emr_core_instance_count = 4
redis_node_type = "cache.r6g.xlarge"
EOF
```

2. **Initialize and apply:**
```bash
terraform init
terraform plan -out=tfplan
terraform apply tfplan
```

3. **Get connection strings:**
```bash
terraform output application_config
```

### Deploy Application

1. **Build and push images:**
```bash
# Login to ECR
aws ecr get-login-password --region us-east-1 | docker login --username AWS --password-stdin <account>.dkr.ecr.us-east-1.amazonaws.com

# Build and push
docker build -t <account>.dkr.ecr.us-east-1.amazonaws.com/pipeline/api:latest -f infrastructure/docker/Dockerfile.api .
docker push <account>.dkr.ecr.us-east-1.amazonaws.com/pipeline/api:latest
```

2. **Deploy to ECS:**
```bash
aws ecs update-service \
  --cluster production-cluster \
  --service api-service \
  --force-new-deployment
```

3. **Submit Spark job to EMR:**
```bash
aws emr add-steps \
  --cluster-id j-XXXXXXXXXXXX \
  --steps Type=Spark,Name="OrderProcessor",ActionOnFailure=CONTINUE,Args=[--class,OrderStreamProcessor,s3://bucket/jars/consumer.jar]
```

---

## Monitoring

### Key Metrics to Watch

**Business Metrics:**
- Orders per minute/hour
- Revenue per minute/hour
- Average order value
- New customer rate

**System Metrics:**
- Kafka consumer lag
- Processing latency (p95, p99)
- Error rates
- API response times

### Grafana Dashboards

1. **Pipeline Overview** - Real-time business and system metrics
2. **Infrastructure** - CPU, memory, disk across all components
3. **Kafka** - Topic throughput, consumer lag, broker health
4. **Spark** - Job status, executor metrics, batch processing times

### Alert Thresholds

| Alert | Warning | Critical |
|-------|---------|----------|
| Consumer Lag | > 10,000 | > 100,000 |
| Processing Latency | > 30s | > 60s |
| Error Rate | > 1% | > 5% |
| CPU Usage | > 70% | > 90% |
| Memory Usage | > 80% | > 95% |
| Disk Usage | > 70% | > 90% |

### Checking Health

```bash
# API health
curl https://api.example.com/health

# Kafka cluster
kafka-broker-api-versions --bootstrap-server kafka:9092

# Redis
redis-cli -h redis.example.com ping

# Spark
curl http://spark-master:8080/json/
```

---

## Troubleshooting

### Common Issues

#### 1. Consumer Lag Growing
**Symptoms:** Dashboard shows increasing lag, data freshness degrading

**Diagnosis:**
```bash
# Check lag
kafka-consumer-groups --bootstrap-server kafka:9092 --describe --group order-stream-processor
```

**Resolution:**
1. Scale Spark executors: `--num-executors 10`
2. Increase parallelism: `spark.sql.shuffle.partitions=400`
3. Check for data skew in partition keys

#### 2. Processing Failures
**Symptoms:** Spark job failing repeatedly

**Diagnosis:**
```bash
# Check Spark UI
http://spark-master:4040/

# Check logs
kubectl logs -f spark-driver-pod
```

**Resolution:**
1. Check checkpoint corruption: delete and restart from latest offset
2. Verify schema compatibility
3. Check resource allocation

#### 3. Redis Memory Full
**Symptoms:** API returning stale data, Redis OOM errors

**Diagnosis:**
```bash
redis-cli INFO memory
```

**Resolution:**
1. Increase maxmemory setting
2. Verify LRU eviction is working
3. Check for key explosion (too many unique keys)

#### 4. API Timeouts
**Symptoms:** 504 errors, slow dashboard loading

**Diagnosis:**
```bash
# Check API metrics
curl http://api:8080/metrics | grep request_latency
```

**Resolution:**
1. Scale API instances
2. Add Redis connection pooling
3. Check network latency to Redis

### Log Locations

| Component | Location |
|-----------|----------|
| Producer | stdout / CloudWatch |
| Spark | /var/log/spark/, EMR logs in S3 |
| API | stdout / CloudWatch |
| Kafka | /var/log/kafka/ |

### Recovery Procedures

#### Restart from Checkpoint
```bash
# Spark will automatically resume from last checkpoint
spark-submit ... --conf spark.sql.streaming.checkpointLocation=s3://checkpoints/
```

#### Reset Consumer Offset
```bash
# Reset to earliest
kafka-consumer-groups --bootstrap-server kafka:9092 \
  --group order-stream-processor \
  --reset-offsets \
  --to-earliest \
  --topic orders \
  --execute

# Reset to specific time
kafka-consumer-groups --bootstrap-server kafka:9092 \
  --group order-stream-processor \
  --reset-offsets \
  --to-datetime 2024-01-01T00:00:00.000 \
  --topic orders \
  --execute
```

#### Rebuild Aggregations
```sql
-- In Spark SQL
INSERT OVERWRITE TABLE aggregations
SELECT ... FROM raw_orders
WHERE partition_date >= '2024-01-01'
GROUP BY ...;
```

---

## Maintenance

### Daily Tasks
- [ ] Check Grafana dashboards for anomalies
- [ ] Verify consumer lag is stable
- [ ] Review error rates in Prometheus

### Weekly Tasks
- [ ] Review and rotate logs
- [ ] Check disk usage on all nodes
- [ ] Verify backup completion
- [ ] Update security patches

### Monthly Tasks
- [ ] Run Delta Lake OPTIMIZE on all tables
- [ ] Review and tune Spark configurations
- [ ] Capacity planning review
- [ ] Cost optimization review

### Delta Lake Maintenance

```sql
-- Optimize tables (compact small files)
OPTIMIZE delta.`s3://bucket/raw_orders`;

-- Vacuum old versions (after retention period)
VACUUM delta.`s3://bucket/raw_orders` RETAIN 168 HOURS;

-- Z-ORDER for common query patterns
OPTIMIZE delta.`s3://bucket/raw_orders`
ZORDER BY (customer_region, order_timestamp);
```

### Scaling Guidelines

**When to scale Kafka:**
- Sustained > 80% disk usage
- Consumer lag > 30 minutes
- Broker CPU > 70%

**When to scale Spark:**
- Processing time > trigger interval
- Frequent GC pauses
- Memory pressure

**When to scale Redis:**
- Memory > 80% of max
- Connection count near limit
- Latency > 5ms p99

### Backup and Recovery

**What to backup:**
- Kafka topic offsets (automatic via consumer groups)
- Delta Lake checkpoints (stored in S3)
- PostgreSQL metadata
- Grafana dashboards (via provisioning)
- Prometheus rules

**Recovery Time Objectives:**
| Component | RTO | RPO |
|-----------|-----|-----|
| Kafka | 5 min | 0 (replicated) |
| Delta Lake | 30 min | 0 (S3 versioned) |
| Redis | 5 min | 1 min (with persistence) |
| API | 2 min | N/A (stateless) |
