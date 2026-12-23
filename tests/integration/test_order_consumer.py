"""
End-to-end tests for the Spark job, using real Kafka, Redis, and Delta Lake.
Requires Docker and Java 11 or 17.
"""
import socket
import time
from datetime import datetime, timedelta

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("delta")
pytest.importorskip("testcontainers")

from fastapi.testclient import TestClient  # noqa: E402
from testcontainers.core.container import DockerContainer  # noqa: E402
from testcontainers.core.waiting_utils import wait_for_logs  # noqa: E402
from testcontainers.redis import RedisContainer  # noqa: E402

from src.api.main import app, get_redis  # noqa: E402
from src.consumers.order_consumer import OrderStreamProcessor  # noqa: E402
from src.producers.order_producer import DataGenerator, OrderProducer  # noqa: E402

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def kafka():
    # Kafka tells clients which address to use, so the host port must be known up front.
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]

    env = {
        "KAFKA_NODE_ID": "1",
        "KAFKA_PROCESS_ROLES": "broker,controller",
        "KAFKA_LISTENERS": "PLAINTEXT://:9092,CONTROLLER://:9093",
        "KAFKA_ADVERTISED_LISTENERS": f"PLAINTEXT://127.0.0.1:{port}",
        "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT",
        "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@localhost:9093",
        "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
    }
    container = DockerContainer("apache/kafka-native:3.9.1").with_bind_ports(9092, port)
    for name, value in env.items():
        container.with_env(name, value)
    with container:
        wait_for_logs(container, "Kafka Server started", timeout=60)
        yield f"127.0.0.1:{port}"


@pytest.fixture(scope="module")
def redis_container():
    with RedisContainer("redis:7-alpine") as container:
        yield container


@pytest.fixture
def redis_client(redis_container):
    client = redis_container.get_client(decode_responses=True)
    client.flushall()
    return client


@pytest.fixture
def make_processor(redis_container, tmp_path):
    def make(topic="unused", kafka="localhost:9092"):
        return OrderStreamProcessor(
            kafka_bootstrap_servers=kafka,
            kafka_topic=topic,
            delta_path=str(tmp_path / "delta"),
            checkpoint_path=str(tmp_path / "checkpoints"),
            redis_host=redis_container.get_container_host_ip(),
            redis_port=int(redis_container.get_exposed_port(6379)),
            processing_time="1 second",
            hourly_processing_time="1 second",
            shuffle_partitions=2,
        )
    return make


@pytest.fixture
def send(kafka):
    producers = {}

    def send_orders(topic, orders):
        if topic not in producers:
            producers[topic] = OrderProducer(
                bootstrap_servers=kafka, topic=topic, create_topic=True,
                num_partitions=2, replication_factor=1)
        for order in orders:
            assert producers[topic].produce_order(order)
        producers[topic].flush()

    yield send_orders
    for producer in producers.values():
        producer.close()


def make_orders(n):
    return [DataGenerator.generate_order() for _ in range(n)]


def read(processor, table):
    return processor.spark.read.format("delta").load(f"{processor.delta_path}/{table}")


def wait_for_total(processor, client, expected, timeout=90):
    """Wait for both the minute and the hourly query to reach the expected count."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        for name, query in processor.queries.items():
            assert query.exception() is None, f"{name}: {query.exception()}"
        hourly = read(processor, "aggregations").filter("granularity = '1_hour'") \
            .agg({"order_count": "sum"}).first()[0]
        total = int(client.get("metrics:global:total_orders") or 0)
        if total >= expected and (hourly or 0) >= expected and \
                read(processor, "raw_orders").count() >= expected:
            return
        time.sleep(0.5)
    pytest.fail(f"got {total} orders (hourly {hourly}), expected {expected}")


def test_totals_match_the_orders_sent(make_processor, send, redis_client, kafka):
    """Several batches update the same windows, and a restart resumes from the checkpoint."""
    topic = "orders-e2e"
    waves = [make_orders(40), make_orders(30), make_orders(20)]
    sent = []

    send(topic, waves[0])
    processor = make_processor(topic, kafka)
    try:
        processor.start_processing()
        for i, wave in enumerate(waves):
            if i == 1:
                send(topic, wave)
            if i == 2:
                processor.stop()
                send(topic, wave)  # Arrives while the job is down
                processor = make_processor(topic, kafka)
                processor.start_processing()
            sent += wave
            wait_for_total(processor, redis_client, len(sent))

        revenue = pytest.approx(sum(o.total_amount for o in sent), abs=0.05)

        assert read(processor, "raw_orders").count() == len(sent)
        assert read(processor, "order_items").count() == sum(len(o.items) for o in sent)
        for granularity in ("1_minute", "1_hour"):
            rows = read(processor, "aggregations").filter(f"granularity = '{granularity}'")
            totals = rows.agg({"order_count": "sum", "total_revenue": "sum"}).first()
            assert totals["sum(order_count)"] == len(sent)
            assert totals["sum(total_revenue)"] == revenue
            keys = rows.select("window_start", "dimension_type", "dimension_value")
            assert keys.count() == keys.distinct().count()

        app.dependency_overrides[get_redis] = lambda: redis_client
        try:
            stats = TestClient(app).get("/api/v1/stats/global").json()
        finally:
            app.dependency_overrides.clear()
        assert stats["total_orders"] == len(sent)
        assert stats["total_revenue"] == revenue
    finally:
        processor.stop()


def aggregate_batch(processor, window_start, orders):
    return processor.spark.createDataFrame(
        [(window_start, window_start + timedelta(minutes=1), "1_minute", "region", "Europe",
          orders, orders * 10.0, 10.0, orders, 0, orders, 0.0, window_start)],
        read(processor, "aggregations").schema)


def test_repeated_and_late_batches(make_processor, redis_client):
    processor = make_processor()
    try:
        # Naive datetimes are local time to PySpark
        now = datetime.now().replace(second=0, microsecond=0)
        earlier = now - timedelta(minutes=5)

        def write(batch_id, window_start, orders):
            processor._write_aggregations_batch(
                aggregate_batch(processor, window_start, orders), batch_id, "1_minute")

        write(0, earlier, 3)
        write(1, now, 5)
        write(1, now, 5)      # Spark retries the batch
        write(2, now, 8)      # Running total for the same window
        write(3, earlier, 4)  # Late order for the older window

        assert int(redis_client.get("metrics:global:total_orders")) == 12
        assert read(processor, "aggregations").count() == 2
        assert redis_client.hget("metrics:1_minute:region:Europe:latest", "order_count") == "8"
        series = redis_client.zrange("metrics:1_minute:region:Europe:timeseries", 0, -1, withscores=True)
        assert [(value.split(":")[0], score) for value, score in series] == \
            [("4", earlier.timestamp()), ("8", now.timestamp())]
    finally:
        processor.stop()
