import os
import uuid

import pika
import pytest

from rabbit_lab import connect

TEST_URL = os.getenv("AMQP_TEST_URL", os.getenv("AMQP_URL", "amqp://localhost:5672/%2F"))


@pytest.fixture
def conn():
    try:
        connection = connect(TEST_URL, name="pytest")
    except pika.exceptions.AMQPConnectionError:
        pytest.skip(f"RabbitMQ not reachable at {TEST_URL} (run: docker compose up -d)")
    yield connection
    if connection.is_open:
        connection.close()


@pytest.fixture
def qname(conn):
    """Unique queue name per test; deletes it and its retry/DLQ siblings afterwards."""
    name = f"test.{uuid.uuid4().hex[:8]}"
    yield name
    ch = conn.channel()
    for suffix in ("", ".retry.1", ".retry.2", ".retry.3", ".dlq"):
        ch.queue_delete(name + suffix)
    ch.close()
