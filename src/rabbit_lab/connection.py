"""Connection helper. Credentials come from ``AMQP_URL``, never from code."""

from __future__ import annotations

import os

import pika


def connection_parameters(url: str | None = None, name: str = "rabbit-lab") -> pika.URLParameters:
    """``AMQP_URL`` examples: ``amqp://user:pass@localhost:5672/%2F``,
    ``amqps://user:pass@broker.example.com:5671/prod`` (TLS)."""
    params = pika.URLParameters(url or os.getenv("AMQP_URL", "amqp://localhost:5672/%2F"))
    params.heartbeat = 30  # detect dead TCP connections
    params.blocked_connection_timeout = 60  # don't hang forever when the broker applies back-pressure
    params.connection_attempts = 3
    params.retry_delay = 2
    params.client_properties = {"connection_name": name}  # shows up in the management UI
    return params


def connect(url: str | None = None, name: str = "rabbit-lab") -> pika.BlockingConnection:
    return pika.BlockingConnection(connection_parameters(url, name))
