"""Retry with back-off and a dead-letter (parking-lot) queue.

Topology for a work queue called ``payments``::

    producer -> [payments] --consumer fails--> [payments.retry.1] (TTL 1s) --+
                    ^                          [payments.retry.2] (TTL 5s) --+-- expire, dead-letter back
                    +--------------------------------------------------------+
    after max retries, invalid JSON, or PermanentError  ->  [payments.dlq]

Retry queues have no consumers: messages sit there for their TTL, then RabbitMQ
dead-letters them back to the work queue. Retry counts travel in a header, so a
poison message is retried a bounded number of times and can never loop forever.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from typing import Any

import pika

from .messages import InvalidMessageError, decode

log = logging.getLogger("rabbit_lab.retry")

RETRY_HEADER = "x-retry-count"


class PermanentError(Exception):
    """Raise from a handler when retrying cannot help (e.g. validation failed)."""


def declare_retry_topology(channel, queue: str, retry_delays_ms: list[int], max_length: int | None = None) -> None:
    """Declare work, retry and DLQ queues (idempotent).

    ``max_length`` adds back-pressure (publishers with confirms get a nack when the
    queue is full). It is off by default because messages coming *back* from a retry
    queue into a full work queue would be dropped by the broker.
    """
    args = {
        # basic_reject(requeue=False) on the work queue lands in the DLQ
        "x-dead-letter-exchange": "",
        "x-dead-letter-routing-key": f"{queue}.dlq",
    }
    if max_length:
        args.update({"x-max-length": int(max_length), "x-overflow": "reject-publish"})
    channel.queue_declare(queue, durable=True, arguments=args)
    for i, delay in enumerate(retry_delays_ms, start=1):
        channel.queue_declare(
            f"{queue}.retry.{i}",
            durable=True,
            arguments={
                "x-message-ttl": int(delay),
                "x-dead-letter-exchange": "",
                "x-dead-letter-routing-key": queue,
            },
        )
    channel.queue_declare(f"{queue}.dlq", durable=True)


Handler = Callable[[Any, pika.BasicProperties], None]


class RetryingConsumer:
    def __init__(
        self,
        connection: pika.BlockingConnection,
        queue: str,
        handler: Handler,
        retry_delays_ms: list[int] | None = None,
        prefetch: int = 10,
    ):
        self.queue = queue
        self.handler = handler
        self.retry_delays_ms = retry_delays_ms or [1_000, 5_000, 30_000]
        self.channel = connection.channel()
        self.channel.confirm_delivery()  # retry/DLQ republish must be confirmed before we ack
        self.channel.basic_qos(prefetch_count=prefetch)
        declare_retry_topology(self.channel, queue, self.retry_delays_ms)
        self.stats = {"ok": 0, "retried": 0, "dead_lettered": 0}

    @property
    def max_retries(self) -> int:
        return len(self.retry_delays_ms)

    def _republish(self, routing_key: str, body: bytes, props: pika.BasicProperties, headers: dict) -> None:
        new_props = pika.BasicProperties(
            content_type=props.content_type,
            delivery_mode=pika.DeliveryMode.Persistent,
            message_id=props.message_id,
            timestamp=props.timestamp,
            type=props.type,
            headers=headers,
        )
        self.channel.basic_publish("", routing_key, body, new_props, mandatory=True)

    def _dead_letter(self, body: bytes, props: pika.BasicProperties, headers: dict, reason: str) -> None:
        headers = {**headers, "x-dlq-reason": reason[:500], "x-dlq-at": int(time.time())}
        self._republish(f"{self.queue}.dlq", body, props, headers)
        self.stats["dead_lettered"] += 1
        log.warning("dead-lettered message_id=%s reason=%s", props.message_id, reason[:200])

    def handle(self, method, props: pika.BasicProperties, body: bytes) -> None:
        headers = dict(props.headers or {})
        try:
            retries = int(headers.get(RETRY_HEADER, 0))
        except (TypeError, ValueError):
            retries = self.max_retries
        if not 0 <= retries <= self.max_retries:
            retries = self.max_retries  # tampered header: don't trust it, park the message on failure
        try:
            payload = decode(body, props)
            self.handler(payload, props)
            self.stats["ok"] += 1
        except (InvalidMessageError, PermanentError) as exc:
            self._dead_letter(body, props, headers, f"{type(exc).__name__}: {exc}")
        except Exception as exc:  # noqa: BLE001 - any handler failure is retried
            if retries >= self.max_retries:
                self._dead_letter(body, props, headers, f"max retries exceeded: {type(exc).__name__}: {exc}")
            else:
                headers[RETRY_HEADER] = retries + 1
                self._republish(f"{self.queue}.retry.{retries + 1}", body, props, headers)
                self.stats["retried"] += 1
                log.info("retry %s/%s message_id=%s", retries + 1, self.max_retries, props.message_id)
        # Ack only after the message is safely handled or re-published (confirmed).
        self.channel.basic_ack(method.delivery_tag)

    def run(self, max_messages: int | None = None, idle_timeout: float | None = None) -> dict[str, int]:
        """Consume until ``max_messages`` were handled or nothing arrived for ``idle_timeout`` seconds."""
        for handled, (method, props, body) in enumerate(
            self.channel.consume(self.queue, inactivity_timeout=idle_timeout), start=1
        ):
            if method is None:  # idle
                break
            self.handle(method, props, body)
            if max_messages and handled >= max_messages:
                break
        self.channel.cancel()
        return self.stats
