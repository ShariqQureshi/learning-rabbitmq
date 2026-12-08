"""Request/reply (RPC) over RabbitMQ using direct reply-to (no temporary queues)."""

from __future__ import annotations

import logging
import time
import uuid
from collections.abc import Callable
from typing import Any

import pika

from .messages import InvalidMessageError, decode, encode

log = logging.getLogger("rabbit_lab.rpc")
REPLY_TO = "amq.rabbitmq.reply-to"


class RpcTimeoutError(TimeoutError):
    pass


class RpcRemoteError(RuntimeError):
    pass


class RpcServer:
    def __init__(self, connection: pika.BlockingConnection, queue: str, handler: Callable[[Any], Any]):
        self.channel = connection.channel()
        self.channel.queue_declare(queue, durable=True)
        self.channel.basic_qos(prefetch_count=1)
        self.queue = queue
        self.handler = handler

    def _on_request(self, ch, method, props, body) -> None:
        if not props.reply_to or not props.correlation_id:
            log.warning("dropping RPC request without reply_to/correlation_id")
            ch.basic_ack(method.delivery_tag)
            return
        try:
            response = {"ok": True, "result": self.handler(decode(body, props))}
        except InvalidMessageError as exc:
            response = {"ok": False, "error": str(exc)}
        except Exception as exc:
            log.exception("RPC handler failed")
            # Don't leak stack traces / internals to the caller.
            response = {"ok": False, "error": type(exc).__name__}
        ch.basic_publish(
            "",
            props.reply_to,
            encode(response),
            pika.BasicProperties(correlation_id=props.correlation_id, content_type="application/json"),
        )
        ch.basic_ack(method.delivery_tag)

    def serve(self, max_requests: int | None = None, idle_timeout: float | None = None) -> None:
        for served, (method, props, body) in enumerate(
            self.channel.consume(self.queue, inactivity_timeout=idle_timeout), start=1
        ):
            if method is None:
                break
            self._on_request(self.channel, method, props, body)
            if max_requests and served >= max_requests:
                break
        self.channel.cancel()


class RpcClient:
    def __init__(self, connection: pika.BlockingConnection):
        self.connection = connection
        self.channel = connection.channel()
        self._responses: dict[str, Any] = {}
        self.channel.basic_consume(REPLY_TO, self._on_response, auto_ack=True)

    def _on_response(self, ch, method, props, body) -> None:
        # Only accept replies we are actually waiting for (ignore stale / spoofed ones).
        if props.correlation_id in self._responses and self._responses[props.correlation_id] is None:
            try:
                self._responses[props.correlation_id] = decode(body, props)
            except InvalidMessageError:
                self._responses[props.correlation_id] = {"ok": False, "error": "invalid response"}

    def call(self, queue: str, payload: Any, timeout: float = 5.0) -> Any:
        corr_id = uuid.uuid4().hex
        self._responses[corr_id] = None
        self.channel.basic_publish(
            "",
            queue,
            encode(payload),
            pika.BasicProperties(
                reply_to=REPLY_TO,
                correlation_id=corr_id,
                content_type="application/json",
                expiration=str(int(timeout * 1000)),  # nobody should process a request we gave up on
            ),
        )
        deadline = time.monotonic() + timeout
        try:
            while self._responses[corr_id] is None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RpcTimeoutError(f"No reply from {queue!r} within {timeout}s")
                self.connection.process_data_events(time_limit=min(remaining, 0.1))
            response = self._responses[corr_id]
        finally:
            self._responses.pop(corr_id, None)
        if not response.get("ok"):
            raise RpcRemoteError(response.get("error", "unknown error"))
        return response["result"]
