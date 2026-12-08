"""JSON message encoding with size limits. Never pickle: messages come from other services."""

from __future__ import annotations

import json
import time
import uuid
from typing import Any

import pika

MAX_MESSAGE_BYTES = 256 * 1024
CONTENT_TYPE = "application/json"


class MessageTooLargeError(ValueError):
    pass


class InvalidMessageError(ValueError):
    pass


def encode(payload: Any) -> bytes:
    body = json.dumps(payload, separators=(",", ":")).encode()
    if len(body) > MAX_MESSAGE_BYTES:
        raise MessageTooLargeError(f"Message is {len(body)} bytes; limit is {MAX_MESSAGE_BYTES}")
    return body


def decode(body: bytes, properties: pika.BasicProperties | None = None) -> Any:
    if len(body) > MAX_MESSAGE_BYTES:
        raise InvalidMessageError("Message too large")
    if properties is not None and properties.content_type not in (None, CONTENT_TYPE):
        raise InvalidMessageError(f"Unsupported content type {properties.content_type!r}")
    try:
        return json.loads(body)
    except (UnicodeDecodeError, ValueError) as exc:
        raise InvalidMessageError("Body is not valid JSON") from exc


def properties(
    message_type: str | None = None,
    persistent: bool = True,
    headers: dict[str, Any] | None = None,
    **extra: Any,
) -> pika.BasicProperties:
    return pika.BasicProperties(
        content_type=CONTENT_TYPE,
        delivery_mode=pika.DeliveryMode.Persistent if persistent else pika.DeliveryMode.Transient,
        message_id=uuid.uuid4().hex,
        timestamp=int(time.time()),
        type=message_type,
        headers=headers or {},
        **extra,
    )
