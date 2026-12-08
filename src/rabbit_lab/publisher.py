"""Publisher with confirms: a message is only "sent" once the broker has taken responsibility."""

from __future__ import annotations

from typing import Any

import pika
from pika.exceptions import NackError, UnroutableError

from .messages import encode, properties


class PublishError(RuntimeError):
    pass


class ReliablePublisher:
    """* Publisher confirms -> the broker acks every message (or we raise).
    * ``mandatory=True`` -> a message no queue is bound for raises instead of vanishing.
    * Persistent delivery mode -> survives a broker restart (on durable queues).
    """

    def __init__(self, connection: pika.BlockingConnection):
        self.channel = connection.channel()
        self.channel.confirm_delivery()

    def publish(
        self,
        exchange: str,
        routing_key: str,
        payload: Any,
        message_type: str | None = None,
        headers: dict[str, Any] | None = None,
        mandatory: bool = True,
        **props: Any,
    ) -> str:
        props_obj = properties(message_type=message_type, headers=headers, **props)
        try:
            self.channel.basic_publish(exchange, routing_key, encode(payload), props_obj, mandatory=mandatory)
        except UnroutableError as exc:
            raise PublishError(f"No queue bound for exchange={exchange!r} routing_key={routing_key!r}") from exc
        except NackError as exc:
            raise PublishError("Broker rejected the message (nack)") from exc
        return props_obj.message_id

    def close(self) -> None:
        if self.channel.is_open:
            self.channel.close()
