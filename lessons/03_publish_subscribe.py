"""Lesson 03 - Publish/Subscribe with a fanout exchange.

A fanout exchange copies every message to every bound queue. Each subscriber
gets its own exclusive, server-named queue that disappears when it disconnects.
"""

from rabbit_lab import ReliablePublisher, connect, decode

EXCHANGE = "lesson.notifications"

conn = connect(name="lesson-03")
ch = conn.channel()
ch.exchange_declare(EXCHANGE, exchange_type="fanout", durable=True)

subscribers = {}
for service in ("email-service", "sms-service", "audit-log"):
    q = ch.queue_declare("", exclusive=True).method.queue  # random name, deleted on disconnect
    ch.queue_bind(q, EXCHANGE)
    subscribers[service] = q

ReliablePublisher(conn).publish(EXCHANGE, "", {"event": "payment.received", "amount": 5000})

for service, q in subscribers.items():
    method, props, body = ch.basic_get(q, auto_ack=True)
    print(f"{service:14} got -> {decode(body)}")

ch.exchange_delete(EXCHANGE)
conn.close()
