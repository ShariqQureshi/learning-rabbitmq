"""Lesson 07 - Publisher confirms: know the broker really has your message.

Without confirms, basic_publish returns before the broker has stored anything:
a network blip silently loses payments. With confirm_delivery() every publish
blocks until the broker acks (or raises on nack / unroutable).
"""

import time

from rabbit_lab import ReliablePublisher, connect

QUEUE = "lesson.confirms"
conn = connect(name="lesson-07")
conn.channel().queue_declare(QUEUE, durable=True)

plain = conn.channel()
start = time.perf_counter()
for i in range(500):
    plain.basic_publish("", QUEUE, b"{}")
print(f"500 fire-and-forget publishes: {(time.perf_counter() - start) * 1000:6.1f} ms (no guarantee)")

pub = ReliablePublisher(conn)
start = time.perf_counter()
for i in range(500):
    pub.publish("", QUEUE, {"i": i})
print(f"500 confirmed publishes:       {(time.perf_counter() - start) * 1000:6.1f} ms (each one acked by broker)")
print("Trade-off: confirms cost latency; batch them or use async confirms for high throughput.")

conn.channel().queue_delete(QUEUE)
conn.close()
