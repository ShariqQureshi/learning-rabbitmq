"""Lesson 05 - Topic exchange: pattern-based routing.

Routing keys are dot-separated words, e.g. ``payment.card.failed``.
Binding patterns: ``*`` matches exactly one word, ``#`` matches zero or more words.
"""

from rabbit_lab import PublishError, ReliablePublisher, connect, decode

EXCHANGE = "lesson.events"
BINDINGS = {
    "lesson.fraud": ["payment.*.failed"],  # any failed payment, one word in the middle
    "lesson.cards": ["payment.card.#"],  # everything about card payments
    "lesson.everything": ["#"],  # audit: all events
}

conn = connect(name="lesson-05")
ch = conn.channel()
ch.exchange_declare(EXCHANGE, exchange_type="topic", durable=True)
for queue, patterns in BINDINGS.items():
    ch.queue_declare(queue, durable=True)
    for p in patterns:
        ch.queue_bind(queue, EXCHANGE, routing_key=p)

pub = ReliablePublisher(conn)
for key in ["payment.card.failed", "payment.wallet.failed", "payment.card.settled", "refund.created"]:
    pub.publish(EXCHANGE, key, {"key": key})

for queue in BINDINGS:
    keys = []
    while (r := ch.basic_get(queue, auto_ack=True))[0]:
        keys.append(decode(r[2])["key"])
    print(f"{queue:18} -> {keys}")
    ch.queue_delete(queue)

# mandatory publishing: an event nobody listens to raises instead of disappearing
ch.exchange_delete(EXCHANGE)
ch.exchange_declare(EXCHANGE, exchange_type="topic", auto_delete=False)
try:
    ReliablePublisher(conn).publish(EXCHANGE, "nobody.listens", {"x": 1})
except PublishError as exc:
    print("Unroutable        ->", exc)
ch.exchange_delete(EXCHANGE)
conn.close()
