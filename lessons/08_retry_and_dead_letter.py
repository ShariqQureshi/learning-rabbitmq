"""Lesson 08 - Retries with back-off and a dead-letter queue (DLQ).

A payment-settlement consumer:
* transient errors (bank timeout) -> retried after 0.3s, then 0.6s
* PermanentError / invalid JSON   -> straight to the DLQ
* still failing after max retries -> DLQ (no infinite redelivery loop)
"""

import logging

from rabbit_lab import PermanentError, ReliablePublisher, RetryingConsumer, connect, decode

logging.basicConfig(level=logging.INFO, format="  [%(name)s] %(message)s")
logging.getLogger("pika").setLevel(logging.WARNING)
QUEUE = "lesson.settlements"
bank_calls = {"txn-2": 0}


def settle(payment: dict, props) -> None:
    if payment["amount"] <= 0:
        raise PermanentError("amount must be positive")
    if payment["id"] == "txn-2":
        bank_calls["txn-2"] += 1
        if bank_calls["txn-2"] < 2:
            raise TimeoutError("bank API timeout")  # works on the retry
    if payment["id"] == "txn-4":
        raise ConnectionError("bank permanently unreachable for this account")
    print(f"settled {payment['id']} PKR {payment['amount']}")


conn = connect(name="lesson-08")
consumer = RetryingConsumer(conn, QUEUE, settle, retry_delays_ms=[300, 600])
pub = ReliablePublisher(conn)
for p in [
    {"id": "txn-1", "amount": 1500},
    {"id": "txn-2", "amount": 800},
    {"id": "txn-3", "amount": -10},
    {"id": "txn-4", "amount": 99},
]:
    pub.publish("", QUEUE, p)
conn.channel().basic_publish("", QUEUE, b"this is not json")

print("Stats ->", consumer.run(idle_timeout=2))

ch = conn.channel()
while (r := ch.basic_get(f"{QUEUE}.dlq", auto_ack=True))[0]:
    reason = r[1].headers.get("x-dlq-reason")
    try:
        body = decode(r[2])
    except ValueError:
        body = r[2][:30]
    print(f"DLQ   -> {body} | {reason}")
for q in (QUEUE, f"{QUEUE}.retry.1", f"{QUEUE}.retry.2", f"{QUEUE}.dlq"):
    ch.queue_delete(q)
conn.close()
