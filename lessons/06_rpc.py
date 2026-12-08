"""Lesson 06 - RPC (request/reply).

The client publishes a request with ``reply_to`` and a random ``correlation_id``;
the server replies to that address. We use RabbitMQ's direct reply-to
(``amq.rabbitmq.reply-to``), so no temporary reply queues are created.
Always set a timeout: a missing server must not hang the caller forever.
"""

import threading
import time

from rabbit_lab import RpcClient, RpcRemoteError, RpcServer, RpcTimeoutError, connect

QUEUE = "lesson.fee-calculator"


def calculate_fee(req: dict) -> dict:
    amount = float(req["amount"])
    if amount <= 0:
        raise ValueError("amount must be positive")
    return {"amount": amount, "fee": round(max(10, amount * 0.025), 2)}


def run_server() -> None:
    conn = connect(name="lesson-06-server")
    RpcServer(conn, QUEUE, calculate_fee).serve(max_requests=2, idle_timeout=5)
    conn.close()


server = threading.Thread(target=run_server)
server.start()
time.sleep(0.3)

conn = connect(name="lesson-06-client")
client = RpcClient(conn)
print("fee(2000)  ->", client.call(QUEUE, {"amount": 2000}))
try:
    client.call(QUEUE, {"amount": -5})
except RpcRemoteError as exc:
    print("fee(-5)    -> remote error:", exc, "(no stack trace leaked)")
server.join()

try:
    client.call(QUEUE, {"amount": 100}, timeout=1)
except RpcTimeoutError as exc:
    print("no server  ->", exc)

conn.channel().queue_delete(QUEUE)
conn.close()
