"""Lesson 04 - Routing with a direct exchange.

Messages go to the queues whose binding key equals the routing key exactly.
Example: route log levels - errors to the alerting queue, everything to the archive.
"""

from rabbit_lab import ReliablePublisher, connect, decode

EXCHANGE = "lesson.logs"

conn = connect(name="lesson-04")
ch = conn.channel()
ch.exchange_declare(EXCHANGE, exchange_type="direct", durable=True)
for queue, keys in {"lesson.alerts": ["error"], "lesson.archive": ["info", "warning", "error"]}.items():
    ch.queue_declare(queue, durable=True)
    for k in keys:
        ch.queue_bind(queue, EXCHANGE, routing_key=k)

pub = ReliablePublisher(conn)
for level, msg in [("info", "user logged in"), ("warning", "slow query 2.1s"), ("error", "bank API down")]:
    pub.publish(EXCHANGE, level, {"level": level, "msg": msg})

for queue in ("lesson.alerts", "lesson.archive"):
    msgs = []
    while (r := ch.basic_get(queue, auto_ack=True))[0]:
        msgs.append(decode(r[2])["msg"])
    print(f"{queue:15} -> {msgs}")
    ch.queue_delete(queue)
ch.exchange_delete(EXCHANGE)
conn.close()
