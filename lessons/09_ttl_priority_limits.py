"""Lesson 09 - Message TTL, priorities and queue length limits.

* Per-message TTL (``expiration``): an OTP SMS that is 30s late is useless - drop it.
* Priority queues: VIP / fraud-alert messages jump the line.
* x-max-length + reject-publish: back-pressure instead of unbounded memory growth.
"""

import time

from rabbit_lab import PublishError, ReliablePublisher, connect, decode

conn = connect(name="lesson-09")
ch = conn.channel()
pub = ReliablePublisher(conn)

# --- TTL
ch.queue_declare("lesson.otp", durable=True)
pub.publish("", "lesson.otp", {"otp": "111111"}, expiration="200")  # 200 ms
pub.publish("", "lesson.otp", {"otp": "222222"}, expiration="60000")
time.sleep(0.3)
print("OTP queue after 300ms ->", ch.queue_declare("lesson.otp", passive=True).method.message_count, "message(s) left")

# --- Priority
ch.queue_declare("lesson.priority", durable=True, arguments={"x-max-priority": 10})
for name, prio in [("normal-1", 1), ("normal-2", 1), ("FRAUD-ALERT", 9), ("normal-3", 1)]:
    pub.publish("", "lesson.priority", {"name": name}, priority=prio)
order = []
while (r := ch.basic_get("lesson.priority", auto_ack=True))[0]:
    order.append(decode(r[2])["name"])
print("Delivery order        ->", order)

# --- Length limit with back-pressure
ch.queue_declare("lesson.bounded", durable=True, arguments={"x-max-length": 3, "x-overflow": "reject-publish"})
accepted = 0
for i in range(5):
    try:
        pub.publish("", "lesson.bounded", {"i": i})
        accepted += 1
    except PublishError:
        print(f"Message {i} rejected   -> queue full, producer must slow down")
print("Accepted              ->", accepted)

for q in ("lesson.otp", "lesson.priority", "lesson.bounded"):
    ch.queue_delete(q)
conn.close()
