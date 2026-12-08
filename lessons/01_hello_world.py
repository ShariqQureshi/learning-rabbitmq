"""Lesson 01 - Hello World: producer -> queue -> consumer.

Concepts: connection, channel, queue_declare (idempotent), the default exchange
(routing key = queue name), basic_publish, consuming with manual acks.
"""

from rabbit_lab import connect, decode, encode

conn = connect(name="lesson-01")
ch = conn.channel()
ch.queue_declare("lesson.hello", durable=True)

ch.basic_publish(exchange="", routing_key="lesson.hello", body=encode({"text": "Hello RabbitMQ!"}))
print("Sent     -> Hello RabbitMQ!")

for method, props, body in ch.consume("lesson.hello", inactivity_timeout=1):
    if method is None:
        break
    print("Received ->", decode(body)["text"])
    ch.basic_ack(method.delivery_tag)  # tell the broker it's safe to delete the message

ch.cancel()
ch.queue_delete("lesson.hello")
conn.close()
