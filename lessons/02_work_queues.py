"""Lesson 02 - Work queues: share slow tasks between workers.

* Durable queue + persistent messages -> tasks survive a broker restart.
* Manual ack -> if a worker dies mid-task, the task is redelivered to another worker.
* prefetch_count=1 -> fair dispatch: a busy worker isn't handed more work.
"""

import threading
import time
from collections import Counter

from rabbit_lab import ReliablePublisher, connect, decode

QUEUE = "lesson.tasks"
done = Counter()

setup = connect(name="lesson-02-setup")
setup.channel().queue_declare(QUEUE, durable=True)
pub = ReliablePublisher(setup)
for i, seconds in enumerate([0.4, 0.1, 0.1, 0.1, 0.4, 0.1, 0.1, 0.1], start=1):
    pub.publish("", QUEUE, {"task": i, "seconds": seconds})
print("Queued 8 tasks (some slow, some fast)")


def worker(name: str) -> None:
    conn = connect(name=name)
    ch = conn.channel()
    ch.basic_qos(prefetch_count=1)
    for method, props, body in ch.consume(QUEUE, inactivity_timeout=1):
        if method is None:
            break
        task = decode(body, props)
        time.sleep(task["seconds"])
        done[name] += 1
        print(f"{name} finished task {task['task']}")
        ch.basic_ack(method.delivery_tag)
    ch.cancel()
    conn.close()


threads = [threading.Thread(target=worker, args=(f"worker-{i}",)) for i in (1, 2)]
for t in threads:
    t.start()
for t in threads:
    t.join()
print("Tasks per worker ->", dict(done))
setup.channel().queue_delete(QUEUE)
setup.close()
