# Learning RabbitMQ

![Python](https://img.shields.io/badge/python-3.10%2B-blue) ![RabbitMQ](https://img.shields.io/badge/rabbitmq-3.13-orange) ![License](https://img.shields.io/badge/license-MIT-green)

A hands-on RabbitMQ course in **9 runnable lessons**, from "hello world" to the reliability patterns that payment systems need: **publisher confirms, mandatory routing, manual acks, fair dispatch, RPC with timeouts, retries with back-off and dead-letter queues**.

The reusable code in `src/rabbit_lab` is covered by integration tests that run against a real broker in CI.

---

## Lessons

| # | Lesson | Concepts |
| :-- | :--- | :--- |
| 01 | [Hello world](lessons/01_hello_world.py) | Connection, channel, default exchange, manual ack |
| 02 | [Work queues](lessons/02_work_queues.py) | Durable queues, persistent messages, `prefetch_count` fair dispatch |
| 03 | [Publish / subscribe](lessons/03_publish_subscribe.py) | Fanout exchange, exclusive server-named queues |
| 04 | [Routing](lessons/04_routing_direct.py) | Direct exchange, multiple bindings |
| 05 | [Topics](lessons/05_topics.py) | `*` and `#` patterns, unroutable messages with `mandatory` |
| 06 | [RPC](lessons/06_rpc.py) | `reply_to`, `correlation_id`, direct reply-to, timeouts |
| 07 | [Publisher confirms](lessons/07_publisher_confirms.py) | `confirm_delivery()`, latency vs. safety trade-off |
| 08 | [Retry & dead-letter](lessons/08_retry_and_dead_letter.py) | TTL retry queues, `x-dead-letter-*`, poison messages, DLQ |
| 09 | [TTL, priority & limits](lessons/09_ttl_priority_limits.py) | Message expiry, `x-max-priority`, `x-max-length` back-pressure |

---

## Retry Topology (lesson 08 / `retry.py`)

```mermaid
flowchart LR
    P[Producer] -->|confirm + mandatory| Q[payments]
    Q --> C{Consumer}
    C -->|ok → ack| Done((done))
    C -->|transient error| R1[payments.retry.1<br/>TTL 1s]
    C -->|fails again| R2[payments.retry.2<br/>TTL 5s]
    R1 -.->|expires → dead-letter| Q
    R2 -.->|expires → dead-letter| Q
    C -->|max retries / PermanentError / bad JSON| DLQ[(payments.dlq)]
```

* Retry queues have **no consumers**: messages wait out their TTL, then RabbitMQ routes them back to the work queue.
* The retry count travels in the `x-retry-count` header and is **validated** (a tampered or negative value parks the message instead of looping).
* The original is **acked only after** the retry/DLQ copy is confirmed by the broker, so a crash in between can't lose the message.
* DLQ messages carry `x-dlq-reason` and `x-dlq-at` headers for investigation and replay.

---

## Pattern Library (`src/rabbit_lab`)

| Module | Purpose |
| :--- | :--- |
| `connection.py` | Connection from `AMQP_URL` with heartbeats, blocked-connection timeout and retries |
| `messages.py` | JSON-only encoding, 256 KB size limit, content-type check, message id + timestamp |
| `publisher.py` | `ReliablePublisher`: confirms + `mandatory` + persistent delivery, clear errors |
| `retry.py` | `RetryingConsumer`, `declare_retry_topology`, `PermanentError` |
| `rpc.py` | `RpcServer` / `RpcClient` with direct reply-to, correlation checks and timeouts |

---

## Quick Start

```bash
cp .env.example .env            # set RABBITMQ_USER / RABBITMQ_PASSWORD (and the same in AMQP_URL)
docker compose up -d            # broker on 127.0.0.1:5672, UI on http://localhost:15672

python -m venv .venv
# Windows: .venv\Scripts\activate    Linux/macOS: source .venv/bin/activate
pip install -e ".[dev]"

# PowerShell: $env:AMQP_URL = "amqp://lab_user:<password>@localhost:5672/lab"
# bash:       set -a; source .env; set +a
python lessons/01_hello_world.py
pytest
```

---

## Security Notes

- **No default credentials:** Docker Compose refuses to start without `RABBITMQ_USER` / `RABBITMQ_PASSWORD`, and uses a dedicated `lab` vhost. Credentials are only read from the environment.
- **Not exposed:** AMQP and the management UI are bound to `127.0.0.1`.
- **Untrusted input:** messages are JSON only (never pickle), size-limited, and content-type checked; malformed messages go to the DLQ instead of crashing consumers.
- **No infinite loops:** retries are bounded, retry headers are validated, and poison messages are parked.
- **No message loss:** publisher confirms + `mandatory`, persistent messages on durable queues, manual acks after the work is done.
- **RPC hardening:** replies are only accepted for outstanding correlation ids, requests expire with the caller's timeout, and server exceptions return only the error type (no stack traces or internals).
- **Back-pressure:** `x-max-length` + `reject-publish` and `blocked_connection_timeout` stop a slow consumer from exhausting the broker or hanging producers.
- CI runs `ruff`, `bandit` and `pip-audit`.

For production, use `amqps://` (TLS), one user per service with least-privilege permissions, and quorum queues for replicated durability.

## License
MIT
