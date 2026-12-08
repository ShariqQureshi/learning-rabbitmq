import threading
import time

import pika
import pytest

from rabbit_lab import (
    InvalidMessageError,
    MessageTooLargeError,
    PermanentError,
    PublishError,
    ReliablePublisher,
    RetryingConsumer,
    RpcClient,
    RpcRemoteError,
    RpcServer,
    RpcTimeoutError,
    connect,
    decode,
    encode,
)

from .conftest import TEST_URL


def drain(conn, queue, timeout=0.5):
    ch = conn.channel()
    out = []
    for method, props, body in ch.consume(queue, inactivity_timeout=timeout):
        if method is None:
            break
        out.append((props, decode(body)))
        ch.basic_ack(method.delivery_tag)
    ch.cancel()
    ch.close()
    return out


# ------------------------------------------------------------------ encoding
def test_encoding_limits_and_validation():
    assert decode(encode({"a": 1})) == {"a": 1}
    with pytest.raises(MessageTooLargeError):
        encode("x" * 300_000)
    with pytest.raises(InvalidMessageError):
        decode(b"\x80\x04not-json")
    with pytest.raises(InvalidMessageError):
        decode(b"{}", pika.BasicProperties(content_type="application/x-python-pickle"))


# ------------------------------------------------------------------ publisher
def test_publish_confirmed_and_persistent(conn, qname):
    conn.channel().queue_declare(qname, durable=True)
    pub = ReliablePublisher(conn)
    pub.publish("", qname, {"amount": 100}, message_type="payment.created")
    [(props, body)] = drain(conn, qname)
    assert body == {"amount": 100}
    assert props.delivery_mode == 2 and props.type == "payment.created" and props.message_id


def test_unroutable_message_raises(conn):
    pub = ReliablePublisher(conn)
    with pytest.raises(PublishError):
        pub.publish("", "queue.that.does.not.exist", {"lost": True})


# ------------------------------------------------------------------ exchanges
def test_topic_routing(conn, qname):
    ch = conn.channel()
    exchange = f"{qname}.events"
    ch.exchange_declare(exchange, "topic", auto_delete=True)
    ch.queue_declare(qname, durable=True)
    ch.queue_bind(qname, exchange, "payment.*.failed")
    pub = ReliablePublisher(conn)
    pub.publish(exchange, "payment.card.failed", {"n": 1})
    pub.publish(exchange, "payment.wallet.failed", {"n": 2})
    with pytest.raises(PublishError):
        pub.publish(exchange, "payment.card.settled", {"n": 3})  # no binding matches
    assert [b["n"] for _, b in drain(conn, qname)] == [1, 2]


# ------------------------------------------------------------------ retry / DLQ
def test_success_flow(conn, qname):
    seen = []
    consumer = RetryingConsumer(conn, qname, lambda p, _: seen.append(p), retry_delays_ms=[100])
    ReliablePublisher(conn).publish("", qname, {"id": 1})
    stats = consumer.run(max_messages=1, idle_timeout=2)
    assert seen == [{"id": 1}] and stats["ok"] == 1


def test_transient_failure_is_retried_then_succeeds(conn, qname):
    attempts = []

    def flaky(payload, props):
        attempts.append((props.headers or {}).get("x-retry-count", 0))
        if len(attempts) < 3:
            raise ConnectionError("bank API timeout")

    consumer = RetryingConsumer(conn, qname, flaky, retry_delays_ms=[100, 100, 100])
    ReliablePublisher(conn).publish("", qname, {"id": 7})
    stats = consumer.run(max_messages=3, idle_timeout=3)
    assert attempts == [0, 1, 2]
    assert stats == {"ok": 1, "retried": 2, "dead_lettered": 0}


def test_poison_message_ends_in_dlq_not_infinite_loop(conn, qname):
    calls = []

    def always_fails(payload, props):
        calls.append(1)
        raise RuntimeError("boom")

    consumer = RetryingConsumer(conn, qname, always_fails, retry_delays_ms=[50, 50])
    ReliablePublisher(conn).publish("", qname, {"id": "poison"})
    stats = consumer.run(idle_timeout=1.5)
    assert len(calls) == 3  # first try + 2 retries, then it stops
    assert stats["dead_lettered"] == 1
    [(props, body)] = drain(conn, f"{qname}.dlq")
    assert body == {"id": "poison"} and "max retries" in props.headers["x-dlq-reason"]


def test_permanent_error_and_bad_json_skip_retries(conn, qname):
    def handler(payload, props):
        raise PermanentError("amount must be positive")

    consumer = RetryingConsumer(conn, qname, handler, retry_delays_ms=[50])
    ReliablePublisher(conn).publish("", qname, {"amount": -5})
    conn.channel().basic_publish("", qname, b"not json at all")
    stats = consumer.run(max_messages=2, idle_timeout=2)
    assert stats == {"ok": 0, "retried": 0, "dead_lettered": 2}


def test_tampered_retry_header_is_not_trusted(conn, qname):
    consumer = RetryingConsumer(conn, qname, lambda p, _: (_ for _ in ()).throw(RuntimeError()), retry_delays_ms=[50])
    conn.channel().basic_publish(
        "", qname, encode({"x": 1}), pika.BasicProperties(headers={"x-retry-count": "-999999"})
    )
    stats = consumer.run(idle_timeout=1)
    assert stats == {"ok": 0, "retried": 0, "dead_lettered": 1}


# ------------------------------------------------------------------ RPC
def _serve(queue, handler, n):
    server_conn = connect(TEST_URL, name="rpc-server")
    try:
        RpcServer(server_conn, queue, handler).serve(max_requests=n, idle_timeout=5)
    finally:
        server_conn.close()


def test_rpc_round_trip_and_errors(conn, qname):
    def handler(req):
        if req["amount"] <= 0:
            raise ValueError("secret internal detail")
        return {"fee": round(req["amount"] * 0.025, 2)}

    conn.channel().queue_declare(qname, durable=True)
    t = threading.Thread(target=_serve, args=(qname, handler, 2))
    t.start()
    time.sleep(0.3)
    client = RpcClient(conn)
    assert client.call(qname, {"amount": 1000}) == {"fee": 25.0}
    with pytest.raises(RpcRemoteError) as exc:
        client.call(qname, {"amount": -1})
    assert "secret" not in str(exc.value)  # internals are not leaked to callers
    t.join()


def test_rpc_timeout(conn, qname):
    conn.channel().queue_declare(qname, durable=True)  # nobody is serving
    with pytest.raises(RpcTimeoutError):
        RpcClient(conn).call(qname, {"ping": True}, timeout=0.5)
