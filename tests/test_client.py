import httpx
import pytest
from pytest_httpx import HTTPXMock

from nanobroker import (
    EventEnvelope,
    Message,
    NanoBrokerClient,
    NanoBrokerConnectionError,
    NanoBrokerResponseError,
    NanoBrokerTimeoutError,
    PatternMessage,
)

BASE_URL = "http://localhost:8000"


@pytest.fixture
def client():
    with NanoBrokerClient(BASE_URL, timeout=5) as c:
        yield c


PUSH_URL = f"{BASE_URL}/api/v1/push/orders?max_retries=5"
POP_URL = f"{BASE_URL}/api/v1/queue/orders/pop?visibility_timeout=30"
ACK_URL = f"{BASE_URL}/api/v1/message/1/ack"
NACK_URL = f"{BASE_URL}/api/v1/message/1/nack"
MSG_BODY = {
    "id": 1,
    "event_id": "ord-1",
    "event_type": "order.created",
    "timestamp": "now",
    "payload": {"total": 100},
    "retry_count": 0,
    "max_retries": 5,
}


# ------------------------------------------------------------------
# push
# ------------------------------------------------------------------
class TestPush:
    def test_push_with_envelope(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(
            method="POST", url=PUSH_URL,
            status_code=201,
            json={"status": "ACK", "queue": "orders", "event_id": "ord-1"},
        )
        env = EventEnvelope(
            event_id="ord-1", event_type="order.created",
            timestamp="now", payload={"total": 100},
        )
        r = client.push("orders", env)
        assert r.status == "ACK"
        assert r.event_id == "ord-1"

    def test_push_with_kwargs(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(
            method="POST", url=PUSH_URL,
            status_code=201,
            json={"status": "ACK", "queue": "orders", "event_id": "ord-2"},
        )
        r = client.push(
            "orders", event_id="ord-2", event_type="order.created",
            payload={"total": 200},
        )
        assert r.status == "ACK"

    def test_push_with_ttl(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(
            method="POST",
            url=f"{BASE_URL}/api/v1/push/orders?max_retries=5&ttl=300",
            status_code=201,
            json={"status": "ACK", "queue": "orders", "event_id": "ord-3"},
        )
        r = client.push("orders", event_id="ord-3", event_type="t", payload={}, ttl=300)
        assert r.status == "ACK"

    def test_push_with_max_retries(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(
            method="POST",
            url=f"{BASE_URL}/api/v1/push/orders?max_retries=3",
            status_code=201,
            json={"status": "ACK", "queue": "orders", "event_id": "ord-4"},
        )
        r = client.push(
            "orders", event_id="ord-4", event_type="t", payload={}, max_retries=3,
        )
        assert r.status == "ACK"

    def test_push_missing_args(self, client: NanoBrokerClient):
        with pytest.raises(ValueError, match="Provide an EventEnvelope or both"):
            client.push("orders")

    def test_push_server_error(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(
            method="POST", url=PUSH_URL,
            status_code=500,
            json={"detail": "Storage Write Error"},
        )
        with pytest.raises(NanoBrokerResponseError) as exc:
            client.push("orders", event_id="x", event_type="t", payload={})
        assert exc.value.status_code == 500


# ------------------------------------------------------------------
# pop
# ------------------------------------------------------------------
class TestPop:
    def test_pop_success(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(method="POST", url=POP_URL, status_code=200, json=MSG_BODY)
        msg = client.pop("orders")
        assert msg is not None
        assert msg.id == 1
        assert msg.event_id == "ord-1"
        assert msg.payload == {"total": 100}

    def test_pop_empty(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(
            method="POST", url=POP_URL, status_code=404, json={"detail": "Queue Empty"},
        )
        msg = client.pop("orders")
        assert msg is None

    def test_pop_custom_visibility(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        url = f"{BASE_URL}/api/v1/queue/orders/pop?visibility_timeout=120"
        httpx_mock.add_response(method="POST", url=url, status_code=404, json={"detail": "Queue Empty"})
        msg = client.pop("orders", visibility_timeout=120)
        assert msg is None


# ------------------------------------------------------------------
# pop_from_pattern
# ------------------------------------------------------------------
class TestPopFromPattern:
    def test_pattern_success(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        url = f"{BASE_URL}/api/v1/queue/pop/like?pattern=ordenes.%&visibility_timeout=30"
        httpx_mock.add_response(
            method="POST", url=url, status_code=200,
            json={**MSG_BODY, "queue_name": "ordenes.nuevas"},
        )
        msg = client.pop_from_pattern("ordenes.%")
        assert msg is not None
        assert isinstance(msg, PatternMessage)
        assert msg.queue_name == "ordenes.nuevas"

    def test_pattern_empty(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        url = f"{BASE_URL}/api/v1/queue/pop/like?pattern=%.error&visibility_timeout=30"
        httpx_mock.add_response(method="POST", url=url, status_code=404, json={"detail": "Queue Empty"})
        msg = client.pop_from_pattern("%.error")
        assert msg is None


# ------------------------------------------------------------------
# ack / nack
# ------------------------------------------------------------------
class TestAck:
    def test_ack_success(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(method="POST", url=ACK_URL, status_code=200, json={"status": "ACK", "id": 1})
        r = client.ack(1)
        assert r.status == "ACK"

    def test_ack_not_found(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        url = f"{BASE_URL}/api/v1/message/999/ack"
        httpx_mock.add_response(method="POST", url=url, status_code=404, json={"detail": "Message Not Found"})
        with pytest.raises(NanoBrokerResponseError) as exc:
            client.ack(999)
        assert exc.value.status_code == 404


class TestNack:
    def test_nack_success(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(
            method="POST", url=NACK_URL, status_code=200,
            json={"status": "NACK", "id": 1, "retry_count": 1, "max_retries": 5},
        )
        r = client.nack(1)
        assert r.status == "NACK"
        assert r.poison_queue is None

    def test_nack_poison(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(
            method="POST", url=NACK_URL, status_code=200,
            json={
                "status": "POISON", "id": 1, "retry_count": 5, "max_retries": 5,
                "poison_queue": "failed_orders",
            },
        )
        r = client.nack(1)
        assert r.status == "POISON"
        assert r.poison_queue == "failed_orders"


# ------------------------------------------------------------------
# peek
# ------------------------------------------------------------------
class TestPeek:
    def test_peek_single(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        base = {"event_id": "e", "event_type": "t", "timestamp": "now", "payload": {}, "retry_count": 0, "max_retries": 5}
        httpx_mock.add_response(
            method="GET",
            url=f"{BASE_URL}/api/v1/queue/orders/peek?limit=1",
            status_code=200,
            json={"id": 1, **base},
        )
        msgs = client.peek("orders")
        assert len(msgs) == 1
        assert msgs[0].id == 1

    def test_peek_multi(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        base = {"event_id": "e", "event_type": "t", "timestamp": "now", "payload": {}, "retry_count": 0, "max_retries": 5}
        httpx_mock.add_response(
            method="GET",
            url=f"{BASE_URL}/api/v1/queue/orders/peek?limit=3",
            status_code=200,
            json={
                "messages": [{"id": 1, **base}, {"id": 2, **base}],
                "count": 2,
            },
        )
        msgs = client.peek("orders", limit=3)
        assert len(msgs) == 2

    def test_peek_empty(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(
            method="GET",
            url=f"{BASE_URL}/api/v1/queue/orders/peek?limit=1",
            status_code=404, json={"detail": "Queue Empty"},
        )
        msgs = client.peek("orders")
        assert msgs == []


# ------------------------------------------------------------------
# count, purge, stats, queues, health
# ------------------------------------------------------------------
class TestCount:
    def test_count(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(
            method="GET", url=f"{BASE_URL}/api/v1/queue/orders/count",
            status_code=200, json={"queue": "orders", "count": 42},
        )
        r = client.count("orders")
        assert r.count == 42


class TestPurge:
    def test_purge(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(
            method="DELETE", url=f"{BASE_URL}/api/v1/system/queue/orders/purge",
            status_code=200, json={"status": "PURGED", "queue": "orders", "deleted": 10},
        )
        r = client.purge("orders")
        assert r.deleted == 10


class TestStats:
    def test_stats(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(
            method="GET", url=f"{BASE_URL}/api/v1/system/stats",
            status_code=200,
            json={
                "engine_status": "ONLINE", "storage_mode": "WAL",
                "metrics": {"total_backlog": 150, "queues": {"a": 100, "b": 50}},
            },
        )
        r = client.stats()
        assert r.engine_status == "ONLINE"
        assert r.metrics.total_backlog == 150


class TestQueues:
    def test_queues(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(
            method="GET", url=f"{BASE_URL}/api/v1/system/queues",
            status_code=200,
            json={"queues": [{"name": "a", "pending": 10}, {"name": "b", "pending": 20}]},
        )
        r = client.queues()
        assert len(r.queues) == 2


class TestHealth:
    def test_health_ok(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(
            method="GET", url=f"{BASE_URL}/health",
            status_code=200, json={"status": "ok", "db_integrity": "ok", "processed_total": 1280},
        )
        h = client.health()
        assert h.status == "ok"

    def test_health_degraded(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(
            method="GET", url=f"{BASE_URL}/health",
            status_code=200,
            json={"status": "degraded", "db_integrity": "*** corruption ***", "processed_total": 42},
        )
        h = client.health()
        assert h.status == "degraded"


# ------------------------------------------------------------------
# consumer
# ------------------------------------------------------------------
class TestConsumer:
    @pytest.mark.httpx_mock(assert_all_requests_were_expected=False)
    def test_consume_ack_on_success(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        ctx = {"called": False}

        def callback(msg: Message):
            ctx["called"] = True

        httpx_mock.add_response(method="POST", url=POP_URL, status_code=200, json=MSG_BODY)
        httpx_mock.add_response(method="POST", url=ACK_URL, status_code=200, json={"status": "ACK", "id": 1})

        with pytest.raises(NanoBrokerTimeoutError):
            client.consume("orders", callback)
        assert ctx["called"]

    @pytest.mark.httpx_mock(assert_all_requests_were_expected=False)
    def test_consume_nack_on_error(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        def callback(msg: Message):
            raise ValueError("processing error")

        httpx_mock.add_response(method="POST", url=POP_URL, status_code=200, json=MSG_BODY)
        httpx_mock.add_response(method="POST", url=NACK_URL, status_code=200, json={"status": "NACK", "id": 1, "retry_count": 1, "max_retries": 5})

        with pytest.raises(NanoBrokerTimeoutError):
            client.consume("orders", callback)

    @pytest.mark.httpx_mock(assert_all_requests_were_expected=False)
    def test_consume_empty_queue(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(
            method="POST", url=POP_URL, status_code=404, json={"detail": "Queue Empty"},
        )

        with pytest.raises(NanoBrokerTimeoutError):
            client.consume("orders", lambda m: None, interval=0.05)


# ------------------------------------------------------------------
# errors
# ------------------------------------------------------------------
class TestErrors:
    def test_connection_error(self):
        with NanoBrokerClient("http://localhost:1", timeout=0.5) as c:
            with pytest.raises(NanoBrokerConnectionError):
                c.pop("orders")

    def test_timeout_error(self, client: NanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_exception(httpx.TimeoutException("timeout"))
        with pytest.raises(NanoBrokerTimeoutError):
            client.pop("orders")


# ------------------------------------------------------------------
# context manager
# ------------------------------------------------------------------
class TestContextManager:
    def test_context_manager(self):
        with NanoBrokerClient(BASE_URL, timeout=5) as c:
            assert isinstance(c, NanoBrokerClient)
