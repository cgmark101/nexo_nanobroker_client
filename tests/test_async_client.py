import httpx
import pytest
from pytest_httpx import HTTPXMock

from nanobroker import (
    AsyncNanoBrokerClient,
    EventEnvelope,
    Message,
    NanoBrokerConnectionError,
    NanoBrokerTimeoutError,
)

BASE_URL = "http://localhost:8000"

PUSH_URL = f"{BASE_URL}/api/v1/push/orders?max_retries=5"
POP_URL = f"{BASE_URL}/api/v1/queue/orders/pop?visibility_timeout=30"
ACK_URL = f"{BASE_URL}/api/v1/message/1/ack"
NACK_URL = f"{BASE_URL}/api/v1/message/1/nack"
MSG_BODY = {
    "id": 1,
    "event_id": "ord-1",
    "event_type": "order.created",
    "timestamp": "now",
    "payload": {},
    "retry_count": 0,
    "max_retries": 5,
}


@pytest.fixture
async def client():
    async with AsyncNanoBrokerClient(BASE_URL, timeout=5) as c:
        yield c


@pytest.mark.asyncio
class TestAsyncPush:
    async def test_push_with_envelope(self, client: AsyncNanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(method="POST", url=PUSH_URL, status_code=201, json={"status": "ACK", "queue": "orders", "event_id": "ord-1"})
        env = EventEnvelope(event_id="ord-1", event_type="order.created", timestamp="now", payload={})
        r = await client.push("orders", env)
        assert r.status == "ACK"

    async def test_push_with_kwargs(self, client: AsyncNanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(method="POST", url=PUSH_URL, status_code=201, json={"status": "ACK", "queue": "orders", "event_id": "ord-2"})
        r = await client.push("orders", event_id="ord-2", event_type="t", payload={})
        assert r.status == "ACK"


@pytest.mark.asyncio
class TestAsyncPop:
    async def test_pop_success(self, client: AsyncNanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(method="POST", url=POP_URL, status_code=200, json=MSG_BODY)
        msg = await client.pop("orders")
        assert msg is not None
        assert msg.id == 1

    async def test_pop_empty(self, client: AsyncNanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(method="POST", url=POP_URL, status_code=404, json={"detail": "Queue Empty"})
        msg = await client.pop("orders")
        assert msg is None


@pytest.mark.asyncio
class TestAsyncPattern:
    async def test_pattern_success(self, client: AsyncNanoBrokerClient, httpx_mock: HTTPXMock):
        url = f"{BASE_URL}/api/v1/queue/pop/like?pattern=ordenes.%25&visibility_timeout=30"
        httpx_mock.add_response(method="POST", url=url, status_code=200, json={**MSG_BODY, "queue_name": "ordenes.nuevas"})
        msg = await client.pop_from_pattern("ordenes.%")
        assert msg is not None
        assert msg.queue_name == "ordenes.nuevas"


@pytest.mark.asyncio
class TestAsyncAckNack:
    async def test_ack(self, client: AsyncNanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(method="POST", url=ACK_URL, status_code=200, json={"status": "ACK", "id": 1})
        r = await client.ack(1)
        assert r.status == "ACK"

    async def test_nack(self, client: AsyncNanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(method="POST", url=NACK_URL, status_code=200, json={"status": "NACK", "id": 1, "retry_count": 1, "max_retries": 5})
        r = await client.nack(1)
        assert r.status == "NACK"


@pytest.mark.asyncio
class TestAsyncPeek:
    async def test_peek_single(self, client: AsyncNanoBrokerClient, httpx_mock: HTTPXMock):
        base = {"event_id": "e", "event_type": "t", "timestamp": "now", "payload": {}, "retry_count": 0, "max_retries": 5}
        httpx_mock.add_response(method="GET", url=f"{BASE_URL}/api/v1/queue/orders/peek?limit=1", status_code=200, json={"id": 1, **base})
        msgs = await client.peek("orders")
        assert len(msgs) == 1

    async def test_peek_multi(self, client: AsyncNanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(method="GET", url=f"{BASE_URL}/api/v1/queue/orders/peek?limit=3", status_code=200, json={"messages": [], "count": 0})
        msgs = await client.peek("orders", limit=3)
        assert msgs == []


@pytest.mark.asyncio
class TestAsyncStatsHealth:
    async def test_stats(self, client: AsyncNanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(method="GET", url=f"{BASE_URL}/api/v1/system/stats", status_code=200, json={"engine_status": "ONLINE", "storage_mode": "WAL", "metrics": {"total_backlog": 0, "queues": {}}})
        r = await client.stats()
        assert r.engine_status == "ONLINE"

    async def test_health(self, client: AsyncNanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_response(method="GET", url=f"{BASE_URL}/health", status_code=200, json={"status": "ok", "db_integrity": "ok", "processed_total": 0})
        h = await client.health()
        assert h.status == "ok"


@pytest.mark.asyncio
class TestAsyncConsumer:
    @pytest.mark.httpx_mock(assert_all_requests_were_expected=False)
    async def test_consume_ack(self, client: AsyncNanoBrokerClient, httpx_mock: HTTPXMock):
        ctx = {"called": False}

        async def callback(msg: Message):
            ctx["called"] = True

        httpx_mock.add_response(method="POST", url=POP_URL, status_code=200, json=MSG_BODY)
        httpx_mock.add_response(method="POST", url=ACK_URL, status_code=200, json={"status": "ACK", "id": 1})

        with pytest.raises(NanoBrokerTimeoutError):
            await client.consume("orders", callback)
        assert ctx["called"]

    @pytest.mark.httpx_mock(assert_all_requests_were_expected=False)
    async def test_consume_nack_on_error(
        self, client: AsyncNanoBrokerClient, httpx_mock: HTTPXMock,
    ):
        async def callback(msg: Message):
            raise ValueError("error")

        httpx_mock.add_response(method="POST", url=POP_URL, status_code=200, json=MSG_BODY)
        httpx_mock.add_response(method="POST", url=NACK_URL, status_code=200, json={"status": "NACK", "id": 1, "retry_count": 1, "max_retries": 5})

        with pytest.raises(NanoBrokerTimeoutError):
            await client.consume("orders", callback)


@pytest.mark.asyncio
class TestAsyncErrors:
    async def test_connection_error(self):
        async with AsyncNanoBrokerClient("http://localhost:1", timeout=0.5) as c:
            with pytest.raises(NanoBrokerConnectionError):
                await c.pop("orders")

    async def test_timeout_error(self, client: AsyncNanoBrokerClient, httpx_mock: HTTPXMock):
        httpx_mock.add_exception(httpx.TimeoutException("timeout"))
        with pytest.raises(NanoBrokerTimeoutError):
            await client.pop("orders")


@pytest.mark.asyncio
class TestAsyncContextManager:
    async def test_context_manager(self):
        async with AsyncNanoBrokerClient(BASE_URL, timeout=5) as c:
            assert isinstance(c, AsyncNanoBrokerClient)
