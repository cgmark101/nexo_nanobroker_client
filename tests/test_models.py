import pytest
from pydantic import ValidationError

from nanobroker import (
    AckResponse,
    CountResponse,
    EventEnvelope,
    HealthResponse,
    Message,
    NackResponse,
    PatternMessage,
    PeekResult,
    PurgeResponse,
    PushResponse,
    QueueInfo,
    QueuesResponse,
    StatsMetrics,
    StatsResponse,
)


class TestEventEnvelope:
    def test_minimal(self):
        e = EventEnvelope(event_id="a", event_type="b", timestamp="c", payload={})
        assert e.event_id == "a"
        assert e.event_type == "b"

    def test_missing_required(self):
        with pytest.raises(ValidationError):
            EventEnvelope(event_id="a", timestamp="c", payload={})


class TestMessage:
    def test_full_message(self):
        m = Message(
            id=1,
            event_id="e1",
            event_type="order.created",
            timestamp="2026-01-01T00:00:00Z",
            payload={"total": 100},
            retry_count=0,
            max_retries=5,
        )
        assert m.id == 1
        assert m.retry_count == 0
        assert m.max_retries == 5
        assert m.payload == {"total": 100}

    def test_from_dict(self):
        data = {
            "id": 42,
            "event_id": "e2",
            "event_type": "test",
            "timestamp": "now",
            "payload": {"key": "val"},
            "retry_count": 2,
            "max_retries": 3,
        }
        m = Message.model_validate(data)
        assert m.id == 42
        assert m.retry_count == 2


class TestPatternMessage:
    def test_inherits_message_and_queue(self):
        pm = PatternMessage(
            id=1,
            event_id="e1",
            event_type="t",
            timestamp="now",
            payload={},
            retry_count=0,
            max_retries=5,
            queue_name="orders.new",
        )
        assert pm.queue_name == "orders.new"
        assert isinstance(pm, Message)


class TestPushResponse:
    def test_response(self):
        r = PushResponse(status="ACK", queue="cola", event_id="id-1")
        assert r.status == "ACK"
        assert r.queue == "cola"


class TestCountResponse:
    def test_response(self):
        r = CountResponse(queue="cola", count=42)
        assert r.count == 42


class TestPurgeResponse:
    def test_response(self):
        r = PurgeResponse(status="PURGED", queue="cola", deleted=10)
        assert r.deleted == 10


class TestAckResponse:
    def test_response(self):
        r = AckResponse(status="ACK", id=1)
        assert r.id == 1


class TestNackResponse:
    def test_nack(self):
        r = NackResponse(status="NACK", id=1, retry_count=1, max_retries=5)
        assert r.poison_queue is None

    def test_poison(self):
        r = NackResponse(
            status="POISON", id=1, retry_count=5, max_retries=5,
            poison_queue="failed_orders",
        )
        assert r.poison_queue == "failed_orders"


class TestQueueInfo:
    def test_info(self):
        q = QueueInfo(name="cola", pending=10)
        assert q.name == "cola"


class TestQueuesResponse:
    def test_response(self):
        r = QueuesResponse(queues=[QueueInfo(name="a", pending=1)])
        assert len(r.queues) == 1


class TestStatsMetrics:
    def test_metrics(self):
        m = StatsMetrics(total_backlog=100, queues={"a": 50, "b": 50})
        assert m.total_backlog == 100


class TestStatsResponse:
    def test_response(self):
        metrics = StatsMetrics(total_backlog=100, queues={"a": 100})
        r = StatsResponse(engine_status="ONLINE", storage_mode="WAL", metrics=metrics)
        assert r.engine_status == "ONLINE"


class TestHealthResponse:
    def test_ok(self):
        h = HealthResponse(status="ok", db_integrity="ok", processed_total=1280)
        assert h.status == "ok"

    def test_degraded(self):
        h = HealthResponse(status="degraded", db_integrity="*** db error ***", processed_total=42)
        assert h.status == "degraded"


class TestPeekResult:
    def test_result(self):
        msg = Message(
            id=1, event_id="e1", event_type="t", timestamp="now",
            payload={}, retry_count=0, max_retries=5,
        )
        r = PeekResult(messages=[msg], count=1)
        assert r.count == 1
