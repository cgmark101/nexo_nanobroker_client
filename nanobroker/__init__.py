"""Cliente Python con tipado estático para NanoBroker.

NanoBroker es un broker de mensajería universal vía HTTP con colas FIFO
persistentes en SQLite WAL. Esta librería proporciona:

- NanoBrokerClient: cliente síncrono con context manager.
- AsyncNanoBrokerClient: cliente asíncrono (async/await).
- Modelos Pydantic para todas las estructuras de request/response.
- Jerarquía de excepciones tipadas.
- Consumer loop automático con ack/nack.
"""

from .async_client import AsyncNanoBrokerClient
from .client import NanoBrokerClient
from .exceptions import (
    NanoBrokerConnectionError,
    NanoBrokerError,
    NanoBrokerNotFoundError,
    NanoBrokerQueueEmpty,
    NanoBrokerResponseError,
    NanoBrokerTimeoutError,
)
from .models import (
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

__all__ = [
    "AckResponse",
    "AsyncNanoBrokerClient",
    "CountResponse",
    "EventEnvelope",
    "HealthResponse",
    "Message",
    "NackResponse",
    "NanoBrokerClient",
    "NanoBrokerConnectionError",
    "NanoBrokerError",
    "NanoBrokerNotFoundError",
    "NanoBrokerQueueEmpty",
    "NanoBrokerResponseError",
    "NanoBrokerTimeoutError",
    "PatternMessage",
    "PeekResult",
    "PurgeResponse",
    "PushResponse",
    "QueueInfo",
    "QueuesResponse",
    "StatsMetrics",
    "StatsResponse",
]
