"""Modelos Pydantic para las estructuras de datos de NanoBroker.

Define los tipos de request y response utilizados por el cliente
para interactuar con el broker de mensajería.
"""

from typing import Any

from pydantic import BaseModel


class EventEnvelope(BaseModel):
    """Envoltorio del mensaje enviado al hacer push.

    Attributes:
        event_id: Identificador único del mensaje (lo define el productor).
        event_type: Etiqueta semántica para el consumidor (e.g. "order.created").
        timestamp: ISO-8601 de creación del mensaje.
        payload: Datos de negocio. El broker no lo inspecciona.
    """
    event_id: str
    event_type: str
    timestamp: str
    payload: dict[str, Any]


class Message(BaseModel):
    """Mensaje devuelto por el broker al hacer pop o peek.

    Incluye metadatos de control como reintentos y visibilidad.

    Attributes:
        id: Identificador numérico del mensaje en la cola (usado para ack/nack).
        event_id: Identificador único original del mensaje.
        event_type: Etiqueta semántica.
        timestamp: ISO-8601 de creación.
        payload: Datos de negocio.
        retry_count: Número de veces que se ha intentado procesar.
        max_retries: Máximo de reintentos antes de pasar a cola de poison.
    """
    id: int
    event_id: str
    event_type: str
    timestamp: str
    payload: dict[str, Any]
    retry_count: int
    max_retries: int


class PatternMessage(Message):
    """Mensaje devuelto al hacer pop por patrón wildcard.

    Extiende Message con el nombre de la cola de origen.

    Attributes:
        queue_name: Nombre de la cola de donde se extrajo el mensaje.
    """
    queue_name: str


class PushResponse(BaseModel):
    """Respuesta del broker tras insertar un mensaje exitosamente.

    Attributes:
        status: "ACK" indicando confirmación.
        queue: Nombre de la cola donde se insertó.
        event_id: Identificador único del mensaje insertado.
    """
    status: str
    queue: str
    event_id: str


class CountResponse(BaseModel):
    """Respuesta con el conteo de mensajes de una cola.

    Attributes:
        queue: Nombre de la cola consultada.
        count: Cantidad de mensajes pendientes.
    """
    queue: str
    count: int


class PurgeResponse(BaseModel):
    """Respuesta tras purgar (vaciar) una cola.

    Attributes:
        status: "PURGED" indicando que se completó el purge.
        queue: Nombre de la cola purgada.
        deleted: Número de mensajes eliminados.
    """
    status: str
    queue: str
    deleted: int


class AckResponse(BaseModel):
    """Respuesta del broker al confirmar un mensaje (ack).

    Attributes:
        status: "ACK" indicando confirmación exitosa.
        id: Identificador del mensaje confirmado.
    """
    status: str
    id: int


class NackResponse(BaseModel):
    """Respuesta del broker al rechazar un mensaje (nack).

    Attributes:
        status: "NACK" si se reintentará, "POISON" si se movió a la cola de poison.
        id: Identificador del mensaje rechazado.
        retry_count: Número actual de reintentos.
        max_retries: Máximo de reintentos configurado.
        poison_queue: Nombre de la cola de poison (solo si status == "POISON").
    """
    status: str
    id: int
    retry_count: int
    max_retries: int
    poison_queue: str | None = None


class QueueInfo(BaseModel):
    """Información de una cola activa en el sistema.

    Attributes:
        name: Nombre de la cola.
        pending: Cantidad de mensajes pendientes.
    """
    name: str
    pending: int


class QueuesResponse(BaseModel):
    """Respuesta con la lista de colas activas.

    Attributes:
        queues: Lista de colas con mensajes pendientes.
    """
    queues: list[QueueInfo]


class StatsMetrics(BaseModel):
    """Métricas de backlog del broker.

    Attributes:
        total_backlog: Suma total de mensajes en todas las colas.
        queues: Diccionario con nombre de cola y su cantidad de mensajes.
    """
    total_backlog: int
    queues: dict[str, int]


class StatsResponse(BaseModel):
    """Respuesta con estadísticas globales del broker.

    Attributes:
        engine_status: Estado del motor ("ONLINE", "DEGRADED", etc.).
        storage_mode: Modo de almacenamiento (e.g. "WAL").
        metrics: Métricas detalladas de backlog.
    """
    engine_status: str
    storage_mode: str
    metrics: StatsMetrics


class HealthResponse(BaseModel):
    """Respuesta del health check del broker.

    Attributes:
        status: Estado general ("ok", "degraded").
        db_integrity: Resultado de PRAGMA quick_check ("ok" o descripción del error).
        processed_total: Contador de mensajes procesados desde el inicio del proceso.
    """
    status: str
    db_integrity: str
    processed_total: int


class PeekResult(BaseModel):
    """Respuesta del endpoint peek con múltiples mensajes.

    Attributes:
        messages: Lista de mensajes inspeccionados.
        count: Cantidad de mensajes devueltos.
    """
    messages: list[Message]
    count: int
