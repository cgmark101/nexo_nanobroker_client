"""Cliente asíncrono para NanoBroker.

Proporciona una interfaz async/await tipada con context manager,
consumer loop automático y manejo de errores para todos los endpoints.
"""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
from typing import Any, NoReturn

import httpx

from .exceptions import (
    NanoBrokerConnectionError,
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
    QueuesResponse,
    StatsResponse,
)


class AsyncNanoBrokerClient:
    """Async client for NanoBroker.

    Versión asíncrona de NanoBrokerClient usando httpx.AsyncClient.
    Todos los métodos deben usarse con await.

    Usage:
        async with AsyncNanoBrokerClient("http://localhost:8000") as broker:
            await broker.push("orders", EventEnvelope(...))
            msg = await broker.pop("orders")
            if msg:
                await broker.ack(msg.id)

    Args:
        base_url: URL base del servidor NanoBroker (e.g. "http://localhost:8000").
        timeout: Timeout en segundos para las peticiones HTTP.
        **kwargs: Argumentos adicionales para httpx.AsyncClient.
    """

    def __init__(
        self,
        base_url: str,
        *,
        timeout: float = 10.0,
        **kwargs: Any,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._client = httpx.AsyncClient(
            base_url=self._base_url,
            timeout=httpx.Timeout(timeout),
            **kwargs,
        )

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------
    async def close(self) -> None:
        """Cierra la conexión HTTP asíncrona y libera los recursos."""
        await self._client.aclose()

    async def __aenter__(self) -> "AsyncNanoBrokerClient":
        """Async context manager entry: retorna la instancia del cliente."""
        return self

    async def __aexit__(self, *args: Any) -> None:
        """Async context manager exit: cierra la conexión HTTP."""
        await self.close()

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------
    @staticmethod
    def _now_iso() -> str:
        """Retorna la fecha/hora actual en formato ISO-8601 (UTC)."""
        return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    def _raise(self, response: httpx.Response) -> NoReturn:
        """Convierte una respuesta HTTP fallida en NanoBrokerResponseError.

        Extrae el detalle del cuerpo de la respuesta cuando es posible.

        Args:
            response: Respuesta HTTP con código de error.

        Raises:
            NanoBrokerResponseError: Siempre.
        """
        detail = ""
        try:
            body = response.json()
            detail = body.get("detail", str(body))
        except Exception:
            detail = response.text or response.reason_phrase or ""
        raise NanoBrokerResponseError(response.status_code, detail)

    async def _handle_request(
        self, method: str, path: str, **kwargs: Any
    ) -> httpx.Response:
        """Ejecuta una petición HTTP asíncrona con manejo de errores.

        Args:
            method: Método HTTP ("GET", "POST", "DELETE").
            path: Ruta del endpoint (relativa a base_url).
            **kwargs: Argumentos adicionales para httpx.AsyncClient.request().

        Returns:
            Respuesta HTTP del servidor.

        Raises:
            NanoBrokerConnectionError: Si no se puede conectar al broker.
            NanoBrokerTimeoutError: Si la petición excede el timeout.
        """
        try:
            r = await self._client.request(method, path, **kwargs)
        except httpx.ConnectError as exc:
            raise NanoBrokerConnectionError(str(exc)) from exc
        except httpx.ConnectTimeout as exc:
            raise NanoBrokerConnectionError(str(exc)) from exc
        except httpx.TimeoutException as exc:
            raise NanoBrokerTimeoutError(str(exc)) from exc
        return r

    # ------------------------------------------------------------------
    # Push
    # ------------------------------------------------------------------
    async def push(
        self,
        queue_name: str,
        envelope: EventEnvelope | None = None,
        *,
        event_id: str | None = None,
        event_type: str | None = None,
        timestamp: str | None = None,
        payload: dict[str, Any] | None = None,
        max_retries: int = 5,
        ttl: int | None = None,
    ) -> PushResponse:
        """Inserta un mensaje en una cola. Crea la cola si no existe.

        Dos modos de uso:
        1. Pasando un objeto EventEnvelope directamente.
        2. Pasando event_id y event_type como kwargs (timestamp y payload opcionales).

        Args:
            queue_name: Nombre de la cola (se crea si no existe).
            envelope: Objeto EventEnvelope completo (alternativa a kwargs).
            event_id: Identificador único del mensaje.
            event_type: Etiqueta semántica para el consumidor.
            timestamp: ISO-8601 de creación. Por defecto: UTC actual.
            payload: Datos de negocio. Por defecto: {}.
            max_retries: Máximo de reintentos antes de poison queue.
            ttl: Time-to-live en segundos. None = sin expiración.

        Returns:
            PushResponse con confirmación del broker.

        Raises:
            ValueError: Si no se provee envelope ni event_id/event_type.
            NanoBrokerConnectionError: Error de conexión.
            NanoBrokerTimeoutError: Timeout agotado.
            NanoBrokerResponseError: Error del servidor.
        """
        if envelope is None:
            if event_id is None or event_type is None:
                raise ValueError(
                    "Provide an EventEnvelope or both event_id and event_type"
                )
            envelope = EventEnvelope(
                event_id=event_id,
                event_type=event_type,
                timestamp=timestamp or self._now_iso(),
                payload=payload or {},
            )

        params: dict[str, Any] = {"max_retries": max_retries}
        if ttl is not None:
            params["ttl"] = ttl

        r = await self._handle_request(
            "POST",
            f"/api/v1/push/{queue_name}",
            json=envelope.model_dump(),
            params=params,
        )
        if r.status_code == 201:
            return PushResponse(**r.json())
        self._raise(r)

    # ------------------------------------------------------------------
    # Pop
    # ------------------------------------------------------------------
    async def pop(
        self,
        queue_name: str,
        *,
        visibility_timeout: int = 30,
    ) -> Message | None:
        """Consume el mensaje más antiguo de la cola (no destructivo).

        El mensaje queda invisible durante visibility_timeout segundos.
        Debe enviarse ack explícito para eliminarlo o nack para reintentarlo.

        Args:
            queue_name: Nombre de la cola.
            visibility_timeout: Segundos antes de que el mensaje reaparezca.

        Returns:
            Message si hay mensajes disponibles, None si la cola está vacía.

        Raises:
            NanoBrokerConnectionError: Error de conexión.
            NanoBrokerTimeoutError: Timeout agotado.
            NanoBrokerResponseError: Error del servidor.
        """
        r = await self._handle_request(
            "POST",
            f"/api/v1/queue/{queue_name}/pop",
            params={"visibility_timeout": visibility_timeout},
        )
        if r.status_code == 200:
            return Message(**r.json())
        if r.status_code == 404:
            return None
        self._raise(r)

    # ------------------------------------------------------------------
    # Pop by pattern
    # ------------------------------------------------------------------
    async def pop_from_pattern(
        self,
        pattern: str,
        *,
        visibility_timeout: int = 30,
    ) -> PatternMessage | None:
        """Consume el mensaje más antiguo de cualquier cola que coincida con un patrón.

        El patrón usa sintaxis SQL LIKE: "%" para múltiples caracteres, "_" para uno solo.

        Args:
            pattern: Patrón SQL LIKE (e.g. "ordenes.%", "%.error", "%").
            visibility_timeout: Segundos antes de que el mensaje reaparezca.

        Returns:
            PatternMessage si hay mensajes disponibles, None si no hay coincidencias.

        Raises:
            NanoBrokerConnectionError: Error de conexión.
            NanoBrokerTimeoutError: Timeout agotado.
            NanoBrokerResponseError: Error del servidor.
        """
        r = await self._handle_request(
            "POST",
            "/api/v1/queue/pop/like",
            params={"pattern": pattern, "visibility_timeout": visibility_timeout},
        )
        if r.status_code == 200:
            return PatternMessage(**r.json())
        if r.status_code == 404:
            return None
        self._raise(r)

    # ------------------------------------------------------------------
    # Ack / Nack
    # ------------------------------------------------------------------
    async def ack(self, message_id: int) -> AckResponse:
        """Confirma procesamiento exitoso de un mensaje.

        Elimina el mensaje de la cola permanentemente.

        Args:
            message_id: ID numérico del mensaje (del campo Message.id).

        Returns:
            AckResponse con confirmación.

        Raises:
            NanoBrokerNotFoundError: Si el message_id no existe.
            NanoBrokerConnectionError: Error de conexión.
            NanoBrokerTimeoutError: Timeout agotado.
        """
        r = await self._handle_request("POST", f"/api/v1/message/{message_id}/ack")
        if r.status_code == 200:
            return AckResponse(**r.json())
        self._raise(r)

    async def nack(self, message_id: int) -> NackResponse:
        """Rechaza un mensaje para reintentarlo o moverlo a poison queue.

        Si retry_count < max_retries: el mensaje se pone visible de nuevo.
        Si retry_count >= max_retries: se mueve a la cola "failed_<queue_name>".

        Args:
            message_id: ID numérico del mensaje (del campo Message.id).

        Returns:
            NackResponse con estado "NACK" o "POISON".

        Raises:
            NanoBrokerNotFoundError: Si el message_id no existe.
            NanoBrokerConnectionError: Error de conexión.
            NanoBrokerTimeoutError: Timeout agotado.
        """
        r = await self._handle_request("POST", f"/api/v1/message/{message_id}/nack")
        if r.status_code == 200:
            return NackResponse(**r.json())
        self._raise(r)

    # ------------------------------------------------------------------
    # Peek
    # ------------------------------------------------------------------
    async def peek(
        self,
        queue_name: str,
        *,
        limit: int = 1,
    ) -> list[Message]:
        """Inspecciona mensajes sin consumirlos (no destructivo).

        Args:
            queue_name: Nombre de la cola.
            limit: Cantidad de mensajes a inspeccionar (default 1).

        Returns:
            Lista de mensajes. Vacía si la cola no tiene mensajes.

        Raises:
            NanoBrokerConnectionError: Error de conexión.
            NanoBrokerTimeoutError: Timeout agotado.
            NanoBrokerResponseError: Error del servidor.
        """
        r = await self._handle_request(
            "GET",
            f"/api/v1/queue/{queue_name}/peek",
            params={"limit": limit},
        )
        if r.status_code == 200:
            if limit == 1:
                return [Message(**r.json())]
            result = PeekResult(**r.json())
            return result.messages
        if r.status_code == 404:
            return []
        self._raise(r)

    # ------------------------------------------------------------------
    # Count
    # ------------------------------------------------------------------
    async def count(self, queue_name: str) -> CountResponse:
        """Retorna la cantidad de mensajes pendientes en una cola.

        Args:
            queue_name: Nombre de la cola.

        Returns:
            CountResponse con el conteo.

        Raises:
            NanoBrokerConnectionError: Error de conexión.
            NanoBrokerTimeoutError: Timeout agotado.
            NanoBrokerResponseError: Error del servidor.
        """
        r = await self._handle_request("GET", f"/api/v1/queue/{queue_name}/count")
        if r.status_code == 200:
            return CountResponse(**r.json())
        self._raise(r)

    # ------------------------------------------------------------------
    # Purge
    # ------------------------------------------------------------------
    async def purge(self, queue_name: str) -> PurgeResponse:
        """Elimina todos los mensajes de una cola (operación irreversible).

        Args:
            queue_name: Nombre de la cola a vaciar.

        Returns:
            PurgeResponse con cantidad de mensajes eliminados.

        Raises:
            NanoBrokerConnectionError: Error de conexión.
            NanoBrokerTimeoutError: Timeout agotado.
            NanoBrokerResponseError: Error del servidor.
        """
        r = await self._handle_request(
            "DELETE",
            f"/api/v1/system/queue/{queue_name}/purge",
        )
        if r.status_code == 200:
            return PurgeResponse(**r.json())
        self._raise(r)

    # ------------------------------------------------------------------
    # Stats
    # ------------------------------------------------------------------
    async def stats(self) -> StatsResponse:
        """Retorna estadísticas globales del broker (backlog por cola).

        Returns:
            StatsResponse con backlog total y desglose por cola.

        Raises:
            NanoBrokerConnectionError: Error de conexión.
            NanoBrokerTimeoutError: Timeout agotado.
            NanoBrokerResponseError: Error del servidor.
        """
        r = await self._handle_request("GET", "/api/v1/system/stats")
        if r.status_code == 200:
            return StatsResponse(**r.json())
        self._raise(r)

    # ------------------------------------------------------------------
    # Queues
    # ------------------------------------------------------------------
    async def queues(self) -> QueuesResponse:
        """Lista todas las colas que tienen al menos un mensaje pendiente.

        Returns:
            QueuesResponse con lista de colas activas.

        Raises:
            NanoBrokerConnectionError: Error de conexión.
            NanoBrokerTimeoutError: Timeout agotado.
            NanoBrokerResponseError: Error del servidor.
        """
        r = await self._handle_request("GET", "/api/v1/system/queues")
        if r.status_code == 200:
            return QueuesResponse(**r.json())
        self._raise(r)

    # ------------------------------------------------------------------
    # Health
    # ------------------------------------------------------------------
    async def health(self) -> HealthResponse:
        """Verifica el estado del servicio y la integridad de la base de datos.

        Returns:
            HealthResponse con estado, integridad y métricas.

        Raises:
            NanoBrokerConnectionError: Error de conexión.
            NanoBrokerTimeoutError: Timeout agotado.
            NanoBrokerResponseError: Error del servidor.
        """
        r = await self._handle_request("GET", "/health")
        if r.status_code == 200:
            return HealthResponse(**r.json())
        self._raise(r)

    # ------------------------------------------------------------------
    # Consumer (async short-polling loop)
    # ------------------------------------------------------------------
    async def consume(
        self,
        queue_name: str,
        callback: Callable[[Message], Awaitable[None]],
        *,
        interval: float = 1.0,
        visibility_timeout: int = 30,
    ) -> None:
        """Bucle infinito de short-polling asíncrono con ack/nack automático.

        Internamente ejecuta: await pop() -> await callback() -> await ack().
        Si el callback lanza una excepción, ejecuta await nack() automáticamente.

        Args:
            queue_name: Cola a consumir.
            callback: Coroutine que procesa cada mensaje. Si lanza excepción → nack.
            interval: Segundos de espera entre polls cuando la cola está vacía.
            visibility_timeout: Segundos de visibilidad del mensaje.
        """
        while True:
            msg = await self.pop(queue_name, visibility_timeout=visibility_timeout)
            if msg is None:
                await asyncio.sleep(interval)
                continue
            try:
                await callback(msg)
                await self.ack(msg.id)
            except Exception:
                await self.nack(msg.id)

    async def consume_from_pattern(
        self,
        pattern: str,
        callback: Callable[[PatternMessage], Awaitable[None]],
        *,
        interval: float = 1.0,
        visibility_timeout: int = 30,
    ) -> None:
        """Bucle infinito de short-polling asíncrono sobre colas que coinciden con un patrón.

        Similar a consume() pero usando pop_from_pattern().
        El callback recibe un PatternMessage que incluye queue_name.

        Args:
            pattern: Patrón SQL LIKE (e.g. "ordenes.%", "%.error").
            callback: Coroutine que procesa cada mensaje. Si lanza excepción → nack.
            interval: Segundos de espera entre polls cuando no hay mensajes.
            visibility_timeout: Segundos de visibilidad del mensaje.
        """
        while True:
            msg = await self.pop_from_pattern(
                pattern, visibility_timeout=visibility_timeout
            )
            if msg is None:
                await asyncio.sleep(interval)
                continue
            try:
                await callback(msg)
                await self.ack(msg.id)
            except Exception:
                await self.nack(msg.id)
