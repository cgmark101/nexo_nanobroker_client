"""Jerarquía de excepciones para el cliente de NanoBroker.

Todas las excepciones heredan de NanoBrokerError para facilitar
el manejo genérico de errores.
"""


class NanoBrokerError(Exception):
    """Base exception for all NanoBroker client errors."""


class NanoBrokerConnectionError(NanoBrokerError):
    """Could not connect to the broker.

    Ocurre cuando el cliente no puede establecer conexión
    con el servidor de NanoBroker.
    """


class NanoBrokerTimeoutError(NanoBrokerError):
    """Request to the broker timed out.

    Ocurre cuando una petición HTTP excede el tiempo de espera
    configurado en el cliente.
    """


class NanoBrokerResponseError(NanoBrokerError):
    """The broker returned an unexpected status code.

    Attributes:
        status_code: Código HTTP de la respuesta.
        detail: Detalle del error devuelto por el broker.
    """

    def __init__(self, status_code: int, detail: str = "") -> None:
        self.status_code = status_code
        self.detail = detail
        super().__init__(f"HTTP {status_code}: {detail}")


class NanoBrokerQueueEmpty(NanoBrokerResponseError):  # noqa: N818
    """The queue is empty.

    Deprecated: usar el retorno None de pop() en lugar de capturar
    esta excepción.
    """

    def __init__(self) -> None:
        super().__init__(status_code=404, detail="Queue Empty")


class NanoBrokerNotFoundError(NanoBrokerResponseError):
    """Resource not found.

    Ocurre al intentar ack/nack un message_id que no existe.
    """

    def __init__(self, detail: str = "Not Found") -> None:
        super().__init__(status_code=404, detail=detail)
