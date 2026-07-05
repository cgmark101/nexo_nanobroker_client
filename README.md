# NanoBroker Client

Cliente Python con tipado estático para [NanoBroker](https://github.com/cgmark101/nexo_nanobroker), el broker de mensajería universal vía HTTP con colas FIFO persistentes en SQLite WAL.

---

## Instalación

### Desde GitHub (recomendado)

```bash
pip install git+https://github.com/cgmark101/nexo_nanobroker_client.git
```

Para una versión específica:

```bash
pip install git+https://github.com/cgmark101/nexo_nanobroker_client.git@v0.1.0
```

### En requirements.txt

```
nanobroker @ git+https://github.com/cgmark101/nexo_nanobroker_client.git
```

### Local (desarrollo)

```bash
git clone https://github.com/cgmark101/nexo_nanobroker_client.git
cd nexo_nanobroker_client
pip install -e .
```

Dependencias: `httpx` y `pydantic` (compatibles Python >= 3.10).

---

## Uso rápido

```python
from nanobroker import NanoBrokerClient, EventEnvelope

broker = NanoBrokerClient("http://localhost:8000")

# Push
broker.push("orders", event_id="ord-1", event_type="order.created", payload={"total": 150})
broker.push("orders", EventEnvelope(event_id="ord-2", event_type="order.created", timestamp="2026-07-04T12:00:00Z", payload={"total": 200}))

# Pop + ack
msg = broker.pop("orders")
if msg:
    print(f"Procesando: {msg.event_id}")
    broker.ack(msg.id)  # o broker.nack(msg.id) para reintentar

broker.close()
```

---

## Referencia de la API

### `NanoBrokerClient(base_url, *, timeout=10, **kwargs)`

Cliente síncrono. Acepta argumentos adicionales de `httpx.Client`.

```python
broker = NanoBrokerClient("http://localhost:8000", timeout=15.0)
```

Soporta context manager:

```python
with NanoBrokerClient("http://localhost:8000") as broker:
    broker.push("cola", event_id="x", event_type="t", payload={})
```

---

### `push(queue_name, envelope=None, *, event_id, event_type, timestamp, payload, max_retries=5, ttl=None) -> PushResponse`

Inserta un mensaje en la cola. Dos modos de uso:

```python
# Con objeto EventEnvelope
env = EventEnvelope(event_id="id-1", event_type="order.created", timestamp="...", payload={"total": 100})
broker.push("orders", env)

# Con kwargs directos
broker.push("orders", event_id="id-1", event_type="order.created", payload={"total": 100})

# Con TTL (expira en 300 segundos)
broker.push("alerts", event_id="id-1", event_type="sensor.alert", payload={"temp": 99}, ttl=300)

# Con reintentos personalizados
broker.push("orders", event_id="id-1", event_type="order.created", payload={}, max_retries=3)
```

Retorna `PushResponse(status="ACK", queue="orders", event_id="id-1")`.

---

### `pop(queue_name, *, visibility_timeout=30) -> Message | None`

Consume el mensaje más antiguo. Si la cola está vacía retorna `None`.

```python
msg = broker.pop("orders")
if msg:
    print(f"ID: {msg.id}, type: {msg.event_type}, retry: {msg.retry_count}/{msg.max_retries}")
    broker.ack(msg.id)
```

`Message` tiene los campos: `id`, `event_id`, `event_type`, `timestamp`, `payload`, `retry_count`, `max_retries`.

---

### `pop_from_pattern(pattern, *, visibility_timeout=30) -> PatternMessage | None`

Consume de cualquier cola que coincida con un patrón SQL `LIKE`.

```python
msg = broker.pop_from_pattern("ordenes.%")
if msg:
    print(f"De cola {msg.queue_name}: {msg.event_id}")
    broker.ack(msg.id)
```

Retorna `PatternMessage` que extiende `Message` con el campo adicional `queue_name`.

---

### `ack(message_id) -> AckResponse`

Confirma procesamiento exitoso. Elimina el mensaje de la cola.

```python
broker.ack(msg.id)
```

---

### `nack(message_id) -> NackResponse`

Rechaza el mensaje. Si no ha agotado reintentos se pone visible de nuevo; si los agotó se mueve a la cola `failed_*`.

```python
resp = broker.nack(msg.id)
if resp.status == "POISON":
    print(f"Mensaje movido a {resp.poison_queue}")
```

---

### `peek(queue_name, *, limit=1) -> list[Message]`

Inspecciona mensajes sin consumirlos.

```python
# El último mensaje
last = broker.peek("orders")[0]

# Los 10 más antiguos
msgs = broker.peek("orders", limit=10)
for m in msgs:
    print(m.event_id, m.payload)
```

Retorna siempre una lista (vacía si la cola no tiene mensajes).

---

### `count(queue_name) -> CountResponse`

Cantidad de mensajes en la cola.

```python
res = broker.count("orders")
print(res.count)  # 42
```

---

### `purge(queue_name) -> PurgeResponse`

Elimina todos los mensajes de la cola.

```python
res = broker.purge("orders")
print(f"Eliminados: {res.deleted}")
```

---

### `stats() -> StatsResponse`

Backlog global del broker.

```python
stats = broker.stats()
print(f"Total backlog: {stats.metrics.total_backlog}")
for queue, count in stats.metrics.queues.items():
    print(f"  {queue}: {count}")
```

---

### `queues() -> QueuesResponse`

Lista todas las colas con mensajes pendientes.

```python
queues = broker.queues()
for q in queues.queues:
    print(f"{q.name}: {q.pending}")
```

---

### `health() -> HealthResponse`

Estado del servicio e integridad de la base de datos.

```python
h = broker.health()
print(h.status, h.db_integrity, h.processed_total)
```

---

## Consumer loop automático

La librería incluye un bucle de short-polling que maneja automáticamente el pop + process + ack/nack:

### Síncrono

```python
def process(msg):
    print(f"Procesando orden {msg.event_id}: {msg.payload}")

broker.consume("orders", process)
```

Con patrón wildcard:

```python
broker.consume_from_pattern("ordenes.%", process)
```

### Async

```python
import asyncio
from nanobroker import AsyncNanoBrokerClient

async def process(msg):
    print(f"Procesando: {msg.event_id}")

async def main():
    async with AsyncNanoBrokerClient("http://localhost:8000") as broker:
        await broker.consume("orders", process)

asyncio.run(main())
```

**Importante:** Si el callback lanza una excepción, el cliente hace `nack` automáticamente. Si el callback retorna sin errores, hace `ack`.

```python
def process(msg):
    if msg.payload.get("total", 0) < 0:
        raise ValueError("Total negativo")  # → nack
    else:
        print(f"OK: {msg.event_id}")  # → ack
```

---

## Cliente asíncrono

`AsyncNanoBrokerClient` tiene la misma interfaz que `NanoBrokerClient` pero todos los métodos son `async`.

```python
from nanobroker import AsyncNanoBrokerClient

async def main():
    async with AsyncNanoBrokerClient("http://localhost:8000") as broker:
        # Push
        await broker.push("orders", event_id="ord-1", event_type="order.created", payload={})

        # Pop
        msg = await broker.pop("orders")
        if msg:
            await broker.ack(msg.id)

        # Stats
        stats = await broker.stats()
        print(stats)
```

---

## Manejo de errores

Todas las excepciones heredan de `NanoBrokerError`:

| Excepción | Cuándo ocurre |
|---|---|
| `NanoBrokerConnectionError` | No se puede conectar al broker |
| `NanoBrokerTimeoutError` | La petición excede el timeout |
| `NanoBrokerResponseError` | El broker responde con un código inesperado |
| `NanoBrokerQueueEmpty` | **Deprecated.** Usar retorno `None` en `pop()` |

```python
from nanobroker import NanoBrokerClient, NanoBrokerConnectionError, NanoBrokerTimeoutError

try:
    with NanoBrokerClient("http://localhost:8000") as broker:
        msg = broker.pop("orders")
except NanoBrokerConnectionError:
    print("Broker no disponible")
except NanoBrokerTimeoutError:
    print("Timeout agotado")
```

Para respuestas con error (por ejemplo, al ackear un `id` inexistente):

```python
try:
    broker.ack(9999)
except NanoBrokerResponseError as e:
    print(f"HTTP {e.status_code}: {e.detail}")
```

---

## Buenas prácticas

### 1. Usar context manager

Siempre usa `with` o llama a `close()` para liberar la conexión HTTP.

```python
with NanoBrokerClient("http://localhost:8000") as broker:
    broker.push("cola", ...)
```

### 2. Consumidores idempotentes

NanoBroker opera bajo semántica **At-Least-Once**. Diseña tus consumers para tolerar re-entrega:

```python
def process(msg):
    if already_processed(msg.event_id):
        return  # ya se procesó, ack sin efectos secundarios
    # procesar...
```

### 3. Ajustar visibility_timeout

Si tu procesamiento toma más de 30 segundos, aumenta el timeout:

```python
msg = broker.pop("orders", visibility_timeout=120)
```

### 4. Usar PatternMessage.queue_name para enrutar

```python
def process(msg: PatternMessage):
    if msg.queue_name.endswith(".error"):
        send_to_alerts(msg)
    else:
        process_normally(msg)
```

### 5. TTL para datos temporales

```python
# Lectura de sensor — expira en 30 segundos
broker.push("sensors", event_id=s.id, event_type="iot.temp", payload={"temp": s.temp}, ttl=30)
```

---

## Desarrollo

```bash
# Entorno virtual
python -m venv .venv
source .venv/bin/activate  # o .venv\Scripts\Activate en Windows

# Instalar en modo editable con dev deps
pip install -e ".[dev]"

# Tests
pytest -v

# Linting (ruff)
ruff check .

# Verificación de tipos (mypy)
mypy nanobroker/

# Formateo automático
ruff format nanobroker/
```

### Pre-commit (opcional)

Antes de cada commit ejecuta:

```bash
ruff check nanobroker/ && mypy nanobroker/ && pytest -v
```
