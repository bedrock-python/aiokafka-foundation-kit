# Quick start

## Installation

```bash
# Minimal — AIOKafka factories and lifecycle helpers
pip install aiokafka-foundation-kit

# With Pydantic settings models and orjson acceleration
pip install aiokafka-foundation-kit[models,orjson]

# Full stack (adds Dishka, dependency-injector, OpenTelemetry)
pip install aiokafka-foundation-kit[all]
```

**Requires Python 3.11+.**

---

## Producer

### Lifecycle context manager (recommended)

`producer_lifecycle` starts the producer, yields it, and guarantees a clean stop even when an
exception is raised:

```python
from aiokafka_foundation_kit import producer_lifecycle
from aiokafka_foundation_kit.contrib.models import BaseKafkaProducerSettings

settings = BaseKafkaProducerSettings(bootstrap_servers="localhost:9092")

async with producer_lifecycle(settings) as producer:
    await producer.send_and_wait("my-topic", b'{"event": "order_placed"}')
```

### With topic auto-creation

Pass `topics` and `auto_create_topics=True` to ensure all topics exist before the producer starts:

```python
from aiokafka_foundation_kit import producer_lifecycle, TopicConfig
from aiokafka_foundation_kit.contrib.models import BaseKafkaProducerSettings

settings = BaseKafkaProducerSettings(bootstrap_servers="localhost:9092")

topics = [
    TopicConfig(name="orders", num_partitions=6, replication_factor=3),
    TopicConfig(name="payments", num_partitions=3, replication_factor=3),
]

async with producer_lifecycle(settings, topics=topics, auto_create_topics=True) as producer:
    await producer.send_and_wait("orders", b'{"id": "42"}')
```

### Lifecycle hooks

`on_started` / `on_stopped` accept async callables that receive the live producer instance:

```python
from aiokafka import AIOKafkaProducer

async def on_ready(producer: AIOKafkaProducer) -> None:
    print("Producer ready")

async with producer_lifecycle(settings, on_started=on_ready) as producer:
    ...
```

### Low-level factory

When you manage the lifecycle yourself (e.g. inside a custom DI framework):

```python
from aiokafka_foundation_kit import create_async_kafka_producer

producer = create_async_kafka_producer(settings)
await producer.start()
try:
    await producer.send_and_wait("topic", b"data")
finally:
    await producer.stop()
```

---

## Consumer

### Lifecycle context manager (recommended)

```python
from aiokafka_foundation_kit import consumer_lifecycle
from aiokafka_foundation_kit.contrib.models import BaseKafkaConsumerSettings

settings = BaseKafkaConsumerSettings(
    bootstrap_servers="localhost:9092",
    group_id="order-processor",
)

async with consumer_lifecycle(settings, topics=("orders",)) as consumer:
    async for msg in consumer:
        print(f"partition={msg.partition} offset={msg.offset}: {msg.value!r}")
        await consumer.commit()
```

!!! note "At-least-once delivery"
    `enable_auto_commit` defaults to `False`. Call `await consumer.commit()` after
    processing each message (or batch) to guarantee at-least-once delivery.

### Multiple topics

```python
async with consumer_lifecycle(
    settings,
    topics=("orders", "payments", "refunds"),
) as consumer:
    async for msg in consumer:
        ...
```

### Values that are not JSON

The consumer decodes every value with `loads_bytes` inside aiokafka's fetcher, before your
code sees the record. A value that is not valid JSON raises out of `getmany()` (or the
`async for`) at the same offset on every call: nothing is committed, the records fetched
alongside it are lost with the exception, and a restart hits the same record.

When a topic may carry anything else — Avro, protobuf, plain text, or a producer you do not
control — take the bytes as they are and decode in the handler, where a bad record can be
logged and skipped:

```python
import json

async with consumer_lifecycle(
    settings,
    topics=("orders",),
    value_deserializer=lambda raw: raw,
) as consumer:
    async for msg in consumer:
        try:
            order = json.loads(msg.value)
        except (TypeError, ValueError):   # None (a tombstone) or not JSON
            logger.warning("skipping offset %s: not a JSON value", msg.offset)
        else:
            await handle(order)
        await consumer.commit()
```

`producer_lifecycle` takes `value_serializer` the same way, and both factories take it
directly.

### Low-level factory

```python
from aiokafka_foundation_kit import create_async_kafka_consumer

consumer = create_async_kafka_consumer(settings, topics=["orders"])
await consumer.start()
try:
    async for msg in consumer:
        ...
finally:
    await consumer.stop()
```

---

## Health check

Probe whether the Kafka cluster is reachable. Returns `True` when the broker responds within
the timeout:

```python
from aiokafka_foundation_kit import check_kafka_health_async
from aiokafka_foundation_kit.contrib.models import BaseKafkaProducerSettings

settings = BaseKafkaProducerSettings(bootstrap_servers="localhost:9092")

is_healthy = await check_kafka_health_async(settings, timeout_seconds=5.0)
if not is_healthy:
    raise RuntimeError("Kafka cluster is unreachable")
```

Pair this with a `/healthz` HTTP endpoint or a Kubernetes startup probe.

---

## Topic management

Create topics idempotently — a topic that already exists is left as it is:

```python
from aiokafka_foundation_kit import ensure_topics_async, TopicConfig
from aiokafka_foundation_kit.contrib.models import BaseKafkaProducerSettings

settings = BaseKafkaProducerSettings(bootstrap_servers="localhost:9092")

topics = [
    TopicConfig(
        name="orders",
        num_partitions=6,
        replication_factor=3,
        topic_configs={"retention.ms": "604800000"},  # 7 days
    ),
    TopicConfig(name="dead-letter-orders", num_partitions=1, replication_factor=3),
]

await ensure_topics_async(topics, settings)
```

Every other refusal by the broker is raised as the aiokafka error behind it —
`InvalidReplicationFactorError` when the replication factor is above the broker count,
`InvalidTopicError` for an unusable name — and the topics after it in the sequence are not
attempted. An existing topic is never reshaped: a changed partition count or
`topic_configs` on a topic that is already there does nothing. It is compared, though —
the partition count, the replication factor and the keys you put in `topic_configs` — and
any difference is logged once per topic at `WARNING`:

```text
Topic 'orders' already exists with num_partitions=3 (TopicConfig asks for 6), retention.ms=604800000 (TopicConfig asks for 3600000); it was left unchanged
```

Change an existing topic with your cluster's tooling; adding partitions cannot be undone and
moves keys to other partitions. If the broker refuses to describe the topic — an account
allowed to create topics but not to describe their configs — that is a `WARNING` too, and
the call still succeeds.

### Placing partitions yourself

`replica_assignment` maps a partition id to the broker ids that should hold it. Give one
and it decides the shape of the topic:

```python
topics = [
    TopicConfig(
        name="orders",
        num_partitions=3,
        replication_factor=2,
        replica_assignment={0: [1, 2], 1: [2, 3], 2: [3, 1]},
    ),
]

await ensure_topics_async(topics, settings)
```

The two counts may only repeat what the assignment says — three partitions, two replicas
each, above — or be `-1`, which is how aiokafka spells "the assignment decides". Anything
else is a `ValueError` before the request is sent, so a stale count can never quietly
create a topic of a different shape.

---

## JSON serialisation

`dumps_bytes` / `loads_bytes` are the default serialisers used internally and can be used
standalone. To replace them, pass `value_serializer` / `value_deserializer` to the lifecycle,
the factory or the DI provider or container. The `orjson` extra (`pip install
aiokafka-foundation-kit[orjson]`) installs [meteorjson](https://pypi.org/project/meteorjson/),
a drop-in fork of orjson with fixes for advisories that orjson has not patched, and it is used
automatically. Without it an installed `orjson` is used, and without either the standard `json`
module. `meteorjson` and `orjson` do not share classes: with the extra, use `meteorjson.Fragment` and catch
`meteorjson.JSONDecodeError` (or `ValueError`), not the `orjson` ones.

```python
from aiokafka_foundation_kit.utils.json import dumps_bytes, loads_bytes

payload = {"event": "order_placed", "order_id": 42}

raw = dumps_bytes(payload)   # bytes
data = loads_bytes(raw)      # dict

# Raw bytes pass through unchanged (e.g. already-serialised Avro / Protobuf)
assert dumps_bytes(b"binary") == b"binary"

# None is a JSON value like any other, not a tombstone
assert dumps_bytes(None) == b"null"

# On the way back a tombstone reads as None too
assert loads_bytes(None) is None
```

### Tombstones

To delete a key from a compacted topic, send `TOMBSTONE`. The record gets a real null value:

```python
from aiokafka_foundation_kit import TOMBSTONE

await producer.send_and_wait("users", TOMBSTONE, key=b"user-1")
```

`None` does not do that. It is written as the four bytes `null`, a value like any other, and
the key stays in the topic. A consumer with the default `loads_bytes` reads both as `None`;
one that has to tell them apart passes its own `value_deserializer`, which gets `None` for a
tombstone and `b"null"` for the other.

`TOMBSTONE` works on every producer the kit creates, with a custom `value_serializer` as
well: the serializer is not called for it. A producer you build from `AIOKafkaProducer`
yourself does not know the marker, `dumps_bytes` raises `TypeError` for it; send `None`
there and leave out the `value_serializer`.
