# Advanced

## Dishka DI integration

[Dishka](https://github.com/reagento/dishka) is a modern async-native DI framework. The
`dishka` extra adds three ready-made providers.

```bash
pip install aiokafka-foundation-kit[models,dishka]
```

### AsyncKafkaProducerProvider

Manages the `AIOKafkaProducer` at `APP` scope (started once, stopped on shutdown).
Automatically creates topics when `settings.auto_create_topics` is `True`.

```python
from collections.abc import Sequence

from dishka import Provider, Scope, make_async_container, provide

from aiokafka_foundation_kit.config import ProducerLifecycleSettingsProtocol, TopicConfigProtocol
from aiokafka_foundation_kit.contrib.di import AsyncKafkaProducerProvider
from aiokafka_foundation_kit.contrib.models import BaseKafkaProducerSettings


class AppProvider(Provider):
    scope = Scope.APP

    @provide
    def kafka_settings(self) -> ProducerLifecycleSettingsProtocol:
        return BaseKafkaProducerSettings(bootstrap_servers="localhost:9092")

    @provide
    def topics(self) -> Sequence[TopicConfigProtocol] | None:
        return None


container = make_async_container(AppProvider(), AsyncKafkaProducerProvider())
```

The provider's `get_kafka_producer` method signature:

```python
@provide
async def get_kafka_producer(
    self,
    kafka_settings: ProducerLifecycleSettingsProtocol,
    topics: Sequence[TopicConfigProtocol] | None = None,
) -> AsyncIterator[AIOKafkaProducer]: ...
```

Dishka resolves by exact type and ignores the Python `= None` default, so the container must
hold a factory for `Sequence[TopicConfigProtocol] | None` — provide it yourself as above, or
add `KafkaInfraProvider`, which supplies it from the topic catalog.

A custom value serializer is a constructor argument, since a bare callable has no type for
dishka to resolve: `AsyncKafkaProducerProvider(value_serializer=...)`. Left out, it is
`dumps_bytes`.

`stop_timeout`, in seconds, is a constructor argument too, here and on
`AsyncKafkaConsumerProvider`. See [limiting the shutdown](#limiting-the-shutdown).

Inject `AIOKafkaProducer` wherever you need to send messages:

```python
from dishka.integrations.fastapi import inject, FromDishka
from aiokafka import AIOKafkaProducer

@router.post("/orders")
@inject
async def create_order(producer: FromDishka[AIOKafkaProducer]) -> dict:
    await producer.send_and_wait("orders", b'{"id": "42"}')
    return {"status": "ok"}
```

### AsyncKafkaConsumerProvider

Same lifecycle pattern for the consumer side.

```python
from aiokafka_foundation_kit.contrib.di import AsyncKafkaConsumerProvider

container = make_async_container(AsyncKafkaConsumerProvider(), ...)
```

Provider signature:

```python
@provide
async def get_kafka_consumer(
    self,
    kafka_settings: ConsumerSettingsProtocol,
    topics: tuple[str, ...] | None = None,
) -> AsyncIterator[AIOKafkaConsumer]: ...
```

Same rule as the producer: the container needs a factory for `tuple[str, ...] | None`, either
your own or `KafkaInfraProvider`.

`AsyncKafkaConsumerProvider(value_deserializer=lambda raw: raw)` hands the consumer raw bytes
instead of decoded JSON — see [values that are not JSON](quickstart.md#values-that-are-not-json).

### KafkaInfraProvider

Resolves physical topic names (with optional prefix) from a logical catalog. Typically used
together with `AsyncKafkaProducerProvider` so topics are created before the producer starts.

```python
from aiokafka_foundation_kit.contrib.di import KafkaInfraProvider
from aiokafka_foundation_kit.contrib.models import (
    BaseKafkaInfraSettings,
    KafkaTopicSettings,
)

infra_settings = BaseKafkaInfraSettings(
    topic_prefix="prod",
    topic_catalog={
        "orders": KafkaTopicSettings(num_partitions=6, replication_factor=3),
        "payments": KafkaTopicSettings(num_partitions=3, replication_factor=3),
    },
    consumer_subscriptions=["orders"],
)
```

`KafkaInfraProvider` provides:

- `Sequence[TopicConfig]` — physical topic configs with prefix applied, e.g. `prod.orders`.
- `tuple[str, ...]` — resolved consumer subscription topics, e.g. `("prod.orders",)`.
- the same two values under `Sequence[TopicConfigProtocol] | None` and `tuple[str, ...] | None`,
  which are the exact types `AsyncKafkaProducerProvider` and `AsyncKafkaConsumerProvider` ask
  the container for.

So the three providers compose directly:

```python
container = make_async_container(
    AppProvider(),                 # settings, including the infra settings
    KafkaInfraProvider(),
    AsyncKafkaProducerProvider(),
    AsyncKafkaConsumerProvider(),
)
```

---

## dependency-injector integration

For projects using the classic [dependency-injector](https://python-dependency-injector.ets-labs.org/)
framework, two pre-built containers are available.

```bash
pip install aiokafka-foundation-kit[models,dependency-injector]
```

### KafkaProducerContainer

```python
from dependency_injector.wiring import inject, Provide
from aiokafka_foundation_kit.contrib.dependency_injector import KafkaProducerContainer
from aiokafka_foundation_kit.contrib.models import BaseKafkaProducerSettings

settings = BaseKafkaProducerSettings(bootstrap_servers="localhost:9092")

container = KafkaProducerContainer()
container.kafka_settings.override(settings)

# Wire and use
@inject
async def send_event(
    producer: AIOKafkaProducer = Provide[KafkaProducerContainer.producer],
) -> None:
    await producer.send_and_wait("events", b"data")
```

The container exposes:

| Attribute | Type | Description |
| --- | --- | --- |
| `kafka_settings` | `Dependency` | Inject a `ProducerLifecycleSettingsProtocol` — no default, override it |
| `topics` | `Object` | `Sequence[TopicConfigProtocol]`, defaults to `None` |
| `auto_create_topics` | `Object` | `bool`, defaults to `False` |
| `value_serializer` | `Object` | `Callable[[Any], bytes]`, defaults to `None` (`dumps_bytes`) |
| `stop_timeout` | `Object` | `float` seconds, defaults to `None` ([no limit](#limiting-the-shutdown)) |
| `producer` | `Resource` | `AIOKafkaProducer` with full lifecycle |

### KafkaConsumerContainer

```python
from aiokafka_foundation_kit.contrib.dependency_injector import KafkaConsumerContainer
from aiokafka_foundation_kit.contrib.models import BaseKafkaConsumerSettings

settings = BaseKafkaConsumerSettings(
    bootstrap_servers="localhost:9092",
    group_id="my-group",
)

container = KafkaConsumerContainer()
container.kafka_settings.override(settings)
container.topics.override(["orders", "payments"])
```

| Attribute | Type | Description |
| --- | --- | --- |
| `kafka_settings` | `Dependency` | Inject a `ConsumerSettingsProtocol` — no default, override it |
| `topics` | `Object` | `Sequence[str]` of topic names, defaults to `None` |
| `value_deserializer` | `Object` | `Callable[[bytes \| None], Any]`, defaults to `None` (`loads_bytes`) |
| `stop_timeout` | `Object` | `float` seconds, defaults to `None` ([no limit](#limiting-the-shutdown)) |
| `consumer` | `Resource` | `AIOKafkaConsumer` with full lifecycle |

In both containers `kafka_settings` is the only override that is required — `topics`, the
serializer or deserializer, and `auto_create_topics` on the producer, already carry working
defaults.

---

## OpenTelemetry instrumentation

Distributed tracing for Kafka messages via `opentelemetry-instrumentation-aiokafka`.

```bash
pip install aiokafka-foundation-kit[telemetry]
```

Call `instrument_aiokafka` once at application startup, before any producers or consumers
are created:

```python
from opentelemetry.sdk.trace import TracerProvider
from aiokafka_foundation_kit.contrib.telemetry import instrument_aiokafka

tracer_provider = TracerProvider()

instrument_aiokafka(tracer_provider=tracer_provider)
```

### Async hooks for span enrichment

Use `async_produce_hook` / `async_consume_hook` to add custom attributes to spans:

```python
from opentelemetry.trace import Span
from aiokafka import AIOKafkaProducer

async def enrich_produce_span(span: Span, args: tuple, kwargs: dict) -> None:
    span.set_attribute("messaging.system", "kafka")
    span.set_attribute("app.version", "1.2.3")

instrument_aiokafka(
    tracer_provider=tracer_provider,
    async_produce_hook=enrich_produce_span,
)
```

`async_consume_hook` receives `(span, record, args, kwargs)` where `record` is the
`ConsumerRecord` being processed.

---

## Topic prefix handling

`BaseKafkaInfraSettings.topic_prefix` applies a namespace prefix to every topic name.
This is especially useful in multi-tenant or multi-environment setups where topics are shared
across a single Kafka cluster.

```
topic_prefix = "prod-eu"
logical name  = "orders"
physical name = "prod-eu.orders"
```

The prefix field normalises environment-variable quirks automatically — `"None"`, `"null"`,
`""` and `None` all resolve to no prefix:

```python
from aiokafka_foundation_kit.contrib.models import BaseKafkaInfraSettings

# All of these produce topic_prefix=None
BaseKafkaInfraSettings(topic_prefix=None)
BaseKafkaInfraSettings(topic_prefix="None")   # stringified JSON null from Vault
BaseKafkaInfraSettings(topic_prefix="null")
BaseKafkaInfraSettings(topic_prefix="")
```

---

## Low-level lifecycle helper

`managed_kafka_client` is the shared building block behind `producer_lifecycle` and
`consumer_lifecycle`. Use it to wrap any object that has `.start()` / `.stop()` coroutines:

```python
from aiokafka_foundation_kit.utils.lifecycle import managed_kafka_client
from aiokafka import AIOKafkaProducer

producer = AIOKafkaProducer(bootstrap_servers="localhost:9092")

async with managed_kafka_client(producer, name="producer") as p:
    await p.send_and_wait("topic", b"data")
```

`stop()` runs in a `finally`, so the client is stopped whether the body raises or not — and
whether `on_started` raises or not. A `KafkaError` from `stop()` is caught and logged, which
keeps it from masking the body's own exception; any other error from `stop()` propagates.

A cancellation that arrives while `stop()` runs, such as an anyio cancel scope repeating it on
every loop iteration, does not interrupt the stop: buffered messages are sent, the
consumer leaves its group, and then the `CancelledError` is raised. The wait is limited to 10
seconds, because an idempotent producer with unsent messages waits for an unreachable broker
without a limit. After that a `WARNING` says that the unsent messages are lost.

A `start()` that raises or is cancelled is followed by `stop()` too. aiokafka connects to
the cluster before it can fail — a consumer bootstraps, then waits for its topics and its
group — so a half-started client holds open connections and a metadata task. The start
error is what comes out of the `async with`; neither `on_started` nor `on_stopped` runs,
and an error from that `stop()` is logged rather than raised over it.

### Limiting the shutdown

`stop()` has no limit by default. An idempotent producer, which is the default, with unsent
messages waits for an unreachable broker until it is back, and a consumer with auto-commit
waits for its last commit. A deploy during a Kafka outage then hangs until the process is
killed. `stop_timeout` puts a limit on it, in seconds:

```python
async with producer_lifecycle(settings, stop_timeout=20) as producer:
    ...
```

When the limit passes, a `WARNING` is logged, `on_stopped` is skipped and the block exits
without an error. Messages that were not sent by then may be lost, so choose the longest
time the process can afford, below the grace period of your orchestrator (30 seconds on
Kubernetes by default).

Use it where the process is about to exit. aiokafka cannot repeat an interrupted stop, so
the client's tasks and connections may stay until the event loop closes, and a consumer may
stay in its group until then.

`producer_lifecycle`, `consumer_lifecycle` and `managed_kafka_client` take it as an argument,
the dishka providers in the constructor, and the dependency-injector containers as an
override. It is not read from the settings object.

---

## Building the common config dict

`build_kafka_common_config` translates a `KafkaSettingsProtocol` into the `kwargs` dict
accepted by `AIOKafkaProducer` / `AIOKafkaConsumer`. This is useful when you need to
construct aiokafka clients manually with additional parameters not covered by the helpers:

```python
from aiokafka import AIOKafkaProducer
from aiokafka_foundation_kit import build_kafka_common_config
from aiokafka_foundation_kit.contrib.models import BaseKafkaProducerSettings

settings = BaseKafkaProducerSettings(bootstrap_servers="localhost:9092")

common = build_kafka_common_config(settings)
# {'bootstrap_servers': 'localhost:9092', 'security_protocol': 'PLAINTEXT', ...}

producer = AIOKafkaProducer(**common, max_request_size=10_485_760)
```

For `SSL` and `SASL_SSL` the dict carries a ready `ssl_context` built from the settings'
`ssl_*` fields — see [How the TLS fields reach aiokafka](configuration.md#how-the-tls-fields-reach-aiokafka).
