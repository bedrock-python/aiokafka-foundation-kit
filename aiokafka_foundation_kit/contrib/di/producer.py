"""Kafka producer providers."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable, Sequence
from typing import Any

from aiokafka import AIOKafkaProducer

from aiokafka_foundation_kit.config.producer import ProducerLifecycleSettingsProtocol
from aiokafka_foundation_kit.config.topic import TopicConfigProtocol
from aiokafka_foundation_kit.producer.lifecycle import producer_lifecycle

from ._deps import Provider, Scope, check_dishka, provide


class AsyncKafkaProducerProvider(Provider):
    """Dishka provider exposing an ``AIOKafkaProducer`` for ``APP`` scope.

    Topics passed via the container are auto-created when
    ``settings.auto_create_topics`` is enabled.

    Args:
        value_serializer: Optional custom value serializer for the producer,
            forwarded to :func:`producer_lifecycle`. Defaults to ``dumps_bytes``.
            It is a constructor argument because dishka resolves by type, and a
            bare callable has none to resolve by.
        stop_timeout: Longest the shutdown of the producer may take, in seconds,
            forwarded to :func:`producer_lifecycle`. ``None`` waits without a limit.
    """

    scope = Scope.APP

    def __init__(
        self,
        *args: Any,
        value_serializer: Callable[[Any], bytes] | None = None,
        stop_timeout: float | None = None,
        **kwargs: Any,
    ) -> None:
        check_dishka()
        super().__init__(*args, **kwargs)
        self._value_serializer = value_serializer
        self._stop_timeout = stop_timeout

    @provide
    async def get_kafka_producer(
        self,
        kafka_settings: ProducerLifecycleSettingsProtocol,
        topics: Sequence[TopicConfigProtocol] | None = None,
    ) -> AsyncIterator[AIOKafkaProducer]:
        """Provide Kafka producer as a singleton for APP scope."""
        async with producer_lifecycle(
            kafka_settings,
            topics=topics,
            auto_create_topics=kafka_settings.auto_create_topics,
            value_serializer=self._value_serializer,
            stop_timeout=self._stop_timeout,
        ) as producer:
            yield producer
