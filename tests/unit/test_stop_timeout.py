"""stop_timeout reaches the client through every way the kit offers to create one."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from aiokafka_foundation_kit.consumer.lifecycle import consumer_lifecycle
from aiokafka_foundation_kit.contrib.dependency_injector import KafkaConsumerContainer, KafkaProducerContainer
from aiokafka_foundation_kit.contrib.di import AsyncKafkaConsumerProvider, AsyncKafkaProducerProvider
from aiokafka_foundation_kit.producer.lifecycle import producer_lifecycle

STOP_TIMEOUT = 0.01


@asynccontextmanager
async def _producer_provider(settings):
    provider = AsyncKafkaProducerProvider(stop_timeout=STOP_TIMEOUT)
    async for client in provider.get_kafka_producer(settings, topics=None):
        yield client


@asynccontextmanager
async def _consumer_provider(settings):
    provider = AsyncKafkaConsumerProvider(stop_timeout=STOP_TIMEOUT)
    async for client in provider.get_kafka_consumer(settings, topics=None):
        yield client


@asynccontextmanager
async def _producer_container(settings):
    container = KafkaProducerContainer(kafka_settings=settings, stop_timeout=STOP_TIMEOUT)
    yield await container.producer()
    await container.shutdown_resources()


@asynccontextmanager
async def _consumer_container(settings):
    container = KafkaConsumerContainer(kafka_settings=settings, stop_timeout=STOP_TIMEOUT)
    yield await container.consumer()
    await container.shutdown_resources()


@pytest.mark.parametrize(
    "use_client",
    [
        lambda settings: producer_lifecycle(settings, stop_timeout=STOP_TIMEOUT),
        lambda settings: consumer_lifecycle(settings, stop_timeout=STOP_TIMEOUT),
        _producer_provider,
        _consumer_provider,
        _producer_container,
        _consumer_container,
    ],
    ids=[
        "producer_lifecycle",
        "consumer_lifecycle",
        "producer_provider",
        "consumer_provider",
        "producer_container",
        "consumer_container",
    ],
)
async def test__stop_timeout__stop_hangs__shutdown_gives_up(use_client):
    # Arrange — MagicMock settings: the limit must not come from a mock attribute
    client = MagicMock()
    client.start = AsyncMock()
    client.stop = AsyncMock(side_effect=asyncio.Event().wait)
    settings = MagicMock(auto_create_topics=False)

    with (
        patch("aiokafka_foundation_kit.producer.lifecycle.create_async_kafka_producer", return_value=client),
        patch("aiokafka_foundation_kit.consumer.lifecycle.create_async_kafka_consumer", return_value=client),
    ):
        # Act
        async with asyncio.timeout(5), use_client(settings) as started:
            pass

    # Assert
    assert started is client
    client.stop.assert_awaited_once()
