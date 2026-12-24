"""Integration tests for the lifecycles under a cancellation that keeps coming, as anyio scopes deliver it."""

from __future__ import annotations

import asyncio

import pytest
from aiokafka.admin import AIOKafkaAdminClient

from aiokafka_foundation_kit.consumer.lifecycle import consumer_lifecycle
from aiokafka_foundation_kit.contrib.models import BaseKafkaConsumerSettings, BaseKafkaProducerSettings
from aiokafka_foundation_kit.producer.lifecycle import producer_lifecycle
from aiokafka_foundation_kit.topics.config import TopicConfig
from aiokafka_foundation_kit.topics.management import ensure_topics_async

MESSAGES = 500


@pytest.fixture
async def topic(kafka_settings: BaseKafkaProducerSettings, topic_name: str) -> str:
    await ensure_topics_async([TopicConfig(topic_name, num_partitions=1, replication_factor=1)], kafka_settings)
    return topic_name


async def _cancel_until_done(task: asyncio.Task[None]) -> None:
    while not task.done():
        task.cancel()
        await asyncio.sleep(0)


def _aiokafka_tasks() -> list[str]:
    names = [task.get_coro().__qualname__ for task in asyncio.all_tasks()]
    return [name for name in names if name.startswith(("AIOKafka", "Sender", "Fetcher", "GroupCoordinator"))]


async def test__producer_lifecycle__cancelled_repeatedly__sends_what_was_buffered(
    kafka_settings: BaseKafkaProducerSettings, topic: str
):
    # Arrange — linger keeps the messages in the buffer until stop() flushes them
    settings = kafka_settings.model_copy(update={"linger_ms": 5_000, "max_batch_size": 1_000_000})
    deliveries: list[asyncio.Future] = []
    buffered = asyncio.Event()

    async def produce() -> None:
        async with producer_lifecycle(settings) as producer:
            deliveries.extend([await producer.send(topic, {"id": number}) for number in range(MESSAGES)])
            buffered.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(produce())
    await buffered.wait()

    # Act
    await _cancel_until_done(task)

    # Assert
    assert task.cancelled()
    assert [delivery.result().offset for delivery in deliveries if delivery.done()] == list(range(MESSAGES))
    assert _aiokafka_tasks() == []


async def test__consumer_lifecycle__cancelled_repeatedly__leaves_the_group(
    kafka_settings: BaseKafkaProducerSettings, admin_client: AIOKafkaAdminClient, topic: str
):
    # Arrange
    settings = BaseKafkaConsumerSettings(bootstrap_servers=kafka_settings.bootstrap_servers, group_id=topic)
    consuming = asyncio.Event()

    async def consume() -> None:
        async with consumer_lifecycle(settings, topics=(topic,)) as consumer:
            await consumer.getone()
            consuming.set()
            await consumer.getone()

    async with producer_lifecycle(kafka_settings) as producer:
        await producer.send_and_wait(topic, {"id": 1})
    task = asyncio.create_task(consume())
    await consuming.wait()

    # Act
    await _cancel_until_done(task)
    (response,) = await admin_client.describe_consumer_groups([topic])

    # Assert — a member left behind would keep the partition assigned to nobody
    assert task.cancelled()
    _error_code, _group_id, state, _protocol_type, _protocol, members = response.groups[0][:6]
    assert (state, members) == ("Empty", [])
