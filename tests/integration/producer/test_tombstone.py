"""Integration tests for sending TOMBSTONE to a real broker."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest
from testcontainers.kafka import KafkaContainer

from aiokafka_foundation_kit import TOMBSTONE, TopicConfig, consumer_lifecycle, producer_lifecycle
from aiokafka_foundation_kit.contrib.models import BaseKafkaConsumerSettings, BaseKafkaProducerSettings


def _encode(value: str) -> bytes:
    return value.encode()


@pytest.mark.parametrize(
    ("value_serializer", "stored"),
    [(None, b'"alice"'), (_encode, b"alice")],
    ids=["default", "custom"],
)
async def test__producer__sends_tombstone__broker_stores_a_null_value(
    kafka_container: KafkaContainer,
    kafka_settings: BaseKafkaProducerSettings,
    topic_name: str,
    value_serializer: Callable[[Any], bytes] | None,
    stored: bytes,
):
    # Arrange
    topic = TopicConfig(
        name=topic_name, num_partitions=1, replication_factor=1, topic_configs={"cleanup.policy": "compact"}
    )
    consumer_settings = BaseKafkaConsumerSettings(
        bootstrap_servers=kafka_container.get_bootstrap_server(),
        group_id=topic_name,
        auto_offset_reset="earliest",
    )

    # Act
    async with producer_lifecycle(
        kafka_settings, topics=[topic], auto_create_topics=True, value_serializer=value_serializer
    ) as producer:
        await producer.send_and_wait(topic_name, "alice", key=b"user-1")
        await producer.send_and_wait(topic_name, TOMBSTONE, key=b"user-1")

    # Assert
    async with consumer_lifecycle(
        consumer_settings, topics=(topic_name,), value_deserializer=lambda raw: raw
    ) as consumer:
        records = [await consumer.getone() for _ in range(2)]
    assert [(record.key, record.value) for record in records] == [(b"user-1", stored), (b"user-1", None)]
