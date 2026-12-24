"""Unit tests for aiokafka_foundation_kit.utils.lifecycle."""

from __future__ import annotations

import asyncio
import logging
from unittest.mock import AsyncMock, MagicMock

import pytest
from aiokafka.errors import KafkaError

from aiokafka_foundation_kit.utils import lifecycle
from aiokafka_foundation_kit.utils.lifecycle import managed_kafka_client

# ---------------------------------------------------------------------------
# Happy path — start/stop called, client yielded
# ---------------------------------------------------------------------------


async def test__managed_kafka_client__happy_path__starts_and_yields_client(mock_kafka_client):
    # Arrange
    client = mock_kafka_client

    # Act
    async with managed_kafka_client(client, name="test-client") as yielded:
        pass

    # Assert
    client.start.assert_awaited_once()
    assert yielded is client


async def test__managed_kafka_client__happy_path__stops_client_in_finally(mock_kafka_client):
    # Arrange
    client = mock_kafka_client

    # Act
    async with managed_kafka_client(client, name="test-client"):
        pass

    # Assert
    client.stop.assert_awaited_once()


# ---------------------------------------------------------------------------
# start() fails or is cancelled — the half-started client is stopped
# ---------------------------------------------------------------------------


async def test__managed_kafka_client__start_raises__client_is_stopped():
    # Arrange — aiokafka's start() bootstraps before it can fail, so the client may hold connections
    client = MagicMock()
    client.start = AsyncMock(side_effect=KafkaError("topic never appeared"))
    client.stop = AsyncMock()

    # Act
    with pytest.raises(KafkaError, match="topic never appeared"):
        async with managed_kafka_client(client, name="x"):
            pass

    # Assert
    client.stop.assert_awaited_once()


async def test__managed_kafka_client__start_raises__hooks_are_not_called():
    # Arrange
    client = MagicMock()
    client.start = AsyncMock(side_effect=KafkaError("topic never appeared"))
    client.stop = AsyncMock()
    on_started = AsyncMock()
    on_stopped = AsyncMock()

    # Act
    with pytest.raises(KafkaError):
        async with managed_kafka_client(client, name="x", on_started=on_started, on_stopped=on_stopped):
            pass

    # Assert — the client never started, so neither hook sees it
    on_started.assert_not_awaited()
    on_stopped.assert_not_awaited()


async def test__managed_kafka_client__start_cancelled__client_is_stopped():
    # Arrange — start() hangs until the surrounding task is cancelled
    client = MagicMock()
    client.start = AsyncMock(side_effect=asyncio.Event().wait)
    client.stop = AsyncMock()

    async def enter() -> None:
        async with managed_kafka_client(client, name="x"):
            pass

    task = asyncio.create_task(enter())
    await asyncio.sleep(0)

    # Act
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    # Assert
    client.stop.assert_awaited_once()


async def test__managed_kafka_client__start_and_stop_both_raise__start_error_propagates(caplog):
    # Arrange
    client = MagicMock()
    client.start = AsyncMock(side_effect=KafkaError("start failed"))
    client.stop = AsyncMock(side_effect=OSError("stop failed"))

    # Act
    with (
        caplog.at_level(logging.ERROR, logger="aiokafka_foundation_kit.utils.lifecycle"),
        pytest.raises(KafkaError, match="start failed"),
    ):
        async with managed_kafka_client(client, name="x"):
            pass

    # Assert — the stop error is logged, not raised over the start error
    assert [record.getMessage() for record in caplog.records] == ["Error stopping Kafka x after a failed start"]


# ---------------------------------------------------------------------------
# cancelled again while stop() runs — stop() still finishes
# ---------------------------------------------------------------------------


async def _cancel_until_done(task: asyncio.Task[None]) -> None:
    while not task.done():
        task.cancel()
        await asyncio.sleep(0)


@pytest.mark.parametrize("start_hangs", [False, True], ids=["body", "start"])
async def test__managed_kafka_client__cancelled_repeatedly__stop_finishes_first(start_hangs):
    # Arrange
    events: list[str] = []

    class Client:
        async def start(self) -> None:
            if start_hangs:
                await asyncio.Event().wait()

        async def stop(self) -> None:
            await asyncio.sleep(0.05)
            events.append("stopped")

    async def use() -> None:
        async with managed_kafka_client(Client(), name="x"):
            await asyncio.Event().wait()

    task = asyncio.create_task(use())
    task.add_done_callback(lambda _: events.append("task done"))
    await asyncio.sleep(0)

    # Act
    await _cancel_until_done(task)
    await asyncio.sleep(0)

    # Assert
    assert task.cancelled()
    assert events == ["stopped", "task done"]


async def test__managed_kafka_client__cancelled_during_stop_that_hangs__gives_up_after_grace(monkeypatch, caplog):
    # Arrange — an idempotent producer waits for an unreachable broker without a limit
    monkeypatch.setattr(lifecycle, "CANCELLED_CLOSE_GRACE_SECONDS", 0.05)
    client = MagicMock()
    client.start = AsyncMock()
    client.stop = AsyncMock(side_effect=asyncio.Event().wait)

    async def use() -> None:
        async with managed_kafka_client(client, name="x"):
            pass

    task = asyncio.create_task(use())
    await asyncio.sleep(0.01)

    # Act
    with caplog.at_level(logging.WARNING, logger="aiokafka_foundation_kit.utils.lifecycle"):
        await asyncio.wait_for(_cancel_until_done(task), timeout=5)

    # Assert
    assert task.cancelled()
    assert [record.getMessage() for record in caplog.records] == [
        "Kafka x did not stop within 0 seconds of being cancelled; unsent messages are lost"
    ]


async def test__managed_kafka_client__cancelled_during_stop_that_fails__logs_the_stop_error(caplog):
    # Arrange
    stopping = asyncio.Event()

    async def fail_to_stop() -> None:
        stopping.set()
        await asyncio.sleep(0.01)
        raise KafkaError("stop failed")

    client = MagicMock()
    client.start = AsyncMock()
    client.stop = AsyncMock(side_effect=fail_to_stop)

    async def use() -> None:
        async with managed_kafka_client(client, name="x"):
            pass

    task = asyncio.create_task(use())
    await stopping.wait()

    # Act
    task.cancel()
    with caplog.at_level(logging.ERROR, logger="aiokafka_foundation_kit.utils.lifecycle"):
        await asyncio.wait({task})

    # Assert
    assert task.cancelled()
    assert [record.getMessage() for record in caplog.records] == ["Error stopping Kafka x"]


# ---------------------------------------------------------------------------
# stop_timeout — a stop() that hangs is given up
# ---------------------------------------------------------------------------


def _client_that_hangs_on_stop() -> MagicMock:
    client = MagicMock()
    client.start = AsyncMock()
    client.stop = AsyncMock(side_effect=asyncio.Event().wait)
    return client


async def test__managed_kafka_client__stop_outlasts_its_timeout__exits_with_a_warning(caplog):
    # Arrange
    on_stopped = AsyncMock()

    # Act
    with caplog.at_level(logging.INFO, logger="aiokafka_foundation_kit.utils.lifecycle"):
        async with (
            asyncio.timeout(5),
            managed_kafka_client(_client_that_hangs_on_stop(), name="x", on_stopped=on_stopped, stop_timeout=0.01),
        ):
            pass

    # Assert — the client did not stop, so nothing says that it did
    on_stopped.assert_not_awaited()
    assert [(record.levelname, record.getMessage()) for record in caplog.records] == [
        ("INFO", "Kafka x started"),
        ("WARNING", "Kafka x did not stop within 0.01 seconds; unsent messages may be lost"),
    ]


async def test__managed_kafka_client__body_raises_and_stop_times_out__body_error_propagates():
    # Act / Assert
    with pytest.raises(ValueError, match="boom"):
        async with asyncio.timeout(5), managed_kafka_client(_client_that_hangs_on_stop(), name="x", stop_timeout=0.01):
            raise ValueError("boom")


async def test__managed_kafka_client__start_raises_and_stop_times_out__start_error_propagates():
    # Arrange
    client = _client_that_hangs_on_stop()
    client.start = AsyncMock(side_effect=KafkaError("start failed"))

    # Act / Assert
    with pytest.raises(KafkaError, match="start failed"):
        async with asyncio.timeout(5), managed_kafka_client(client, name="x", stop_timeout=0.01):
            pass


async def test__managed_kafka_client__cancelled_during_stop__does_not_wait_longer_than_the_timeout():
    # Arrange — the grace period for a cancelled stop is 10 seconds
    async def use() -> None:
        async with managed_kafka_client(_client_that_hangs_on_stop(), name="x", stop_timeout=0.05):
            pass

    task = asyncio.create_task(use())
    await asyncio.sleep(0.01)

    # Act
    await asyncio.wait_for(_cancel_until_done(task), timeout=5)

    # Assert
    assert task.cancelled()


async def test__managed_kafka_client__stop_raises_timeout_error_itself__propagates():
    # Arrange
    client = MagicMock()
    client.start = AsyncMock()
    client.stop = AsyncMock(side_effect=TimeoutError("from aiokafka"))

    # Act / Assert
    with pytest.raises(TimeoutError, match="from aiokafka"):
        async with managed_kafka_client(client, name="x", stop_timeout=5):
            pass


async def test__managed_kafka_client__stop_fits_in_its_timeout__calls_on_stopped(mock_kafka_client):
    # Arrange
    on_stopped = AsyncMock()

    # Act
    async with managed_kafka_client(mock_kafka_client, name="x", on_stopped=on_stopped, stop_timeout=5):
        pass

    # Assert
    on_stopped.assert_awaited_once_with(mock_kafka_client)


# ---------------------------------------------------------------------------
# on_started callback
# ---------------------------------------------------------------------------


async def test__managed_kafka_client__with_on_started__calls_on_started_after_start(mock_kafka_client):
    # Arrange
    client = mock_kafka_client
    on_started = AsyncMock()

    # Act
    async with managed_kafka_client(client, name="x", on_started=on_started):
        pass

    # Assert
    on_started.assert_awaited_once_with(client)


async def test__managed_kafka_client__without_on_started__no_error():
    # Arrange
    client = MagicMock()
    client.start = AsyncMock()
    client.stop = AsyncMock()

    # Act / Assert — no error raised
    async with managed_kafka_client(client, name="x", on_started=None):
        pass


async def test__managed_kafka_client__on_started_raises__client_is_stopped():
    # Arrange
    client = MagicMock()
    client.start = AsyncMock()
    client.stop = AsyncMock()
    on_started = AsyncMock(side_effect=RuntimeError("hook failed"))

    # Act
    with pytest.raises(RuntimeError, match="hook failed"):
        async with managed_kafka_client(client, name="x", on_started=on_started):
            pass

    # Assert — the started client must not be left running
    client.stop.assert_awaited_once()


# ---------------------------------------------------------------------------
# on_stopped callback
# ---------------------------------------------------------------------------


async def test__managed_kafka_client__with_on_stopped__calls_on_stopped_after_stop(mock_kafka_client):
    # Arrange
    client = mock_kafka_client
    on_stopped = AsyncMock()

    # Act
    async with managed_kafka_client(client, name="x", on_stopped=on_stopped):
        pass

    # Assert
    on_stopped.assert_awaited_once_with(client)


async def test__managed_kafka_client__without_on_stopped__no_error(mock_kafka_client):
    # Arrange / Act / Assert — no error raised
    async with managed_kafka_client(mock_kafka_client, name="x", on_stopped=None):
        pass


# ---------------------------------------------------------------------------
# KafkaError during stop — caught and not re-raised
# ---------------------------------------------------------------------------


async def test__managed_kafka_client__kafka_error_on_stop__does_not_propagate():
    # Arrange
    client = MagicMock()
    client.start = AsyncMock()
    client.stop = AsyncMock(side_effect=KafkaError("broker unavailable"))

    # Act — must not raise
    async with managed_kafka_client(client, name="x"):
        pass

    # Assert
    client.stop.assert_awaited_once()


async def test__managed_kafka_client__kafka_error_on_stop__on_stopped_not_called():
    # Arrange
    client = MagicMock()
    client.start = AsyncMock()
    client.stop = AsyncMock(side_effect=KafkaError("err"))
    on_stopped = AsyncMock()

    # Act
    async with managed_kafka_client(client, name="x", on_stopped=on_stopped):
        pass

    # Assert — on_stopped is skipped because stop() raised
    on_stopped.assert_not_awaited()


# ---------------------------------------------------------------------------
# Exception inside body — stop still called
# ---------------------------------------------------------------------------


async def test__managed_kafka_client__exception_in_body__stop_still_called(mock_kafka_client):
    # Arrange
    client = mock_kafka_client

    # Act
    with pytest.raises(ValueError, match="boom"):
        async with managed_kafka_client(client, name="x"):
            raise ValueError("boom")

    # Assert
    client.stop.assert_awaited_once()


async def test__managed_kafka_client__exception_in_body__original_exception_propagated(mock_kafka_client):
    # Arrange / Act / Assert
    with pytest.raises(RuntimeError, match="original"):
        async with managed_kafka_client(mock_kafka_client, name="x"):
            raise RuntimeError("original")


# ---------------------------------------------------------------------------
# start/stop call order
# ---------------------------------------------------------------------------


async def test__managed_kafka_client__call_order__start_before_yield_stop_after(mock_kafka_client):
    # Arrange
    client = mock_kafka_client
    call_log: list[str] = []
    client.start = AsyncMock(side_effect=lambda: call_log.append("start"))
    client.stop = AsyncMock(side_effect=lambda: call_log.append("stop"))

    # Act
    async with managed_kafka_client(client, name="x"):
        call_log.append("body")

    # Assert
    assert call_log == ["start", "body", "stop"]
