"""Shared async lifecycle helper for aiokafka clients."""

from __future__ import annotations

import asyncio
import logging
import time
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, Protocol, TypeVar

from aiokafka.errors import KafkaError

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine

logger = logging.getLogger(__name__)

CANCELLED_CLOSE_GRACE_SECONDS = 10.0


class _StartStopClient(Protocol):
    async def start(self) -> None: ...

    def stop(self) -> Coroutine[Any, Any, None]: ...


_ClientT = TypeVar("_ClientT", bound=_StartStopClient)


async def close_despite_cancellation(close: Coroutine[Any, Any, None], *, name: str) -> None:
    """Await ``close`` and let it finish even when the calling task is cancelled meanwhile.

    aiokafka marks a client closed before it flushes, leaves the group and
    disconnects, so an interrupted ``stop()`` cannot be repeated: unsent
    messages are lost and a consumer keeps heartbeating for partitions nobody
    reads. An anyio cancel scope interrupts it every time, since it repeats the
    cancellation until the task leaves the scope.

    The cancellation is raised once ``close`` is done, or after
    ``CANCELLED_CLOSE_GRACE_SECONDS``: an idempotent producer with unsent
    messages waits for an unreachable broker without a limit of its own.
    """
    closing = asyncio.create_task(close)
    try:
        # Not shield(): since Python 3.14 it reports an error of ``close`` to the event loop as well.
        await asyncio.wait({closing})
    except asyncio.CancelledError:
        deadline = time.monotonic() + CANCELLED_CLOSE_GRACE_SECONDS
        while not closing.done() and (remaining := deadline - time.monotonic()) > 0:
            try:
                await asyncio.wait({closing}, timeout=remaining)
            except asyncio.CancelledError:
                continue

        if not closing.done():
            closing.cancel()
            logger.warning(
                "Kafka %s did not stop within %.0f seconds of being cancelled; unsent messages are lost",
                name,
                CANCELLED_CLOSE_GRACE_SECONDS,
            )
        elif not closing.cancelled() and (error := closing.exception()) is not None:
            logger.error("Error stopping Kafka %s", name, exc_info=error)  # noqa: TRY400
        raise
    closing.result()


@asynccontextmanager
async def managed_kafka_client(
    client: _ClientT,
    *,
    name: str,
    on_started: Callable[[_ClientT], Awaitable[None]] | None = None,
    on_stopped: Callable[[_ClientT], Awaitable[None]] | None = None,
) -> AsyncIterator[_ClientT]:
    """Start ``client``, run ``on_started``, yield it, then stop it.

    The client is stopped even when ``on_started`` raises, in which case the
    hook's exception propagates and the body never runs.

    A ``start()`` that raises or is cancelled is followed by ``stop()`` as
    well: aiokafka connects before it can fail, so a half-started client holds
    connections and a background task. The start error propagates, neither hook
    runs, and an error from that ``stop()`` is logged rather than raised.

    ``KafkaError`` from ``stop()`` is caught and logged so the caller's original
    exception (if any) is preserved; any other stop error propagates.

    A cancellation that arrives while ``stop()`` runs is raised once ``stop()``
    has finished, or after 10 seconds if it has not.
    """
    try:
        await client.start()
    except BaseException:
        try:
            await close_despite_cancellation(client.stop(), name=name)
        except Exception:
            logger.exception("Error stopping Kafka %s after a failed start", name)
        raise
    logger.info("Kafka %s started", name)

    try:
        if on_started is not None:
            await on_started(client)
        yield client
    finally:
        try:
            await close_despite_cancellation(client.stop(), name=name)
            logger.info("Kafka %s stopped", name)
            if on_stopped is not None:
                await on_stopped(client)
        except KafkaError:
            logger.exception("Error stopping Kafka %s", name)
