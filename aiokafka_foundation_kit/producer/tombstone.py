"""Explicit marker for a Kafka tombstone, a record with a null value."""

from __future__ import annotations

import functools
from typing import TYPE_CHECKING, Any, Final

if TYPE_CHECKING:
    from collections.abc import Callable


class _Tombstone:
    __slots__ = ()

    def __repr__(self) -> str:
        return "TOMBSTONE"

    def __reduce__(self) -> str:
        # copy and pickle give back the one instance, so `is TOMBSTONE` keeps working.
        return "TOMBSTONE"


TOMBSTONE: Final = _Tombstone()
"""Value to send for a record with a null value, which deletes its key from a compacted topic.

``None`` is not a tombstone: it is JSON-encoded like any other value, as ``null``.
"""


def pass_tombstones(serializer: Callable[[Any], bytes]) -> Callable[[Any], bytes | None]:
    """Wrap a value serializer so that ``TOMBSTONE`` becomes a null value and never reaches it."""

    @functools.wraps(serializer)
    def serialize(value: Any) -> bytes | None:
        return None if value is TOMBSTONE else serializer(value)

    return serialize
