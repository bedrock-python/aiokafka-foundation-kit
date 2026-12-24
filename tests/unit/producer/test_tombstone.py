"""Unit tests for the TOMBSTONE marker."""

from __future__ import annotations

import copy
import pickle

import pytest

from aiokafka_foundation_kit import TOMBSTONE
from aiokafka_foundation_kit.utils.json import dumps_bytes


@pytest.mark.parametrize(
    "duplicate",
    [copy.copy, copy.deepcopy, lambda value: pickle.loads(pickle.dumps(value))],  # noqa: S301
    ids=["copy", "deepcopy", "pickle"],
)
def test__tombstone__copied__is_the_same_marker(duplicate):
    # Act
    result = duplicate({"value": TOMBSTONE})

    # Assert
    assert result["value"] is TOMBSTONE


def test__tombstone__inside_a_payload__is_rejected():
    # Act / Assert
    with pytest.raises(TypeError):
        dumps_bytes({"name": TOMBSTONE})


def test__tombstone__repr__is_its_name():
    # Act / Assert
    assert repr(TOMBSTONE) == "TOMBSTONE"
