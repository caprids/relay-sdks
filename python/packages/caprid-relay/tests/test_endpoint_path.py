"""The path of an endpoint: the cases come from ``spec/vectors/endpoint-path.json`` and run in every SDK, per the
Endpoint rule in ``spec/behavior.md``.
"""

import json
from pathlib import Path

import pytest

from caprid_relay.room_endpoint import _parse_endpoint

VECTORS = json.loads(
    (Path(__file__).parents[4] / "spec" / "vectors" / "endpoint-path.json").read_text(encoding="utf-8")
)["cases"]


@pytest.mark.parametrize("vector", VECTORS, ids=[vector["name"] for vector in VECTORS])
def test_removes_dot_segments_and_nothing_else(vector: dict[str, str]) -> None:
    assert _parse_endpoint(vector["url"])[0] == vector["expected"]
