"""The endpoint the example dials by default, and the player URL it prints for it."""

import base64
import json
from typing import Any

import pytest
from videojs_stream import stream


def token(root: str) -> str:
    payload = base64.urlsafe_b64encode(json.dumps({"root": root}).encode()).decode().rstrip("=")
    return f"header.{payload}.signature"


def printed_url(argv: list[str]) -> str:
    entries: list[dict[str, Any]] = []
    stream.print_player_url(stream.parse_args(["--namespace", "live/tv", *argv]), lambda _event, f: entries.append(f))
    return str(entries[0]["src"]).split("#")[0]


@pytest.mark.parametrize(
    ("root", "argv", "expected"),
    [
        ("acme/rooms", [], "moqt://relay.mux.global/acme/rooms"),
        ("/acme/", [], "moqt://relay.mux.global/acme"),
        ("", [], "moqt://relay.mux.global/"),
        ("acme", ["--url", "https://ord.relay.mux.global/acme"], "moqt://ord.relay.mux.global/acme"),
        ("acme", ["--url", "https://relay.mux.global"], "moqt://relay.mux.global/"),
        ("acme", ["--room", "acme/a"], "moqt://relay.mux.global/acme/a"),
    ],
)
def test_the_player_url_is_where_the_publisher_connects(
    monkeypatch: pytest.MonkeyPatch, root: str, argv: list[str], expected: str
) -> None:
    monkeypatch.delenv("RELAY_URL", raising=False)
    monkeypatch.setenv("RELAY_TOKEN", token(root))
    assert printed_url(argv) == expected


def test_relay_url_is_used_as_given(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("RELAY_URL", "https://ord.relay.mux.global/acme")
    monkeypatch.setenv("RELAY_TOKEN", token("other"))
    assert stream.parse_args([]).url == "https://ord.relay.mux.global/acme"


def test_without_a_url_the_sdk_picks_the_endpoint(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("RELAY_URL", raising=False)
    monkeypatch.setenv("RELAY_TOKEN", token("acme"))
    assert stream.parse_args([]).url is None
