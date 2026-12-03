#!/usr/bin/env python3
"""Opt-in live check of a supervised publisher and subscriber across a relay drain (``spec/behavior.md``,
"Rotation": a GOAWAY rotates). In Python over native QUIC.

The Python twin of ``ts/scripts/probe-goaway-drain.mjs``. Excluded from ``mise run python:check``'s tests.

It starts two moq-relay processes on loopback, relay-1 on 127.0.0.1:RELAY_PORT and relay-2 on the next port, each
meshed to the other, with a fresh self-signed certificate and anonymous access. The clients dial the region name
``https://relay.test:RELAY_PORT``, which a routing variable the probe controls points at relay-1: the clients'
transport factory dials whichever relay the name points at, as a regional load balancer or DNS would. A supervised
publisher writes one object every FRAME_MS (a group every GROUP_MS) on one track, and a supervised subscriber in the
same process wants it, following generations. After WARMUP_MS the name is pointed at relay-2, and STEER_LEAD_MS later
relay-1 gets SIGTERM with ``--drain-timeout DRAIN_TIMEOUT``: it sends GOAWAY and serves on until the timeout. The
probe prints, as JSON, the longest gap between objects received around the drain, the objects lost, every status
change and generation, and exits 1 if the gap reaches MAX_GAP_MS or more than MAX_LOST objects are lost.

SIGNAL=SIGKILL makes it a crash instead: relay-1 dies without a GOAWAY or a CONNECTION_CLOSE, and the clients on it
notice only when their QUIC idle timeout passes; ``detectionMs`` is the time from the kill to the subscriber's
``reconnecting``. PUBLISHER_RELAY=2 puts the publisher on relay-2 from the start, so the crash takes only the
subscriber's connection, as when a publisher and its subscriber sit on different relays of a region. For a crash run,
set MAX_GAP_MS and MAX_LOST to what it may lose, or read the numbers and ignore the exit code.

Environment: MOQ_RELAY (path to the moq-relay binary, required; measured with 0.17.18), RELAY_PORT (default 15443),
WARMUP_MS (3000), STEER_LEAD_MS (500), DRAIN_TIMEOUT (10s), AFTER_MS (time to run after the signal, default 13000),
FRAME_MS (20), GROUP_MS (1000), MAX_GAP_MS (100), MESH (1; 0 runs the relays unmeshed), RELAY_LOG (a directory for
the relays' logs; default the temporary directory, which is removed unless the run fails), SIGNAL (SIGTERM),
PUBLISHER_RELAY (1), MAX_LOST (0).

    MOQ_RELAY=~/.cargo/bin/moq-relay uv run python scripts/probe_goaway_drain.py
"""

from __future__ import annotations

import asyncio
import atexit
import json
import os
import shutil
import signal
import struct
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import Sequence
from itertools import pairwise
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

from aioquic.quic.configuration import QuicConfiguration

from caprid_relay import (
    PublisherGeneration,
    RelayError,
    WantHandlers,
    connect_supervised_publisher,
    connect_supervised_subscriber,
)
from caprid_relay.quic import connect_quic
from moq_core import MoqtObject

env = os.environ
RELAY_BINARY = env.get("MOQ_RELAY")
if not RELAY_BINARY:
    raise SystemExit("MOQ_RELAY (the moq-relay binary) is required")
PORT = int(env.get("RELAY_PORT", "15443"))
WARMUP_MS = float(env.get("WARMUP_MS", "3000"))
STEER_LEAD_MS = float(env.get("STEER_LEAD_MS", "500"))
DRAIN_TIMEOUT = env.get("DRAIN_TIMEOUT", "10s")
AFTER_MS = float(env.get("AFTER_MS", "13000"))
FRAME_MS = float(env.get("FRAME_MS", "20"))
GROUP_MS = float(env.get("GROUP_MS", "1000"))
MAX_GAP_MS = float(env.get("MAX_GAP_MS", "100"))
MESH = env.get("MESH") != "0"
SIGNAL = signal.Signals[env.get("SIGNAL", "SIGTERM")]
PUBLISHER_RELAY = int(env.get("PUBLISHER_RELAY", "1"))
if PUBLISHER_RELAY not in (1, 2):
    raise SystemExit("PUBLISHER_RELAY must be 1 or 2")
MAX_LOST = int(env.get("MAX_LOST", "0"))
RELAY_VERSION = subprocess.run([RELAY_BINARY, "--version"], capture_output=True, check=True).stdout.decode().strip()

DIR = Path(tempfile.mkdtemp(prefix="goaway-drain-"))
LOG_DIR = Path(env.get("RELAY_LOG") or DIR)
CA = DIR / "ca.pem"
CERT = DIR / "cert.pem"
KEY = DIR / "key.pem"
START = time.monotonic()
Event = list[Any]
EVENTS: list[Event] = []
processes: list[subprocess.Popen[bytes]] = []


def now_ms() -> float:
    return (time.monotonic() - START) * 1000


def note(what: str, detail: object = None) -> None:
    EVENTS.append([round(now_ms()), what] if detail is None else [round(now_ms()), what, detail])


def openssl(*args: str | Path) -> None:
    subprocess.run(["openssl", *map(str, args)], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def make_certificates() -> None:
    """A throwaway CA and a leaf it signs: rustls refuses a self-signed CA certificate as the server's own."""
    ec = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes"]
    openssl("req", "-x509", *ec, "-keyout", DIR / "ca-key.pem", "-out", CA, "-days", "7", "-subj", "/CN=probe-ca")
    openssl("req", *ec, "-keyout", KEY, "-out", DIR / "leaf.csr", "-subj", "/CN=relay.test")
    (DIR / "leaf.ext").write_text(
        "subjectAltName=DNS:relay.test,DNS:localhost,IP:127.0.0.1\nbasicConstraints=CA:FALSE\nextendedKeyUsage=serverAuth\n"
    )
    openssl(
        *("x509", "-req", "-in", DIR / "leaf.csr", "-CA", CA, "-CAkey", DIR / "ca-key.pem", "-CAcreateserial"),
        *("-out", CERT, "-days", "7", "-extfile", DIR / "leaf.ext"),
    )


def stop_relays() -> None:
    for process in processes:
        if process.poll() is None:
            process.kill()
    for process in processes:
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pass


def start_relays() -> list[int]:
    ports = [PORT, PORT + 1]
    for index, listen in enumerate(ports):
        peer = ports[1 - index]
        args = [
            *("--listen", f"127.0.0.1:{listen}"),
            *("--listen-tls-cert", str(CERT), "--listen-tls-key", str(KEY)),
            *("--auth-public", "**"),
            *("--drain-timeout", DRAIN_TIMEOUT),
            *("--log-level", "info"),
        ]
        if MESH:
            args += [
                *("--cluster-connect", f"https://127.0.0.1:{peer}/"),
                *("--connect-tls-root", str(CA)),
                *("--connect-version", "moq-transport-22"),
            ]
        log = (LOG_DIR / f"relay-{index + 1}.log").open("wb")
        assert RELAY_BINARY is not None
        processes.append(subprocess.Popen([RELAY_BINARY, *args], stdin=subprocess.DEVNULL, stdout=log, stderr=log))
        log.close()
    return ports


async def watch_exit(index: int) -> None:
    process = processes[index]
    while process.poll() is None:
        await asyncio.sleep(0.05)
    code = process.returncode
    note(f"relay-{index + 1} exited", {"code": code if code >= 0 else None, "signal": -code if code < 0 else None})


async def main() -> int:
    ports = start_relays()
    watchers = [asyncio.ensure_future(watch_exit(index)) for index in range(len(ports))]

    # The region name: the relay ``relay.test`` points at, which the transport factory dials.
    routed = ports[0]
    dials: list[list[Any]] = []
    configuration_ca = str(CA)

    def create_transport(url: str, protocols: Sequence[str], *, pinned: int | None = None) -> Any:
        target = urlsplit(url)
        host, port = target.hostname, target.port
        if host == "relay.test":
            host, port = "127.0.0.1", routed if pinned is None else pinned
        dials.append([round(now_ms()), str(port)])
        # Only the authority is rewritten: the query string carries the jwt the relay needs.
        netloc = host if port is None else f"{host}:{port}"
        return connect_quic(
            urlunsplit(target._replace(netloc=netloc or "")),
            protocols,
            configuration=QuicConfiguration(is_client=True, cafile=configuration_ca),
        )

    await asyncio.sleep(0.5)
    url = f"https://relay.test:{PORT}/"
    root = ["goaway-drain", str(uuid.uuid4())]

    def get_token() -> None:
        return None

    def on_generation(generation: PublisherGeneration) -> None:
        note("publisher generation", generation.generation)

    def publisher_status(status: str, error: BaseException | None) -> None:
        note(f"publisher {status}", None if error is None else str(error))

    reconnecting_at: float | None = None  # When the subscriber first went ``reconnecting`` after the signal.
    drain_at: float | None = None

    def subscriber_status(status: str, error: BaseException | None) -> None:
        nonlocal reconnecting_at
        note(f"subscriber {status}", None if error is None else str(error))
        if status == "reconnecting" and drain_at is not None and reconnecting_at is None:
            reconnecting_at = now_ms()

    def publisher_transport(url: str, protocols: Sequence[str]) -> Any:
        # On relay-2 throughout with PUBLISHER_RELAY=2, else wherever the name points.
        return create_transport(url, protocols, pinned=ports[1] if PUBLISHER_RELAY == 2 else None)

    publisher = await connect_supervised_publisher(
        url,
        namespace=root,
        get_token=get_token,
        create_transport=publisher_transport,
        on_status=publisher_status,
        on_generation=on_generation,
    )
    track = publisher.register_track("frames")

    arrivals: list[tuple[float, int]] = []
    subscriber = await connect_supervised_subscriber(
        url, get_token=get_token, create_transport=create_transport, on_status=subscriber_status
    )

    def on_object(obj: MoqtObject) -> None:
        arrivals.append((now_ms(), struct.unpack_from(">I", obj.payload)[0]))

    subscriber.want(
        "frames",
        root,
        "frames",
        WantHandlers(
            on_object=on_object,
            on_switched=lambda _info: note("subscriber switched"),
            on_restarted=lambda reason, _namespace: note("subscriber restarted", reason),
            on_error=lambda error: note("want error", str(error)),
        ),
        generations=True,
    )

    sequence = 0
    sent_at: list[float] = []  # When each sequence number was sent, by sequence number.
    group: Any = None
    group_started = float("-inf")
    outcomes: dict[str, int] = {}

    async def send() -> None:
        nonlocal sequence, group, group_started
        payload = struct.pack(">I", sequence) + bytes(196)
        sent_at.append(now_ms())
        sequence += 1
        try:
            now = now_ms()
            if group is None or group.closed or now - group_started >= GROUP_MS:
                if group is not None and not group.closed:
                    try:
                        await group.close()
                    except Exception:
                        pass
                group = await track.open_group(payload)
                group_started = now
            else:
                await group.write(payload)
            outcomes["sent"] = outcomes.get("sent", 0) + 1
        except Exception as error:
            group = None
            kind = error.code if isinstance(error, RelayError) else "error"
            outcomes[str(kind)] = outcomes.get(str(kind), 0) + 1

    sending: asyncio.Future[None] = asyncio.get_running_loop().create_future()
    sending.set_result(None)

    async def send_after(previous: asyncio.Future[None]) -> None:
        await previous
        await send()

    async def ticker() -> None:
        nonlocal sending
        while True:
            await asyncio.sleep(FRAME_MS / 1000)
            sending = asyncio.ensure_future(send_after(sending))

    timer = asyncio.ensure_future(ticker())

    await asyncio.sleep(WARMUP_MS / 1000)
    steered_at = now_ms()
    routed = ports[1]
    note("steered to relay-2")
    await asyncio.sleep(STEER_LEAD_MS / 1000)
    drain_at = now_ms()
    processes[0].send_signal(SIGNAL)
    note(f"relay-1 {SIGNAL.name}")
    await asyncio.sleep(AFTER_MS / 1000)
    timer.cancel()
    await sending
    stopped_at = now_ms()
    sent = sequence
    await asyncio.sleep(0.5)

    # Around the drain: from a second before steering to the end. The longest gap between arrivals, the silence from
    # the last arrival to when the writer stopped included (delivery that never resumed is a gap too), and every
    # sequence number sent in that window that never arrived.
    window_start = steered_at - 1000
    in_window = [arrival for arrival in arrivals if arrival[0] >= window_start]
    marks = [window_start, *(time for time, _ in in_window), stopped_at]
    longest_gap = 0.0
    gap_at: int | None = None
    for previous, current in pairwise(marks):
        gap = current - previous
        if gap > longest_gap:
            longest_gap = gap
            gap_at = round(previous - drain_at)
    received = {seq for _, seq in arrivals}
    # The first object sent in the window, not the first received: one lost at the window's start counts too.
    first_in_window = next((seq for seq, time_sent in enumerate(sent_at) if time_sent >= window_start), sent)
    # Every object sent from the window's start counts, up to the last: the probe waited half a second after the
    # writer stopped for those in flight, so delivery that stopped during the drain counts as lost, not as a short run.
    last_received = max(received, default=-1)
    lost = [seq for seq in range(first_in_window, sent) if seq not in received]
    duplicates = len(arrivals) - len(received)

    summary = {
        "relay": RELAY_VERSION,
        "mesh": MESH,
        "signal": SIGNAL.name,
        "publisherRelay": PUBLISHER_RELAY,
        "drainTimeout": DRAIN_TIMEOUT,
        "steerLeadMs": STEER_LEAD_MS,
        "frameMs": FRAME_MS,
        "sent": sent,
        "received": len(received),
        "duplicates": duplicates,
        "longestGapMs": round(longest_gap),
        "longestGapStartsMsAfterSignal": gap_at,
        "detectionMs": None if reconnecting_at is None else round(reconnecting_at - drain_at),
        "lost": len(lost),
        "lostSequences": lost[:50],
        "lastReceived": last_received,
        "writes": outcomes,
        "publisherStatus": publisher.status,
        "subscriberStatus": subscriber.status,
        "dials": dials,
        "events": EVENTS,
    }
    passed = (
        longest_gap < MAX_GAP_MS
        and len(lost) <= MAX_LOST
        and publisher.status == "live"
        and subscriber.status == "live"
    )
    print(json.dumps({"result": "PASS" if passed else "FAIL", **summary}, indent=2))
    subscriber.close()
    try:
        await publisher.close()
    except Exception:
        pass
    for watcher in watchers:
        watcher.cancel()
    return 0 if passed else 1


def run() -> int:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    atexit.register(stop_relays)

    def terminate(_signal: int, _frame: object) -> None:
        stop_relays()
        os._exit(1)

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, terminate)
    code = 1
    try:
        make_certificates()
        # Nothing here should take long: a run that hangs fails, with the relays stopped.
        code = asyncio.run(asyncio.wait_for(main(), (WARMUP_MS + STEER_LEAD_MS + AFTER_MS + 30_000) / 1000))
    except TimeoutError:
        print(f"timed out; relay logs in {LOG_DIR}", file=sys.stderr)
    finally:
        stop_relays()
    if code == 0 and env.get("RELAY_LOG") is None:
        shutil.rmtree(DIR, ignore_errors=True)
    else:
        print(f"relay logs in {LOG_DIR}", file=sys.stderr)
    return code


if __name__ == "__main__":
    sys.exit(run())
