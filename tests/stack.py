"""The running Compose stack, as the end-to-end tests see it: HTTP through the load balancer, and each store's own client.

Settings come from the environment: BOTS (40), BURST (200), ADMIN_KEY, and URL to reach the gateway some other way.
Everything runs against this checkout's own stack, from WSL or from Windows.
"""
from __future__ import annotations

import contextlib
import json
import os
import subprocess
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from typing import TypeVar

ROOT = Path(__file__).resolve().parents[1]
BOTS = int(os.environ.get("BOTS", "40"))
BURST = int(os.environ.get("BURST", "200"))
ADMIN_KEY = os.environ.get("ADMIN_KEY", "dev-admin-key")
PASSWORD = "correct-horse-battery"

T = TypeVar("T")


@dataclass(frozen=True)
class Response:
    status: int
    body: dict


@dataclass(frozen=True)
class BotRun:
    exit_code: int
    report: str
    matches: list[str]


def docker(*args: str, stdin: str = "", check: bool = True) -> subprocess.CompletedProcess[str]:
    argv = [*(["wsl.exe", "-e"] if os.name == "nt" else []), "docker", *args]
    proc = subprocess.run(argv, cwd=ROOT, input=stdin, capture_output=True, encoding="utf-8", errors="replace")
    if check and proc.returncode != 0:
        raise RuntimeError(f"{' '.join(argv)} exited with {proc.returncode}\n{proc.stderr.strip()}")
    return proc


def client(service: str, *command: str, stdin: str = "") -> str:
    """The output of a program run inside one of the stack's containers."""
    return docker("compose", "exec", "-T", service, *command, stdin=stdin).stdout


def postgres(service: str, database: str, sql: str) -> list[str]:
    """One line per row, columns separated by a space."""
    return client(service, "psql", "-U", "toy", "-d", database, "-v", "ON_ERROR_STOP=1", "-qtA", "-F", " ", stdin=sql).splitlines()


def unbalanced_wallets() -> list[str]:
    return postgres("inventory-db", "inventory",
                    "SELECT w.player_id, w.coins, COALESCE(sum(l.delta), 0) FROM wallets w LEFT JOIN ledger l USING (player_id) "
                    "GROUP BY w.player_id, w.coins HAVING w.coins <> COALESCE(sum(l.delta), 0)")


def mongo(service: str, database: str, script: str) -> str:
    return client(service, "mongosh", "--quiet", database, "--eval", script).strip()


def redis(service: str, *commands: str) -> list[str]:
    """The reply lines of the commands, in order."""
    return client(service, "redis-cli", stdin="".join(f"{c}\n" for c in commands)).splitlines()


def pairs(lines: list[str]) -> dict[str, str]:
    """A redis hash or scored set, which arrives as alternating names and values. redis-cli prints an empty one as one blank line."""
    return {} if lines == [""] else dict(zip(lines[::2], lines[1::2], strict=True))


def poll(read: Callable[[], T], accept: Callable[[T], bool], timeout_s: float = 15, interval_s: float = 0.2) -> T:
    """The first value accepted, or the last one seen once time is up, for the caller to assert on."""
    deadline = time.monotonic() + timeout_s
    while True:
        value = read()
        if accept(value) or time.monotonic() >= deadline:
            return value
        time.sleep(interval_s)


@cache
def gateway_url() -> str:
    if url := os.environ.get("URL"):
        return url
    address = docker("compose", "port", "lb", "8000").stdout.strip()
    # Not localhost: Windows tries ::1 first, and WSL can leave that connection hanging until it times out.
    url = f"http://127.0.0.1:{address.rsplit(':', 1)[1]}"
    health = poll(lambda: _send("GET", f"{url}/healthz", None, {}), lambda r: r.status == 200, timeout_s=60, interval_s=1)
    if health.status != 200:
        raise RuntimeError(f"no ready gateway behind {url}: last answer {health}")
    return url


def _send(method: str, url: str, data: bytes | None, headers: dict[str, str]) -> Response:
    """Status 0 means no answer: the connection was refused, dropped or timed out."""
    request = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=30) as reply:
            status, text = reply.status, reply.read()
    except urllib.error.HTTPError as reply:
        with reply:
            status, text = reply.code, reply.read()
    except OSError as exc:
        return Response(0, {"error": str(exc)})
    try:
        body = json.loads(text)
    except ValueError:
        body = {}
    return Response(status, body if isinstance(body, dict) else {})


def call(method: str, path: str, token: str | None = None, body: object = None, headers: dict[str, str] | None = None) -> Response:
    """A str body is sent as it is, anything else as JSON."""
    sent = dict(headers or {})
    if token is not None:
        sent["Authorization"] = f"Bearer {token}"
    data = None
    if body is not None:
        sent["Content-Type"] = "application/json"
        data = (body if isinstance(body, str) else json.dumps(body)).encode()
    return _send(method, gateway_url() + path, data, sent)


def run_id(prefix: str) -> str:
    """A username prefix no earlier run used, on a stack that keeps its data."""
    return f"{prefix}{time.time_ns() // 1_000_000}"


def signup(username: str) -> str:
    """The new player's token."""
    reply = call("POST", "/signup", body={"username": username, "password": PASSWORD})
    if reply.status != 201:
        raise RuntimeError(f"signup {username}: {reply}")
    return reply.body["token"]


def events(*topics: str) -> list[dict]:
    """Every event the topics hold."""
    out = client("kafka", "/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", "kafka:9092",
                 "--include", "|".join(topics), "--from-beginning", "--timeout-ms", "6000")
    return [json.loads(line) for line in out.splitlines() if line.startswith("{")]


def run_bots(*args: str) -> BotRun:
    docker("compose", "--profile", "tools", "build", "-q", "botclient")
    gateway_url()  # returns once a gateway is ready: Compose only waits for it to run
    proc = docker("compose", "run", "--rm", "-T", "botclient", "--bots", str(BOTS), *args, check=False)
    lines = proc.stdout.splitlines()
    report = "\n".join(line for line in lines if not line.startswith("match ")) or proc.stderr.strip()
    print(report)
    return BotRun(proc.returncode, report, [line.split()[1] for line in lines if line.startswith("match ")])


def set_live_config(key: str, value: object, until: str | None = None, admin_key: str | None = None) -> Response:
    body = {"value": value} if until is None else {"value": value, "until": until}
    return call("PUT", f"/admin/liveops/{key}", body=body, headers={"X-Admin-Key": ADMIN_KEY if admin_key is None else admin_key})


def publish_live_config(service: str, key: str, value: object, until: str | None = None) -> None:
    """Set a key, and return once every instance of the service has applied it."""
    reply = set_live_config(key, value, until)
    if reply.status != 200:
        raise RuntimeError(f"setting {key} to {value}: {reply}")
    applied = f"(rev {reply.body['rev']})"
    waiting = docker("compose", "ps", "-q", service).stdout.split()
    if not waiting:
        raise RuntimeError(f"no {service} is running")

    def behind() -> list[str]:
        logs = {c: docker("logs", "--since", "5m", c) for c in waiting}
        return [c for c, log in logs.items()
                if not any(f" liveops {key} = " in line and line.endswith(applied) for line in log.stderr.splitlines())]

    if left := poll(behind, lambda found: not found):
        raise RuntimeError(f"{service} instances that never applied {key} {applied}: {left}")


@contextlib.contextmanager
def live_config(service: str, key: str, value: object, until: str | None = None) -> Iterator[None]:
    """The setting, for as long as the block runs."""
    try:
        publish_live_config(service, key, value, until)
        yield
    finally:
        publish_live_config(service, key, None)
