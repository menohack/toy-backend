"""M0: every store receives every ping each store sent, exactly once.

Needs the echo services: docker compose --profile echo up -d --build
"""
from __future__ import annotations

import unittest

import stack

STORES = ("pg", "mongo", "redis")


def counters() -> dict[str, dict[str, int]]:
    rows = {
        "pg": stack.postgres("echo-pg-db", "echo", "SELECT name, value FROM echo_counters"),
        "mongo": stack.mongo("echo-mongo-db", "echo",
                             "db.counters.find().forEach(d => print(d._id + ' ' + d.value))").splitlines(),
        "redis": [f"{k} {v}" for k, v in stack.pairs(stack.redis("echo-redis-db", "HGETALL echo:counters")).items()],
    }
    return {store: {name: int(value) for name, value in map(str.split, lines)} for store, lines in rows.items()}


def differences(seen: dict[str, dict[str, int]]) -> list[str]:
    """Fewer received than sent is a lost or stuck message; more is one processed twice."""
    return [f"{to} received {got} of the {sent} pings {source} sent"
            for source in STORES for to in STORES
            if (got := seen[to].get(f"recv:{source}", 0)) != (sent := seen[source].get("sent", 0))]


class Echo(unittest.TestCase):
    def test_every_ping_reaches_every_store_exactly_once(self):
        pingers = stack.docker("compose", "--profile", "echo", "ps", "-q", *(f"echo-{s}" for s in STORES)).stdout.split()
        self.assertGreaterEqual(len(pingers), len(STORES), "start them: docker compose --profile echo up -d --build")
        # Compose only waits for the pingers to run, and pausing one before its first ping would prove nothing.
        stack.poll(counters, lambda c: all(c[store].get("sent", 0) for store in STORES), timeout_s=60, interval_s=1)
        try:
            for container in pingers:
                stack.docker("exec", container, "touch", "/tmp/pause")
            seen = stack.poll(counters, lambda c: not differences(c), timeout_s=60, interval_s=1)
        finally:
            for container in pingers:
                stack.docker("exec", container, "rm", "-f", "/tmp/pause")
        print({store: dict(sorted(values.items())) for store, values in seen.items()})
        self.assertEqual(differences(seen), [])
        for store in STORES:
            self.assertGreater(seen[store].get("sent", 0), 0, f"{store} sent no pings, so this proves nothing")


if __name__ == "__main__":
    unittest.main(verbosity=2)
