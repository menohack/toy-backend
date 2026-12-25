"""M1: signup, login and me through the load balancer, and a burst of concurrent traffic.

More instances: docker compose up -d --build --scale gateway=3 --scale account=2
"""
from __future__ import annotations

import http.client
import time
import unittest
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import stack

HTTP_WORKERS = 64  # the gateway's default


def credentials(username: str, password: str = stack.PASSWORD) -> dict[str, str]:
    return {"username": username, "password": password}


class Accounts(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.prefix = stack.run_id("r")
        cls.name = f"{cls.prefix}_alice"
        cls.token = stack.signup(cls.name)

    def test_signup_refuses_a_taken_name_and_bad_input(self):
        for label, body, status in (
            ("taken name", credentials(self.name), 409),
            ("bad username", credentials("a!"), 400),
            ("short password", credentials(f"{self.prefix}_bob", "short"), 400),
            ("not json", "nope", 400),
        ):
            with self.subTest(label):
                self.assertEqual(stack.call("POST", "/signup", body=body).status, status)

    def test_login_needs_the_right_password_of_a_known_player(self):
        for label, body, status in (
            ("right password", credentials(self.name), 200),
            ("wrong password", credentials(self.name, "wrong-password"), 401),
            ("unknown player", credentials(f"{self.prefix}_nobody"), 401),
        ):
            with self.subTest(label):
                self.assertEqual(stack.call("POST", "/login", body=body).status, status)

    def test_me_is_the_player_the_token_names(self):
        reply = stack.call("GET", "/me", self.token)
        self.assertEqual((reply.status, reply.body.get("username")), (200, self.name))
        self.assertEqual(stack.call("GET", "/me").status, 401)
        # Not the signature's last character: it has unused bits, so another one can decode to the same signature.
        signed, signature = self.token.rsplit(".", 1)
        tampered = f"{signed}.{'x' if signature[0] != 'x' else 'y'}{signature[1:]}"
        self.assertEqual(stack.call("GET", "/me", tampered).status, 401)


class Burst(unittest.TestCase):
    def test_every_signup_makes_one_account_created_event(self):
        run = stack.run_id("b")
        names = [f"{run}_u{i}" for i in range(stack.BURST)]
        replies = {}
        with ThreadPoolExecutor(25) as pool:
            for path in ("/signup", "/login"):
                replies[path] = Counter(pool.map(lambda n: stack.call("POST", path, body=credentials(n)).status, names))
        print({path: dict(statuses) for path, statuses in replies.items()})
        # A 504 is not a refusal: the request is still in Kafka and its account is still created.
        self.assertLessEqual(set(replies["/signup"]), {201, 504})
        self.assertLessEqual(set(replies["/login"]), {200, 504} if 504 not in replies["/signup"] else {200, 401, 504})

        def created() -> dict[str, int]:
            ids: dict[str, set[str]] = {name: set() for name in names}
            for event in stack.events("account.created"):
                if (name := event["payload"].get("username")) in ids:
                    ids[name].add(event["event_id"])
            return {name: len(found) for name, found in ids.items()}

        counts = stack.poll(created, lambda c: all(c.values()), timeout_s=30)
        self.assertEqual({name: n for name, n in counts.items() if n != 1}, {})

        served = {c: stack.docker("logs", c).stderr.count(" -> ")
                  for c in stack.docker("compose", "ps", "-q", "gateway").stdout.split()}
        print(f"requests served per gateway instance: {list(served.values())}")
        self.assertTrue(served and all(served.values()), f"an instance the load balancer never used: {served}")


class KeepAlive(unittest.TestCase):
    def test_more_open_connections_than_gateway_workers_are_all_served(self):
        token = stack.signup(stack.run_id("k"))
        gateways = len(stack.docker("compose", "ps", "-q", "gateway").stdout.split())
        clients = gateways * HTTP_WORKERS * 3 // 2
        address = stack.gateway_url().removeprefix("http://")
        start = time.monotonic()

        def client(_: int) -> Counter[int]:
            """Asks at the same moments as every other client, so the requests overlap, and keeps its connection open between them."""
            statuses: Counter[int] = Counter()
            connection = http.client.HTTPConnection(address, timeout=30)
            try:
                # Longer than two health checks take to time out, which is when the load balancer drops a gateway.
                for second in range(0, 13, 3):
                    time.sleep(max(0, start + second - time.monotonic()))
                    connection.request("GET", "/me", headers={"Authorization": f"Bearer {token}"})
                    with connection.getresponse() as reply:
                        reply.read()
                        statuses[reply.status] += 1
            finally:
                connection.close()
            return statuses

        with ThreadPoolExecutor(clients) as pool:
            total = sum(pool.map(client, range(clients)), Counter())
        self.assertEqual(total, {200: clients * 5}, f"{clients} clients, {gateways} gateways")


if __name__ == "__main__":
    unittest.main(verbosity=2)
