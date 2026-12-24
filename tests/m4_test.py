"""M4: live ops, the store's purchase saga, and that money adds up across store and inventory.

It changes live-ops settings and compares every order the stack holds, so nothing else may play on it meanwhile.
"""
from __future__ import annotations

import datetime
import unittest

import stack

KEYS = {"xp_multiplier": "profile", "store.discount_pct": "store", "queues.closed": "matchmaking"}


def setUpModule():
    for key, service in KEYS.items():
        stack.publish_live_config(service, key, None)


def coins(token: str) -> int | None:
    return stack.call("GET", "/inventory", token).body.get("coins")


def new_player(name: str) -> str:
    token = stack.signup(f"{stack.run_id('s')}_{name}")
    if (seen := stack.poll(lambda: coins(token), lambda c: c == 500)) != 500:
        raise RuntimeError(f"{name} has {seen} coins, not the 500 to start with")
    return token


def order(token: str, item: str, key: str | None = None) -> stack.Response:
    return stack.call("POST", "/store/orders", token, {"item_id": item}, {"Idempotency-Key": key} if key else None)


def settled(token: str, placed: stack.Response) -> dict:
    """The order once it is no longer PENDING."""
    if placed.status != 202:
        raise RuntimeError(f"the order was not accepted: {placed}")
    path = f"/store/orders/{placed.body['order_id']}"
    return stack.poll(lambda: stack.call("GET", path, token), lambda r: r.body.get("status") not in (None, "PENDING")).body


class AdminApi(unittest.TestCase):
    def test_settings_need_the_admin_key_and_valid_values(self):
        for label, reply, status in (
            ("no admin key", stack.set_live_config("xp_multiplier", 2, admin_key=""), 403),
            ("wrong admin key", stack.set_live_config("xp_multiplier", 2, admin_key="wrong"), 403),
            ("unknown key", stack.set_live_config("xp_multipler", 2), 400),
            ("value out of range", stack.set_live_config("xp_multiplier", 50), 400),
            ("bad until", stack.set_live_config("xp_multiplier", 2, until="tomorrow"), 400),
        ):
            with self.subTest(label):
                self.assertEqual(reply.status, status, reply)


class Store(unittest.TestCase):
    def test_an_order_needs_a_known_item_and_a_token(self):
        token = new_player("browser")
        self.assertEqual(stack.call("GET", "/store/catalog", token).status, 200)
        self.assertEqual(order(token, "nope").status, 404)
        self.assertEqual(stack.call("POST", "/store/orders", body={"item_id": "potion"}).status, 401)

    def test_an_order_the_player_cannot_afford_charges_nothing(self):
        token = new_player("poor")
        result = settled(token, order(token, "skin_gold"))
        self.assertEqual((result.get("status"), result.get("reason")), ("FAILED", "insufficient_funds"))
        self.assertEqual(coins(token), 500)

    def test_a_completed_order_charges_the_price_and_grants_the_item(self):
        token = new_player("buyer")
        self.assertEqual(settled(token, order(token, "potion")).get("status"), "COMPLETE")
        inventory = stack.call("GET", "/inventory", token).body
        self.assertEqual(inventory.get("coins"), 450)
        self.assertEqual(inventory.get("items"), [{"item_id": "potion", "qty": 1}])

    def test_a_retried_order_is_the_first_order_and_charged_once(self):
        token, key = new_player("retrier"), stack.run_id("k")
        first, retry = order(token, "shield", key), order(token, "shield", key)
        self.assertEqual(retry.body.get("order_id"), first.body.get("order_id"))
        self.assertIs(retry.body.get("replayed"), True, retry)
        self.assertEqual(order(token, "sword", key).status, 422)
        self.assertEqual(settled(token, first).get("status"), "COMPLETE")
        self.assertEqual(coins(token), 300)


class LiveOps(unittest.TestCase):
    def test_a_sale_reaches_every_buyer_and_ends_by_itself(self):
        # Players spread over store's partitions, and so over its instances.
        buyers = [new_player(f"sale{i}") for i in range(4)]

        def discounts() -> list[int | None]:
            return [stack.call("GET", "/store/catalog", b).body.get("discount_pct") for b in buyers]

        now = int(stack.client("liveops", "date", "+%s"))
        until = datetime.datetime.fromtimestamp(now + 8, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        with stack.live_config("store", "store.discount_pct", 50, until):
            self.assertEqual(discounts(), [50] * 4)
            self.assertIs(stack.call("GET", "/liveops", buyers[0]).body.get("store.discount_pct", {}).get("active"), True)
            bought = settled(buyers[0], order(buyers[0], "potion"))
            self.assertEqual((bought.get("status"), bought.get("price")), ("COMPLETE", 25))
            self.assertEqual(stack.poll(discounts, lambda d: d == [0] * 4), [0] * 4)
            self.assertGreaterEqual(int(stack.client("liveops", "date", "+%s")), now + 8, "the sale ended early")

    def test_a_closed_queue_takes_no_tickets_until_it_reopens(self):
        token = new_player("queuer")
        with stack.live_config("matchmaking", "queues.closed", ["brawl"]):
            self.assertEqual(stack.call("POST", "/matchmaking/tickets", token, {"queue": "brawl"}).status, 409)
        reopened = stack.call("POST", "/matchmaking/tickets", token, {"queue": "brawl"})
        self.assertEqual(reopened.status, 202, reopened)
        stack.call("DELETE", f"/matchmaking/tickets/{reopened.body['ticket_id']}", token)


class Money(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with stack.live_config("profile", "xp_multiplier", 2):
            cls.bots = stack.run_bots("--xp-multiplier", "2")

    def test_every_bot_shops_and_earns_double_xp(self):
        self.assertEqual(self.bots.exit_code, 0, self.bots.report)

    def test_no_order_is_left_pending(self):
        sql = "SELECT order_id FROM orders WHERE status = 'PENDING' AND created_at < now() - interval '2 seconds'"
        self.assertEqual(stack.poll(lambda: stack.postgres("store-db", "store", sql), lambda rows: not rows), [])

    def test_every_wallet_equals_its_ledger(self):
        self.assertEqual(stack.unbalanced_wallets(), [])

    def test_completed_orders_are_the_purchase_ledger(self):
        def rows() -> tuple[list[str], list[str]]:
            return (sorted(stack.postgres("store-db", "store",
                                          "SELECT order_id, player_id, price FROM orders WHERE status = 'COMPLETE'")),
                    sorted(stack.postgres("inventory-db", "inventory",
                                          "SELECT ref, player_id, -delta FROM ledger WHERE reason = 'purchase'")))

        orders, purchases = stack.poll(rows, lambda r: r[0] == r[1])
        print(f"{len(orders)} completed orders, {len(purchases)} purchases in the ledger")
        self.assertTrue(orders, "no order was completed")
        self.assertEqual(sorted(set(orders) ^ set(purchases)), [])
        self.assertEqual(len(orders), len(purchases))

    def test_no_refused_order_was_charged(self):
        refused = set(stack.postgres("store-db", "store", "SELECT order_id FROM orders WHERE status = 'FAILED'"))
        charged = set(stack.postgres("inventory-db", "inventory", "SELECT ref FROM ledger WHERE reason = 'purchase'"))
        self.assertTrue(refused, "no order was refused")
        self.assertEqual(refused & charged, set())


if __name__ == "__main__":
    unittest.main(verbosity=2)
