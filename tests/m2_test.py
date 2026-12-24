"""M2: the ticket API, then bots through the whole match loop.

More instances: docker compose up -d --build --scale gateway=3 --scale matchmaking=2 --scale director=2 --scale gameserver=3
"""
from __future__ import annotations

import unittest

import stack

TICKETS = "/matchmaking/tickets"
MATCH_TOPICS = ("match.formed", "match.allocated", "match.completed")


class Tickets(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        run = stack.run_id("m")
        cls.alice, cls.bob = stack.signup(f"{run}_alice"), stack.signup(f"{run}_bob")

    def test_a_player_has_one_ticket_that_only_they_can_see_and_cancel(self):
        # brawl needs four players, so a lone ticket stays searching.
        first = stack.call("POST", TICKETS, self.alice, {"queue": "brawl"})
        self.assertEqual(first.status, 202, first)
        ticket = f"{TICKETS}/{first.body['ticket_id']}"
        self.addCleanup(stack.call, "DELETE", ticket, self.alice)

        again = stack.call("POST", TICKETS, self.alice, {"queue": "brawl"})
        self.assertEqual((again.status, again.body.get("ticket_id")), (202, first.body["ticket_id"]))
        seen = stack.call("GET", ticket, self.alice)
        self.assertEqual((seen.status, seen.body.get("status")), (200, "searching"))

        self.assertEqual(stack.call("GET", ticket, self.bob).status, 404)
        self.assertEqual(stack.call("DELETE", ticket, self.bob).status, 404)

        self.assertEqual(stack.call("DELETE", ticket, self.alice).status, 200)
        self.assertEqual(stack.call("DELETE", ticket, self.alice).status, 409)
        self.assertEqual(stack.call("GET", ticket, self.alice).body.get("status"), "cancelled")

    def test_a_ticket_needs_a_known_queue_and_a_token(self):
        self.assertEqual(stack.call("POST", TICKETS, self.alice, {"queue": "nope"}).status, 400)
        self.assertEqual(stack.call("POST", TICKETS, body={"queue": "duel"}).status, 401)


class MatchLoop(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.bots = stack.run_bots()

    def test_every_bot_plays_its_match(self):
        self.assertEqual(self.bots.exit_code, 0, self.bots.report)
        self.assertTrue(self.bots.matches, "no match was played")

    def test_each_match_has_one_event_in_each_topic(self):
        found: dict[tuple[str, str], set[str]] = {(m, t): set() for m in self.bots.matches for t in MATCH_TOPICS}
        for event in stack.events(*MATCH_TOPICS):
            ids = found.get((event["payload"].get("match_id"), event["type"]))
            if ids is not None:
                ids.add(event["event_id"])
        self.assertTrue(found, "no match was played")
        self.assertEqual({which: ids for which, ids in found.items() if len(ids) != 1}, {})

    def test_director_completes_each_match_and_frees_every_server_slot(self):
        matches = self.bots.matches
        self.assertTrue(matches, "no match was played")

        def unfinished() -> dict[str, str]:
            states = stack.redis("director-db", *(f"HGET dir:match:{m} status" for m in matches))
            return {m: s for m, s in zip(matches, states, strict=True) if s != "completed"}

        def assigned() -> dict[str, str]:
            servers = stack.redis("director-db", "ZRANGE dir:servers 0 -1")
            slots = stack.redis("director-db", *(f"HGET dir:server:{s} assigned" for s in servers))
            return {s: n for s, n in zip(servers, slots, strict=True) if int(n or 0) != 0}

        self.assertEqual(stack.poll(unfinished, lambda left: not left), {})
        self.assertEqual(stack.poll(assigned, lambda held: not held), {})


if __name__ == "__main__":
    unittest.main(verbosity=2)
