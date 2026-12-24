"""M3: the read APIs, then that every projection agrees with its source after a run of bots.

The projections are compared for every player the stack holds, so nothing else may play on it meanwhile.
"""
from __future__ import annotations

import json
import subprocess
import sys
import unittest

import stack


class ReadApis(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.token = stack.signup(f"{stack.run_id('p')}_carol")

    def when(self, path: str, ready) -> stack.Response:
        reply = stack.poll(lambda: stack.call("GET", path, self.token), lambda r: r.status == 200 and ready(r.body))
        self.assertEqual(reply.status, 200, reply)
        return reply

    def test_a_new_player_gets_a_fresh_profile(self):
        body = self.when("/profile", lambda b: True).body
        self.assertEqual((body.get("mmr"), body.get("level")), (1000, 1))

    def test_a_new_player_gets_starter_coins(self):
        self.assertEqual(self.when("/inventory", lambda b: b.get("coins") == 500).body.get("coins"), 500)

    def test_a_new_player_is_ranked(self):
        self.assertIn("me", self.when("/leaderboards/mmr?limit=3", lambda b: "me" in b).body)

    def test_an_unknown_board_and_a_missing_token_are_refused(self):
        self.assertEqual(stack.call("GET", "/leaderboards/nope", self.token).status, 404)
        self.assertEqual(stack.call("GET", "/profile").status, 401)


class Projections(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.bots = stack.run_bots()

    def test_every_bot_sees_its_match_in_profile_and_inventory(self):
        self.assertEqual(self.bots.exit_code, 0, self.bots.report)

    def test_leaderboard_and_matchmaking_hold_every_players_mmr(self):
        def disagreements() -> list[str]:
            nonlocal profiles
            lines = stack.mongo("profile-db", "profile",
                                "db.profiles.find({}, {mmr: 1}).forEach(p => print(p._id + ' ' + p.mmr))").splitlines()
            profiles = {player: int(mmr) for player, mmr in map(str.split, lines)}
            copies = {"leaderboard": stack.pairs(stack.redis("leaderboard-db", "ZRANGE lb:board:mmr 0 -1 WITHSCORES")),
                      "matchmaking": stack.pairs(stack.redis("matchmaking-db", "HGETALL mm:mmr"))}
            return [f"{name} has {copy.get(player)} for {player}, profile has {mmr}"
                    for name, copy in copies.items() for player, mmr in profiles.items()
                    if player not in copy or float(copy[player]) != mmr]

        profiles: dict[str, int] = {}
        found = stack.poll(disagreements, lambda d: not d)
        self.assertEqual(found, [])
        self.assertTrue(profiles, "profile holds no players")
        drift = sum(mmr - 1000 for mmr in profiles.values())
        print(f"{len(profiles)} profiles agree; total MMR drift from 1000 each: {drift} (Elo is zero-sum up to rounding)")

    def test_every_wallet_equals_its_ledger(self):
        self.assertGreater(int(stack.postgres("inventory-db", "inventory", "SELECT count(*) FROM wallets")[0]), 0)
        self.assertEqual(stack.unbalanced_wallets(), [])

    def test_telemetry_stored_every_match_and_reports_on_it(self):
        self.assertTrue(self.bots.matches, "no match was played")
        query = f"db.events.countDocuments({{type: 'match.completed', key: {{$in: {json.dumps(self.bots.matches)}}}}})"
        stored = stack.poll(lambda: int(stack.mongo("telemetry-db", "telemetry", query)),
                            lambda n: n == len(self.bots.matches))
        self.assertEqual(stored, len(self.bots.matches))
        kpis = subprocess.run([sys.executable, str(stack.ROOT / "tools/kpis.py"), "5"], capture_output=True, text=True)
        print(kpis.stdout)
        self.assertEqual(kpis.returncode, 0, kpis.stderr)


if __name__ == "__main__":
    unittest.main(verbosity=2)
