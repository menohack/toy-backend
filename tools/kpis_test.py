from __future__ import annotations

import contextlib
import io
import unittest
from unittest import mock

import kpis
from workspace import WorkspaceError

BUSY = {"_id": "2026-12-24T19:20", "counts": {"account_created": 41}, "matches_by_queue": {"duel": 20, "brawl": 10},
        "queue_wait_ms": [225, 31, 30], "coins_granted": 25000, "orders": {"COMPLETE": 80, "FAILED": 79}, "coins_spent": 24000}


def run(*args: str, **docker) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    with mock.patch.object(kpis.workspace, "docker", **docker), contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        return kpis.main(list(args)), out.getvalue(), err.getvalue()


class Table(unittest.TestCase):
    def test_a_minute_shows_every_kpi(self):
        self.assertEqual(kpis.row(BUSY), ("2026-12-24T19:20", "41", "20/10", "31/225", "25000", "80/79", "24000"))

    def test_a_minute_with_only_a_signup_shows_zeros_and_no_wait(self):
        self.assertEqual(kpis.row({"_id": "2026-12-24T19:19", "counts": {"account_created": 1}}),
                         ("2026-12-24T19:19", "1", "0/0", "-/-", "0", "0/0", "0"))

    def test_columns_line_up(self):
        self.assertEqual(len({len(line) for line in kpis.table([BUSY]).splitlines()}), 1)


class Command(unittest.TestCase):
    def test_it_asks_for_the_minutes_given(self):
        with mock.patch.object(kpis.workspace, "docker", return_value='[{"_id": "2026-12-24T19:19"}]') as docker, \
                contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(kpis.main(["5"]), 0)
        self.assertIn("limit(5)", docker.call_args.args[-1])

    def test_no_data_and_no_stack_are_reported(self):
        self.assertEqual(run(return_value="[]")[0], 1)
        code, _, err = run(side_effect=WorkspaceError("service telemetry-db is not running"))
        self.assertEqual(code, 1)
        self.assertIn("not running", err)

    def test_a_bad_count_never_reaches_docker(self):
        for args in (("0",), ("-1",), ("ten",), ("1", "2")):
            with mock.patch.object(kpis.workspace, "docker") as docker, contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(kpis.main(list(args)), 2)
            docker.assert_not_called()


if __name__ == "__main__":
    unittest.main()
