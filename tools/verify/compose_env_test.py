import unittest

import compose_env

COMPOSE = """\
x-echo: &echo
  build:
    args: { SERVICE: echo, BUILD_CACHE: x }

services:
  # The edge.
  gateway:
    build:
      args: { SERVICE: gateway }
    environment:
      PORT: 8000
    depends_on:
      KAFKA: { condition: x }

  echo-pg:
    <<: *echo
    environment:
      STORE: pg
"""


class Reads(unittest.TestCase):
    def test_finds_every_way_the_code_reads_a_setting(self):
        text = 'toy::env("A", "x"); toy::env_int("B_MS", 1); toy::env_required("C"); std::getenv("D"); other("E");'
        self.assertEqual({"store": {"A", "B_MS", "C", "D"}}, compose_env.reads({"services/store/src/main.cpp": text}))


class Problems(unittest.TestCase):
    def test_a_setting_missing_from_its_service(self):
        found = compose_env.problems({"gateway": {"PORT", "HTTP_WORKERS"}}, COMPOSE, [])
        self.assertEqual(["no service sets HTTP_WORKERS, which gateway reads"], found)

    def test_a_service_that_merges_a_shared_block(self):
        self.assertEqual([], compose_env.problems({"echo": {"STORE"}}, COMPOSE, []))
        self.assertEqual(["no service sets PG_URI, which echo reads"], compose_env.problems({"echo": {"STORE", "PG_URI"}}, COMPOSE, []))

    def test_a_key_outside_environment_does_not_count(self):
        self.assertEqual(1, len(compose_env.problems({"gateway": {"KAFKA"}}, COMPOSE, [])))

    def test_a_named_default_passes_until_it_is_stale(self):
        self.assertEqual([], compose_env.problems({"gateway": {"HTTP_WORKERS"}}, COMPOSE, ["HTTP_WORKERS"]))
        self.assertIn("delete it", compose_env.problems({"gateway": {"PORT"}}, COMPOSE, ["HTTP_WORKERS"])[0])

    def test_a_program_no_service_builds(self):
        self.assertIn("no service", compose_env.problems({"new": {"PORT"}}, COMPOSE, [])[0])


if __name__ == "__main__":
    unittest.main()
