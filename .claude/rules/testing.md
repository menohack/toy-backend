# Testing and verification

Tests here are end-to-end: each milestone has a `tests/m<N>_test.py` that drives the running
Compose stack through the load balancer and checks cross-service invariants, plus `botclient` for
load and `docker compose kill/restart` for chaos. How to write a reliable check is in the kit's
`tests.md`; this file is what is specific to this stack.

## Verify by running the stack

- Rebuild the services you touched, bring the stack up, and run every test file the change can
  affect, not just the newest one. A change to `libs/` can affect all of them.
- Report the result of each test, or the error. If you had no Docker or WSL access, or the stack would
  not start, say exactly what was not verified.

## Where checks go

- New behaviour gets a test in the relevant `m<N>_test.py`, or in a new file for a new milestone.
  They use `unittest`, and `tests/stack.py` for everything that touches the stack.
- A bug fix gets a test that fails without the fix; run it before the fix when you can.
- The invariants to check here: every wallet equals its ledger, no order is left `PENDING`, no ticket
  is left searching, and projections agree with their source.
- A change to messaging, idempotency or a saga is also run with two or more instances of each service
  involved (`--scale <svc>=2`), and with an instance killed mid-flow.
- If a flow's client behaviour changes, update `tools/botclient` so it still exercises and asserts
  that flow.
- Per-run identifiers come from `stack.run_id()`. The global state to restore is live-ops keys (use
  `stack.live_config()`) and paused pingers.
- m0, m1 and m2 can run at the same time. m3 and m4 compare every player and order on the stack, so
  each runs alone.

## Unit tests

Pure logic (matching rules, rating, pricing) is kept free of I/O so it can be unit-tested. There is
no test framework in the build yet: ask before adding one.
