# Testing and verification

Tests here are end-to-end: each milestone has a `scripts/m<N>-check.sh` that drives the running
Compose stack through the load balancer and checks cross-service invariants, plus `botclient` for
load and `docker compose kill/restart` for chaos. How to write a reliable check is in the kit's
`tests.md`; this file is what is specific to this stack.

## Verify by running the stack

- Rebuild the services you touched, bring the stack up, and run every check script the change can
  affect, not just the newest one. A change to `libs/` can affect all of them.
- Report the `ok`/`FAIL` lines, or the error. If you had no Docker or WSL access, or the stack would
  not start, say exactly what was not verified.

## Where checks go

- New behaviour gets a check in the relevant `m<N>-check.sh`, or in a new script for a new
  milestone. A bug fix gets a check that fails without the fix; run it before the fix when you can.
- The invariants to check here: every wallet equals its ledger, no order is left `PENDING`, no ticket
  is left searching, and projections agree with their source.
- A change to messaging, idempotency or a saga is also run with two or more instances of each service
  involved (`--scale <svc>=2`), and with an instance killed mid-flow.
- If a flow's client behaviour changes, update `tools/botclient` so it still exercises and asserts
  that flow.
- Per-run identifiers use `RUN=s$(date +%s)`. The global state to restore is live-ops keys and paused
  containers.

## Unit tests

Pure logic (matching rules, rating, pricing) is kept free of I/O so it can be unit-tested. There is
no test framework in the build yet: ask before adding one.
