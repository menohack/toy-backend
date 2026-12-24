@kit/CLAUDE.md
@kit/.claude/rules/tests.md

# toy-backend

A toy online-game backend: C++26 microservices that talk through Kafka, each owning its own
Postgres, MongoDB or Redis store, run under Docker Compose in WSL. It exists to learn how such a
system fits together, scales and fails. **DESIGN.md is the north star**; read the relevant section,
and the service's `main.cpp` header comment, before changing anything.

General rules come from the `kit/` submodule, imported above. If `kit/` is empty, run
`git submodule update --init` and restart: without it those rules are silently missing. Rules here and
in `.claude/rules/` are specific to this repo and win over the kit's.

## Commands (WSL, repo root)

```
docker compose build <service>        # build one service (the root Dockerfile builds one target)
docker compose up -d --build          # the whole stack, gateway on :8000
docker compose logs -f <service>
sh scripts/m<N>-check.sh [bots]       # end-to-end checks per milestone (m0 needs --profile echo)
docker compose run --rm --build botclient --bots 200
task check                            # the kit's gates; run it inside the dev container
```

All builds happen inside Docker; there is no host toolchain. DESIGN.md "Running" has the rest.

## Rules

Topic rules in `.claude/rules/` load automatically: `architecture.md` (contracts that must never break),
`testing.md`, `workspaces.md` and `kit-differences.md` always, the C++ and shell rules with the files they cover.

## Working agreements

- Never commit, push, amend or rewrite history unless asked.
- Commit subjects are `<area>: <summary>`, or `M<N>: <summary>` for a milestone.
- Name a shortcut where it lives in the doc's style, *(Production would ...)*. DESIGN.md "What we
  skip" lists the ones already taken.
- Done also means: affected services build without warnings, the relevant check scripts pass (output in
  your summary), and DESIGN.md matches any changed convention, decision, flow or milestone result.
