# Where this repo differs from the kit

- The invariants are the ground rules in `architecture.md`, not the kit's examples. There is no
  vault, and the Compose commands in `CLAUDE.md`, the end-to-end tests and `tools/workspace.py` are
  run directly in WSL, not through `task`: they work only where Docker is reachable.
- The dev container is the kit's. It holds the gates' tools only: the C++ toolchain is in the root
  `Dockerfile`, and Docker is not reachable from inside the container.
- `.claude/settings.json` is the kit's, except the Stop hook: that needs `task`, and sessions run
  outside the container. Run `task check` in it before calling a change done.
- `task presubmit` is this repo's own `tools/presubmit.py`. It needs Docker, so run the script itself
  in WSL, or on Windows with `python`. The pre-push hook refuses content that has not passed it. CI
  (`.github/workflows/presubmit.yml`) runs the same script on every pull request and on `master`.
- Each service's `main.cpp` opens with a header comment, however rare comments are elsewhere.
- There are no C++ unit tests, so no coverage or regression proof. `testing.md` says what stands in.
- DESIGN.md is over the kit's line budget. `tools/verify/gates.json` exempts it.
- A rule that would hold in any repo goes to the kit as a pull request from `kit/`, with nothing about
  this repo in it.
