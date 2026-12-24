# Where this repo differs from the kit

- The invariants are the ground rules in `architecture.md`, not the kit's examples. There is no CI
  or vault, and the Compose commands in `CLAUDE.md` and `tools/workspace.py` are run
  directly in WSL, not through `task`: the workspace tasks work only where Docker is reachable.
- The dev container is the kit's. It holds the gates' tools only: the C++ toolchain is in the root
  `Dockerfile`, and Docker is not reachable from inside the container.
- The Stop hook is not installed, because sessions run outside the container. Run `task check` in it
  before calling a change done.
- Check scripts are POSIX `sh`, not Python: they mostly drive `docker` and `curl`.
- Each service's `main.cpp` opens with a header comment, however rare comments are elsewhere.
- There are no C++ unit tests, so no coverage or regression proof. `testing.md` says what stands in.
- The Dockerfile's packages are not pinned by hash, and DESIGN.md is over the kit's line budget.
  `tools/verify/gates.json` exempts both. *(Production would pin.)*
- A rule that would hold in any repo goes to the kit as a pull request from `kit/`, with nothing about
  this repo in it.
