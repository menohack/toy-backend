# Workspaces

Several sessions work on this repo at once. How a workspace isolates them is in DESIGN.md "Several
stacks at once".

- Work in a worktree with its own stack, not in the main checkout:
  `python3 tools/workspace.py new <name>` (`python` on Windows). If the app already made your
  worktree, run it with that directory's name before starting a stack.
- Run `docker compose` and the end-to-end tests from your worktree, so they act on your stack.
- For `task check`, mount the main checkout in the dev container and start in the worktree: git's data
  for a worktree is in the main checkout.
- Stop your stack when you don't need it. Once your branch is merged, `remove <name>`.
