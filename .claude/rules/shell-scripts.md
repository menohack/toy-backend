---
paths:
  - "**/*.sh"
---

# Shell scripts

- POSIX `sh` (`#!/bin/sh`, `set -eu`), no bashisms: they run in WSL and in containers. LF endings.
- Open with a comment giving the purpose and the usage line, like the `scripts/m*-check.sh` files.
- Quote every expansion that could contain spaces. Clean up temp files.
