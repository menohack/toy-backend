"""Claude Code SessionStart hook: fill an empty kit/, which happens in a fresh clone or a worktree the app made.

The kit's rules load when a session starts and its hooks judge every command, so without it a session has no rules and
cannot run a command. This stays outside kit/ because it is what runs when kit/ is not there.
"""
from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def init(root: Path) -> str | None:
    """What to tell the user and Claude, or None when the kit was already there."""
    if (root / "kit/AGENTS.md").exists():
        return None
    proc = subprocess.run(["git", "submodule", "update", "--init", "kit"], cwd=root, capture_output=True, text=True,
                          encoding="utf-8", errors="replace")
    if proc.returncode != 0:
        return f"kit/ is empty, so its rules are not loaded, and `git submodule update --init` did not work: {proc.stderr.strip()}"
    return "kit/ was empty, so this session started without the kit's rules. It is filled now: restart the session to load them."


def main() -> int:
    text = init(ROOT)
    if text:
        print(json.dumps({"systemMessage": text, "hookSpecificOutput": {"hookEventName": "SessionStart", "additionalContext": text}}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
