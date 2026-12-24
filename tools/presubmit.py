"""Everything a change must pass before it is pushed: the gates, every image, and the end-to-end tests on this checkout's stack.

Run it where Docker is reachable: python3 in WSL, or python on Windows. A pass is recorded for the pre-push hook.
The stack is stopped at the end unless it was already running; its data stays.
"""
from __future__ import annotations

import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOCKER = [*(["wsl.exe", "-e"] if os.name == "nt" else []), "docker"]
COMPOSE = [*DOCKER, "compose", "--profile", "echo"]
PYTHON = [sys.executable]
# The others compare every player and order on the stack, so each runs alone.
TOGETHER = {"tests/m0_test.py", "tests/m1_test.py", "tests/m2_test.py"}


def steps(tests: list[str]) -> list[list[list[str]]]:
    """Groups of commands: a group runs at the same time, and the next one starts once all of it passed."""
    return [[[*PYTHON, "kit/tools/lint.py"]], [[*DOCKER, "compose", "--profile", "echo", "--profile", "tools", "build"]],
            [[*COMPOSE, "up", "-d", "--wait", "--wait-timeout", "300"]],
            [[*PYTHON, test] for test in tests if test in TOGETHER], *([[*PYTHON, test]] for test in tests if test not in TOGETHER)]


def run(argv: list[str]) -> bool:
    proc = subprocess.run(argv, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    print(f"== {' '.join(argv)}\n{proc.stdout.decode(errors='replace')}", flush=True)
    return proc.returncode == 0


def main() -> int:
    tests = sorted(p.relative_to(ROOT).as_posix() for p in (ROOT / "tests").glob("m*_test.py"))
    if not tests:
        print("presubmit: found no tests/m*_test.py, so there is nothing to prove")
        return 1
    if not run([*PYTHON, "kit/tools/presubmit_record.py", "begin"]):
        return 1
    running = subprocess.run([*COMPOSE, "ps", "-q"], cwd=ROOT, capture_output=True, text=True).stdout.strip()
    try:
        for group in steps(tests):
            with ThreadPoolExecutor(max_workers=max(len(group), 1)) as pool:
                failed = [" ".join(argv) for argv, ok in zip(group, pool.map(run, group)) if not ok]
            if failed:
                print(f"presubmit: did not pass: {'; '.join(failed)}")
                return 1
    finally:
        if not running:
            run([*COMPOSE, "stop"])
    return 0 if run([*PYTHON, "kit/tools/presubmit_record.py", "pass"]) else 1


if __name__ == "__main__":
    sys.exit(main())
