"""Refuse a setting that a service reads and docker-compose.yml does not set for it. The code has the default, so nothing else shows it.

"compose_env.default_only" in gates.json names the settings left at their default.
"""
from __future__ import annotations

import re
import sys

import _repo

COMPOSE = "docker-compose.yml"
SOURCE = re.compile(r"(?:services|tools)/([^/]+)/.*\.(?:cpp|hpp)")
READ = re.compile(r'\b(?:toy::env(?:_int|_required)?|(?:std::)?getenv)\(\s*"([A-Z][A-Z0-9_]*)"')


def reads(sources: dict[str, str]) -> dict[str, set[str]]:
    """The settings each program under services/ and tools/ reads."""
    found: dict[str, set[str]] = {}
    for path, text in sources.items():
        match = SOURCE.fullmatch(path)
        if match and (names := set(READ.findall(text))):
            found.setdefault(match.group(1), set()).update(names)
    return found


def blocks(compose: str) -> dict[str, str]:
    """Each Compose service's text, with the text of a top-level x- block it merges in front."""
    shared: dict[str, str] = {}
    services: dict[str, str] = {}
    section = name = ""
    for line in compose.splitlines():
        if re.match(r"\s*(#|$)", line):
            continue
        if top := re.match(r"(\S+?):(?:\s+&([\w-]+))?", line):
            section, name = top.group(1), top.group(2) or ""
        elif section == "services" and (service := re.match(r"  ([\w-]+):\s*$", line)):
            name = service.group(1)
            services[name] = ""
        elif section == "services":
            services[name] += line + "\n"
        elif name:
            shared[name] = shared.get(name, "") + "  " + line + "\n"
    return {service: "".join(shared.get(a, "") for a in re.findall(r"^    <<: \*([\w-]+)", text, re.M)) + text
            for service, text in services.items()}


def sets(block: str) -> set[str]:
    found, inside = set(), False
    for line in block.splitlines():
        if re.match(r"    \S", line):
            inside = line.strip() == "environment:"
        elif inside and (match := re.match(r"      ([A-Z][A-Z0-9_]*):", line)):
            found.add(match.group(1))
    return found


def problems(read: dict[str, set[str]], compose: str, default_only: list[str]) -> list[str]:
    found, unset = [], set()
    given: dict[str, set[str]] = {}
    for block in blocks(compose).values():
        if match := re.search(r"\bSERVICE: ([\w-]+)", block):
            given.setdefault(match.group(1), set()).update(sets(block))
    for program in sorted(read):
        if program not in given:
            found.append(f"{program} reads settings, and no service in {COMPOSE} builds it")
            continue
        missing = read[program] - given[program]
        unset |= missing
        found += [f"no service sets {name}, which {program} reads" for name in sorted(missing - set(default_only))]
    return found + [f"default_only names {entry!r}, which is set or no longer read: delete it"
                    for entry in default_only if entry not in unset]


def main() -> int:
    sources = {path: _repo.read_text(path) or "" for path in _repo.repo_files() if SOURCE.fullmatch(path)}
    read, compose = reads(sources), _repo.read_text(COMPOSE)
    if not read or not compose:
        raise _repo.GateError(f"found no settings in the code, or no {COMPOSE}: nothing was checked")
    allowed = _repo.config().get("compose_env", {}).get("default_only", [])
    return _repo.report("compose-env", problems(read, compose, allowed), f"add the setting to that service's environment in {COMPOSE}")


if __name__ == "__main__":
    sys.exit(_repo.run_gate("compose-env", main))
