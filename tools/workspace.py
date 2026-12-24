"""One workspace per session: a git worktree in .claude/worktrees/<name> whose Compose stack shares nothing with another's.

    workspace.py new <name>      branch claude/<name> off origin/master, or prepare a worktree that already exists
    workspace.py list            every worktree and stack of this repository, and where its gateway listens
    workspace.py remove <name>   delete the stack, its data, images and build cache, then the worktree; the branch stays

Compose names a project after its directory, and docker-compose.yml names images and the build cache after the project,
so the directory alone isolates a stack. The host ports are the exception: a worktree's .env asks Docker for free ones.

Runs where Docker is reachable: in WSL, or on Windows, where it calls Docker through wsl.exe.
"""
from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

WORKTREES = ".claude/worktrees"
BASE = "origin/master"
PORTS = {"LB_PORT": "0", "CONSOLE_PORT": "0"}
_NAME = re.compile(r"[a-z0-9][a-z0-9_-]*")
_DRIVE = re.compile(r"([A-Za-z]):/(.*)")
_ROW = "\t".join('{{.Label "com.docker.compose.%s"}}' % label for label in ("project", "project.working_dir", "service"))
_ROW += "\t{{.State}}\t{{.Ports}}"


class WorkspaceError(Exception):
    pass


@dataclass(frozen=True)
class Container:
    project: str
    working_dir: str
    service: str
    state: str
    ports: str


def check_name(name: str, main_name: str) -> str:
    """Compose lower-cases a directory name and drops other characters, so only a name it keeps as it is maps to one project."""
    if not _NAME.fullmatch(name):
        raise WorkspaceError(f"bad name {name!r}: lower-case letters, digits, '-' and '_', starting with a letter or digit")
    if name == main_name:
        raise WorkspaceError(f"{name!r} is the main checkout's own project name: pick another")
    return name


def linux_path(path: str) -> str:
    """The path as Docker in WSL records it."""
    path = path.replace("\\", "/")
    match = _DRIVE.fullmatch(path)
    return f"/mnt/{match.group(1).lower()}/{match.group(2)}" if match else path


def with_ports(env_text: str) -> str:
    """The .env text with the port settings in it and every other line kept."""
    kept = [line for line in env_text.splitlines() if line.split("=", 1)[0].strip() not in PORTS]
    return "\n".join(kept + [f"{key}={value}" for key, value in PORTS.items()]) + "\n"


def parse_containers(text: str) -> list[Container]:
    return [Container(*line.split("\t")) for line in text.splitlines() if line.count("\t") == 4]


def foreign(containers: list[Container], project: str, directory: str) -> list[str]:
    """Directories other than this one whose containers use the project name."""
    return sorted({c.working_dir for c in containers if c.project == project and c.working_dir != directory})


def cache_records(usage: str, project: str) -> list[str]:
    """The BuildKit records of one project's build tree, from `docker buildx du --verbose`."""
    found = []
    for record in re.split(r"\n\s*\n", usage):
        ident = re.search(r"^ID:\s+(\S+)", record, re.M)
        if ident and re.search(rf'^Description:\s+cached mount .* with id "/*toy-build-{re.escape(project)}"$', record, re.M):
            found.append(ident.group(1))
    return found


def host_port(containers: list[Container], project: str) -> str | None:
    for c in containers:
        match = re.search(r":(\d+)->8000/tcp", c.ports)
        if c.project == project and c.service == "lb" and match:
            return match.group(1)
    return None


def run(argv: list[str], cwd: Path, capture: bool = True) -> str:
    try:
        proc = subprocess.run(argv, cwd=cwd, stdout=subprocess.PIPE if capture else None,
                              stderr=subprocess.PIPE if capture else None, text=True, encoding="utf-8", errors="replace")
    except FileNotFoundError as exc:
        raise WorkspaceError(f"{argv[0]} is not installed here. The dev container has no Docker: run this script with "
                             "python3 in WSL, or python on Windows") from exc
    if proc.returncode != 0:
        raise WorkspaceError(f"{' '.join(argv)} exited with {proc.returncode}\n{(proc.stderr or '').strip()}".strip())
    return proc.stdout or ""


def docker(*args: str, cwd: Path, capture: bool = True) -> str:
    return run([*(["wsl.exe", "-e"] if os.name == "nt" else []), "docker", *args], cwd, capture)


def git(*args: str, cwd: Path, capture: bool = True) -> str:
    # Git records absolute paths in a worktree, so a checkout on a Windows drive needs Windows' git, from WSL too.
    program = "git.exe" if os.name != "nt" and cwd.as_posix().startswith("/mnt/") else "git"
    return run([program, *args], cwd, capture)


def main_checkout() -> Path:
    here = Path(__file__).resolve().parents[1]
    marker = here / ".git"
    if marker.is_dir():
        return here
    if here.parent.as_posix().endswith(WORKTREES):
        return here.parents[2]
    raise WorkspaceError(f"{here} is neither the main checkout nor in its {WORKTREES}")


def containers(root: Path) -> list[Container]:
    return parse_containers(docker("ps", "-a", "--filter", "label=com.docker.compose.project", "--format", _ROW, cwd=root))


def new(root: Path, name: str) -> None:
    tree = root / WORKTREES / name
    if not tree.exists():
        git("fetch", "origin", BASE.split("/", 1)[1], cwd=root)
        branch = f"claude/{name}"
        exists = git("branch", "--list", branch, cwd=root).strip()
        git("worktree", "add", *([f"{WORKTREES}/{name}", branch] if exists
                                 else ["--no-track", "-b", branch, f"{WORKTREES}/{name}", BASE]), cwd=root)
    if not (tree / ".git").is_file():
        raise WorkspaceError(f"{tree} exists and is not a worktree: move it away or pick another name")
    # Relative, so git also works where the checkout has another path: in WSL and in the dev container.
    # Opened with r+ because Windows refuses to create over a hidden file, which git makes of .git.
    with open(tree / ".git", "r+", encoding="utf-8", newline="\n") as marker:
        admin = marker.read().removeprefix("gitdir:").strip().rsplit("/", 1)[-1]
        marker.seek(0)
        marker.write(f"gitdir: ../../../.git/worktrees/{admin}\n")
        marker.truncate()
    git("submodule", "update", "--init", cwd=tree)
    env = tree / ".env"
    text = env.read_text(encoding="utf-8") if env.exists() else ""
    env.write_text(with_ports(text), encoding="utf-8", newline="\n")
    print(f"{WORKTREES}/{name} is ready on branch {git('branch', '--show-current', cwd=tree).strip() or '(detached)'}")
    print("  start its stack from there, in WSL: docker compose up -d --build")
    print("  find its gateway:                   docker compose port lb 8000")


def unsaved(tree: Path) -> list[str]:
    """What only this worktree holds. The submodule's repository is deleted with it, so its commits count too."""
    reasons = []
    if git("status", "--porcelain", cwd=tree).strip():
        reasons.append("uncommitted changes")
    if git("rev-list", "-1", "HEAD", "--not", "--branches", "--remotes", cwd=tree).strip():
        reasons.append("commits on no branch")
    if (tree / "kit/.git").exists() and git("rev-list", "-1", "--all", "HEAD", "--not", "--remotes", cwd=tree / "kit").strip():
        reasons.append("commits or stashes in kit/ that were never pushed")
    return reasons


def remove(root: Path, name: str) -> None:
    tree = root / WORKTREES / name
    if Path.cwd().resolve().is_relative_to(tree):
        raise WorkspaceError(f"run this from outside {tree}")
    if tree.exists() and (reasons := unsaved(tree)):
        raise WorkspaceError(f"{WORKTREES}/{name} has {', '.join(reasons)}: save or discard them first. Nothing was removed")
    if others := foreign(containers(root), name, linux_path(tree.as_posix())):
        raise WorkspaceError(f"the Compose project {name!r} belongs to {', '.join(others)}. Nothing was removed")

    docker("compose", "-p", name, "--profile", "*", "down", "--volumes", "--remove-orphans", cwd=root, capture=False)
    images = docker("image", "ls", "--filter", f"reference=toy/*:{name}", "--format", "{{.Repository}}:{{.Tag}}", cwd=root).split()
    if images:
        docker("image", "rm", *images, cwd=root)
    records = cache_records(docker("buildx", "du", "--verbose", cwd=root), name)
    for record in records:
        docker("buildx", "prune", "--force", "--filter", f"id={record}", cwd=root)
    if left := [c for c in containers(root) if c.project == name]:
        raise WorkspaceError(f"{len(left)} containers of {name} are still there")
    if tree.exists():
        # Git refuses to remove a worktree that has a submodule without --force; unsaved() has checked what that would lose.
        git("worktree", "remove", "--force", f"{WORKTREES}/{name}", cwd=root)
        if tree.exists():
            shutil.rmtree(tree)
    print(f"removed {name}: its containers and data, {len(images)} images, {len(records)} build caches and its worktree")
    print(f"  kept its branch; delete it once merged: git branch -d claude/{name}")


def show(root: Path) -> None:
    found = containers(root)
    base = linux_path(root.as_posix())
    trees = {root.name: base}
    folder = root / WORKTREES
    for path in sorted(folder.iterdir()) if folder.is_dir() else []:
        trees[path.name] = linux_path(path.as_posix())
    for c in found:
        if c.working_dir.startswith(f"{base}/{WORKTREES}/"):
            trees.setdefault(c.project, c.working_dir)
    for name, directory in trees.items():
        mine = [c for c in found if c.project == name and c.working_dir == directory]
        port = host_port(mine, name)
        running = sum(c.state == "running" for c in mine)
        state = f"{running} running, {len(mine) - running} stopped" if mine else "no stack"
        gone = "" if name == root.name or (folder / name).exists() else "  (worktree is gone: remove it)"
        print(f"{name:32} {state:24} {f'http://localhost:{port}' if port else ''}{gone}".rstrip())


def main(args: list[str]) -> int:
    try:
        root = main_checkout()
        if args == ["list"]:
            show(root)
        elif len(args) == 2 and args[0] in ("new", "remove"):
            {"new": new, "remove": remove}[args[0]](root, check_name(args[1], root.name))
        else:
            print(__doc__)
            return 2
    except WorkspaceError as exc:
        print(f"workspace: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
