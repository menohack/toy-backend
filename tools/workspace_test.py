from __future__ import annotations

import contextlib
import io
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import workspace
from workspace import Container, WorkspaceError

HERE = "/mnt/c/repos/toy-backend/.claude/worktrees/docs"
PS = "\n".join([
    f"docs\t{HERE}\tlb\trunning\t0.0.0.0:32771->8000/tcp, [::]:32771->8000/tcp",
    f"docs\t{HERE}\tgateway\trunning\t",
    f"docs\t{HERE}\tkafka-init\texited\t",
    "other\t/home/me/other\tlb\trunning\t0.0.0.0:8000->8000/tcp",
])
USAGE = '''ID:           aaa111
Mutable:      true
Description:  cached mount /src/build from exec /bin/sh -c cmake -S . && cp x /out/app with id "/toy-build-docs"
Type:         exec.cachemount

ID:           bbb222
Description:  cached mount /src/build from exec /bin/sh -c cmake -S . && cp x /out/app with id "/toy-build-docs-2"
Type:         exec.cachemount

ID:           ccc333
Description:  mount / from exec /bin/sh -c echo with id "/toy-build-docs"
Type:         regular

ID:           ddd444
Description:  cached mount /src/build from exec /bin/sh -c cmake -S . with id "//src/build"
Type:         exec.cachemount
'''


class Names(unittest.TestCase):
    def test_a_name_compose_keeps_is_accepted(self):
        for name in ("docs", "shell-tests", "a_1", "2nd"):
            self.assertEqual(workspace.check_name(name, "toy-backend"), name)

    def test_a_name_compose_would_change_or_a_path_is_refused(self):
        for name in ("", "Docs", "-x", "a.b", "../kit", "a/b", "a b"):
            with self.assertRaises(WorkspaceError):
                workspace.check_name(name, "toy-backend")

    def test_the_main_checkout_is_never_a_target(self):
        with self.assertRaises(WorkspaceError):
            workspace.check_name("toy-backend", "toy-backend")


class Parsing(unittest.TestCase):
    def test_paths_are_compared_as_docker_in_wsl_records_them(self):
        self.assertEqual(workspace.linux_path("C:\\repos\\toy"), "/mnt/c/repos/toy")
        self.assertEqual(workspace.linux_path("C:/repos/toy"), "/mnt/c/repos/toy")
        self.assertEqual(workspace.linux_path("/home/me/toy"), "/home/me/toy")

    def test_env_keeps_other_settings_and_is_stable(self):
        once = workspace.with_ports("ADMIN_KEY=x\nLB_PORT=8000\n")
        self.assertEqual(once, "ADMIN_KEY=x\nLB_PORT=0\nCONSOLE_PORT=0\n")
        self.assertEqual(workspace.with_ports(once), once)

    def test_the_port_is_the_named_projects_own(self):
        found = workspace.parse_containers(PS)
        self.assertEqual(len(found), 4)
        self.assertEqual(workspace.host_port(found, "docs"), "32771")
        self.assertEqual(workspace.host_port(found, "other"), "8000")
        self.assertIsNone(workspace.host_port(found, "absent"))

    def test_a_project_of_another_directory_is_foreign(self):
        found = workspace.parse_containers(PS)
        self.assertEqual(workspace.foreign(found, "docs", HERE), [])
        self.assertEqual(workspace.foreign(found, "other", HERE), ["/home/me/other"])

    def test_only_the_projects_own_build_cache_is_selected(self):
        self.assertEqual(workspace.cache_records(USAGE, "docs"), ["aaa111"])
        self.assertEqual(workspace.cache_records(USAGE, "absent"), [])


class RemoveRefuses(unittest.TestCase):
    """A refusal must come before anything is deleted."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()

    def refuse(self, git, docker):
        with mock.patch.object(workspace, "git", side_effect=git) as g, \
                mock.patch.object(workspace, "docker", side_effect=docker) as d, \
                self.assertRaises(WorkspaceError):
            workspace.remove(self.root, "docs")
        return [c.args for c in g.call_args_list], [c.args for c in d.call_args_list]

    def test_unsaved_work(self):
        (self.root / workspace.WORKTREES / "docs").mkdir(parents=True)
        git_calls, docker_calls = self.refuse(lambda *a, **k: " M file\n" if a[0] == "status" else "", None)
        self.assertEqual(docker_calls, [])
        self.assertNotIn("worktree", [c[0] for c in git_calls])

    def test_a_project_that_belongs_to_another_directory(self):
        _, docker_calls = self.refuse(lambda *a, **k: "", lambda *a, **k: "docs\t/home/me/docs\tapi\trunning\t")
        self.assertEqual([c[0] for c in docker_calls], ["ps"])


class Unsaved(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.repo = Path(self.tmp.name)
        self.git("init", "-q", "-b", "main")
        self.commit("first")

    def git(self, *args):
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *args], cwd=self.repo, check=True,
                       capture_output=True)

    def commit(self, text):
        (self.repo / "file").write_text(text)
        self.git("add", "file")
        self.git("commit", "-q", "-m", text)

    def test_committed_work_on_a_branch_is_safe(self):
        self.assertEqual(workspace.unsaved(self.repo), [])

    def test_an_untracked_file_is_reported(self):
        (self.repo / "new").write_text("x")
        self.assertEqual(workspace.unsaved(self.repo), ["uncommitted changes"])

    def test_a_detached_commit_is_reported(self):
        self.git("checkout", "-q", "--detach")
        self.commit("second")
        self.assertEqual(workspace.unsaved(self.repo), ["commits on no branch"])


class Usage(unittest.TestCase):
    def test_a_missing_name_prints_the_usage(self):
        with contextlib.redirect_stdout(io.StringIO()) as out, mock.patch.object(workspace, "main_checkout"):
            self.assertEqual(workspace.main(["remove"]), 2)
        self.assertIn("workspace.py remove <name>", out.getvalue())


if __name__ == "__main__":
    unittest.main()
