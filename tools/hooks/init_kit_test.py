import os
import subprocess
import tempfile
import unittest
from pathlib import Path

import init_kit


class Init(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)

    def test_a_filled_kit_is_left_alone(self):
        (self.root / "kit").mkdir()
        (self.root / "kit/AGENTS.md").write_text("rules")
        self.assertIsNone(init_kit.init(self.root))

    def test_an_empty_kit_that_cannot_be_filled_is_said_out_loud(self):
        env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
        subprocess.run(["git", "init", "-q"], cwd=self.root, env=env, check=True)
        self.assertIn("kit/ is empty", init_kit.init(self.root))


if __name__ == "__main__":
    unittest.main()
