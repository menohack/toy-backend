import unittest

import presubmit


class Steps(unittest.TestCase):
    def test_gates_and_build_come_before_the_stack_and_tests_after(self):
        tests = [f"tests/m{n}_test.py" for n in range(5)]
        groups = [[argv[-1] if "test" in argv[-1] else " ".join(argv) for argv in g] for g in presubmit.steps(tests)]
        self.assertIn("kit/tools/lint.py", groups[0][0])
        self.assertTrue(groups[1][0].endswith(" build"))
        self.assertIn(" up ", groups[2][0])
        self.assertEqual([tests[:3], tests[3:4], tests[4:]], groups[3:])


if __name__ == "__main__":
    unittest.main()
