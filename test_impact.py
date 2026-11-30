import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import exercise, fixture
from impact import Run


class ImpactTests(unittest.TestCase):
    def test_failed_subset_keeps_last_passing_catalog(self):
        with TemporaryDirectory() as temp:
            all_checks = Run(('check_decode.py', 'check_encode.py'), ())
            self.assertEqual(exercise(Path(temp)),
                             (all_checks, Run(('check_encode.py',), ('check_encode.py',)), all_checks))

    def test_passing_run_replaces_its_dependencies(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            checks = fixture(root)
            checks.run(set())
            (root / 'shared.py').write_text('def value():\n    return "encode"\n')
            (root / 'encode.py').write_text('from shared import value\n')
            self.assertEqual(checks.run({'encode.py'}), Run(('check_encode.py',), ()))
            self.assertEqual(checks.run({'shared.py'}), Run(('check_encode.py',), ()))
