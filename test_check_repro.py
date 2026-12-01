"""Acceptance tests for check_repro.Reproducer."""
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from check_repro import Probe, Reduction, Reproducer

BIG = 8192
LIMIT = BIG + 4096
TARGET = ('ValueError', 'feature.py', 'target')
FALLBACK = ('ValueError', 'feature.py', 'fallback')
FULL = ('adapter', 'compat', 'extra', 'feature', 'noise')

CHECK = r'''from pathlib import Path

root = Path(__file__).resolve().parent

# Inspect the files this run actually sees.
seen = {p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()}
assert "check.py" in seen, sorted(seen)
assert not (root / "check_tmp.out").exists(), "stale temp file from an earlier run"
assert (root / "state.txt").read_text() == "original\n"
assert (root / "obsolete.txt").is_file()
blob = root / "assets" / "big.bin"
alt = root / "assets" / "big_alt.bin"
assert blob.is_file() != alt.is_file()
expected = b"B" if blob.is_file() else b"A"
assert (blob if blob.is_file() else alt).read_bytes() == expected * 8192

# Use the candidate as a scratch area: create, rewrite, and delete files.
(root / "check_tmp.out").write_text("leftover\n")
(root / "state.txt").write_text("modified\n")
(root / "obsolete.txt").unlink()

if (root / "feature.py").is_file():
    import feature
    feature.run()
'''

FEATURE = r'''from pathlib import Path

ROOT = Path(__file__).resolve().parent


def target():
    raise ValueError("mode mismatch")


def fallback():
    raise ValueError("mode mismatch")


def run():
    noise = (ROOT / "noise.flag").is_file()
    extra = (ROOT / "extra.flag").is_file()
    if noise and not extra:
        return  # noise without extra masks the fault
    if (ROOT / "compat.py").is_file():
        target()
    else:
        fallback()
'''


def write_base(root):
    (root / 'assets').mkdir()
    (root / 'check.py').write_text(CHECK)
    (root / 'state.txt').write_text('original\n')
    (root / 'obsolete.txt').write_text('delete me\n')
    (root / 'assets' / 'big.bin').write_bytes(b'B' * BIG)


def scenario_groups():
    return {
        # The check never reads adapter.py, yet feature cannot be selected
        # without it, so the prerequisite must survive the reduction.
        'adapter': {'requires': [], 'files': {'adapter.py': b'ADAPTER = "present"\n'}},
        'compat': {'requires': [], 'files': {'compat.py': b'COMPAT = "present"\n'}},
        'feature': {'requires': ['adapter'], 'files': {'feature.py': FEATURE.encode()}},
        'extra': {'requires': [], 'files': {'extra.flag': b'1\n'}},
        # Swaps one large baseline file for an equal-size one and, together
        # with extra, decides whether the fault shows at all.
        'noise': {'requires': [], 'files': {
            'assets/big.bin': None,
            'assets/big_alt.bin': b'A' * BIG,
            'noise.flag': b'1\n',
        }},
    }


def snapshot(root):
    return {p.relative_to(root).as_posix(): p.read_bytes()
            for p in sorted(root.rglob('*')) if p.is_file()}


class ScenarioTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.addCleanup(self._temp.cleanup)
        root = Path(self._temp.name)
        self.base = root / 'base'
        self.scratch = root / 'scratch'
        self.base.mkdir()
        self.scratch.mkdir()
        write_base(self.base)
        self.before = snapshot(self.base)
        groups = scenario_groups()
        baseline_total = sum(self.base.joinpath(p).stat().st_size for p in self.before)
        added = sum(len(content) for spec in groups.values()
                    for content in spec['files'].values() if content is not None)
        # Every candidate fits the workspace (the big-file swap is
        # size-neutral), but keeping both big files at once would not.
        self.assertLessEqual(baseline_total + added - BIG, LIMIT)
        self.assertGreater(baseline_total + BIG, LIMIT)
        self.repro = Reproducer(self.base, self.scratch, 'check.py', groups,
                                workspace_limit=LIMIT)

    def tearDown(self):
        self.assertEqual(list(self.scratch.iterdir()), [])
        self.assertEqual(snapshot(self.base), self.before)

    def test_reduce_finds_prerequisite_closure_and_replays(self):
        # Direct probes observe two distinct fingerprints.
        self.assertEqual(self.repro.probe(FULL), Probe('exception', TARGET))
        without_compat = self.repro.probe(('adapter', 'extra', 'feature', 'noise'))
        self.assertEqual(without_compat, Probe('exception', FALLBACK))
        # Same exception class and message, different business function:
        # only the exact full-set fingerprint may be delivered.
        self.assertEqual(without_compat.signature[0], TARGET[0])
        self.assertNotEqual(without_compat.signature, TARGET)

        result = self.repro.reduce()
        self.assertEqual(result.status, 'minimal')
        self.assertEqual(result.groups, ('adapter', 'compat', 'feature'))
        self.assertEqual(result.signature, TARGET)
        self.assertEqual(result.probes, 13)

        # The delivered groups replay the fault, here and in a clean
        # scratch directory with a fresh reproducer.
        self.assertEqual(self.repro.probe(result.groups), Probe('exception', TARGET))
        with TemporaryDirectory() as fresh:
            again = Reproducer(self.base, fresh, 'check.py', scenario_groups(),
                               workspace_limit=LIMIT)
            self.assertEqual(again.probe(result.groups), Probe('exception', TARGET))
            self.assertEqual(list(Path(fresh).iterdir()), [])

    def test_each_probe_sees_a_clean_candidate(self):
        self.assertEqual(self.repro.probe(()), Probe('pass', None))
        self.assertEqual(self.repro.probe(FULL), Probe('exception', TARGET))
        # The previous run created a temp file, rewrote state.txt, and
        # deleted obsolete.txt inside its candidate; this run must observe
        # pristine baseline files again.
        self.assertEqual(self.repro.probe(()), Probe('pass', None))
        # The noise overlay alone (big-file swap) also fits the workspace.
        self.assertEqual(self.repro.probe(('noise',)), Probe('pass', None))

    def test_reduce_is_deterministic(self):
        self.assertEqual(self.repro.reduce(), self.repro.reduce())

    def test_tight_budget_delivers_verified_full_set(self):
        result = self.repro.reduce(max_probes=2)
        self.assertEqual(result, Reduction('budget_exhausted', FULL, TARGET, 2))

    def test_budget_can_run_out_one_probe_short_of_proof(self):
        result = self.repro.reduce(max_probes=12)
        self.assertEqual(result, Reduction(
            'budget_exhausted', ('adapter', 'compat', 'feature'), TARGET, 12))
        self.assertEqual(self.repro.reduce(max_probes=13).status, 'minimal')

    def test_missing_prerequisite_rejected_before_starting(self):
        with self.assertRaises(ValueError):
            self.repro.probe(['feature'])
        with self.assertRaises(ValueError):
            self.repro.probe(['compat', 'feature'])
        with self.assertRaises(ValueError):
            self.repro.probe(['ghost'])
        with self.assertRaises(ValueError):
            self.repro.probe(['compat', 'compat'])
        with self.assertRaises(ValueError):
            self.repro.probe('compat')


class KindTests(unittest.TestCase):
    def probe_source(self, source, extra_files=None, groups=None, probe_ids=()):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            base = root / 'base'
            scratch = root / 'scratch'
            base.mkdir()
            scratch.mkdir()
            (base / 'check.py').write_text(source)
            for name, content in (extra_files or {}).items():
                (base / name).write_text(content)
            repro = Reproducer(
                base, scratch, 'check.py',
                groups or {'g': {'requires': [], 'files': {'f.txt': b'x'}}},
                workspace_limit=1024 * 1024)
            outcome = repro.probe(probe_ids)
            self.assertEqual(list(scratch.iterdir()), [])
            return outcome

    def test_pass_kinds(self):
        self.assertEqual(self.probe_source('pass\n'), Probe('pass', None))
        self.assertEqual(self.probe_source('import sys\nsys.exit()\n'), Probe('pass', None))
        self.assertEqual(self.probe_source('import sys\nsys.exit(0)\n'), Probe('pass', None))

    def test_exit_kinds(self):
        self.assertEqual(self.probe_source('import sys\nsys.exit(2)\n'), Probe('exit', None))
        self.assertEqual(self.probe_source('raise SystemExit("nope")\n'), Probe('exit', None))

    def test_exception_signatures_use_innermost_project_frame(self):
        self.assertEqual(self.probe_source('raise ValueError("boom")\n'),
                         Probe('exception', ('ValueError', 'check.py', '<module>')))
        helper = 'def boom():\n    raise KeyError("k")\n'
        self.assertEqual(self.probe_source('import helper\nhelper.boom()\n',
                                           extra_files={'helper.py': helper}),
                         Probe('exception', ('KeyError', 'helper.py', 'boom')))

    def test_exception_message_does_not_identify(self):
        source = (
            'from pathlib import Path\n'
            'root = Path(__file__).resolve().parent\n'
            "message = 'second' if (root / 'v2.flag').is_file() else 'first'\n"
            'raise ValueError(message)\n'
        )
        groups = {'g': {'requires': [], 'files': {'v2.flag': b'1\n'}}}
        first = self.probe_source(source, groups=groups)
        second = self.probe_source(source, groups=groups, probe_ids=('g',))
        self.assertEqual(first.kind, 'exception')
        self.assertEqual(second.kind, 'exception')
        self.assertEqual(first.signature, second.signature)

    def test_worker_error_for_exception_without_project_frame(self):
        self.assertEqual(self.probe_source('def broken(:\n'), Probe('worker_error', None))

    def test_timeout(self):
        self.assertEqual(self.probe_source('import time\ntime.sleep(30)\n'),
                         Probe('timeout', None))


class UnreproducibleTests(unittest.TestCase):
    def reduce_source(self, source, groups):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            base = root / 'base'
            scratch = root / 'scratch'
            base.mkdir()
            scratch.mkdir()
            (base / 'check.py').write_text(source)
            repro = Reproducer(base, scratch, 'check.py', groups,
                               workspace_limit=1024 * 1024)
            return repro.reduce()

    def test_baseline_must_pass(self):
        groups = {'g': {'requires': [], 'files': {'f.txt': b'x'}}}
        self.assertEqual(self.reduce_source('raise RuntimeError("always")\n', groups),
                         Reduction('unreproducible', (), None, 1))

    def test_full_set_must_raise_signed_exception(self):
        passing = self.reduce_source(
            'pass\n', {'g': {'requires': [], 'files': {'f.txt': b'x'}}})
        self.assertEqual(passing, Reduction('unreproducible', (), None, 2))
        source = (
            'import sys\n'
            'from pathlib import Path\n'
            'if (Path(__file__).resolve().parent / "stop.flag").is_file():\n'
            '    sys.exit(4)\n'
        )
        exiting = self.reduce_source(
            source, {'g': {'requires': [], 'files': {'stop.flag': b'1\n'}}})
        self.assertEqual(exiting, Reduction('unreproducible', (), None, 2))


class ValidationTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.addCleanup(self._temp.cleanup)
        root = Path(self._temp.name)
        self.base = root / 'base'
        self.scratch = root / 'scratch'
        self.base.mkdir()
        self.scratch.mkdir()
        (self.base / 'check.py').write_text('pass\n')

    def good_groups(self):
        return {'g1': {'requires': [], 'files': {'a.txt': b'a'}}}

    def build(self, **overrides):
        kwargs = {'base': self.base, 'scratch': self.scratch, 'check': 'check.py',
                  'groups': self.good_groups(), 'workspace_limit': 4096}
        kwargs.update(overrides)
        return Reproducer(**kwargs)

    def test_valid_config_is_accepted(self):
        self.assertIsInstance(self.build(), Reproducer)

    def test_workspace_limit_bounds(self):
        for bad in (0, -1, 40 * 1024 * 1024 + 1, 1.5, 'big', True, None):
            with self.assertRaises(ValueError):
                self.build(workspace_limit=bad)
        self.assertIsInstance(self.build(workspace_limit=1), Reproducer)
        self.assertIsInstance(
            self.build(workspace_limit=40 * 1024 * 1024), Reproducer)

    def test_base_and_scratch_must_be_disjoint_existing_directories(self):
        with self.assertRaises(ValueError):
            self.build(scratch=self.base)
        inside = self.base / 'inner'
        inside.mkdir()
        with self.assertRaises(ValueError):
            self.build(scratch=inside)
        with self.assertRaises(ValueError):
            self.build(base=self.scratch)
        with self.assertRaises(ValueError):
            self.build(base=self.base / 'missing')
        with self.assertRaises(ValueError):
            self.build(scratch=self.base.parent / 'missing')
        (self.scratch / 'occupied').touch()
        with self.assertRaises(ValueError):
            self.build()

    def test_check_must_be_a_normalized_existing_path(self):
        for bad in ('./check.py', '../escape.py', 'missing.py', '', 7):
            with self.assertRaises(ValueError):
                self.build(check=bad)
        with self.assertRaises(ValueError):
            self.build(check='x' * 241)

    def test_group_count_and_ids(self):
        with self.assertRaises(ValueError):
            self.build(groups={})
        with self.assertRaises(ValueError):
            self.build(groups={f'g{i}': {'requires': [], 'files': {}}
                               for i in range(25)})
        for bad_id in ('', 'a' * 33, 'sp ace', 'dot.name', 7):
            with self.assertRaises(ValueError):
                self.build(groups={bad_id: {'requires': [], 'files': {}}})

    def test_group_spec_shape(self):
        with self.assertRaises(ValueError):
            self.build(groups={'g1': []})
        with self.assertRaises(ValueError):
            self.build(groups={'g1': {'requires': []}})
        with self.assertRaises(ValueError):
            self.build(groups={'g1': {'requires': [], 'files': {}, 'extra': 1}})
        with self.assertRaises(ValueError):
            self.build(groups={'g1': {'requires': 'g2', 'files': {}}})
        with self.assertRaises(ValueError):
            self.build(groups={'g1': {'requires': [], 'files': []}})

    def test_dependency_validation(self):
        with self.assertRaises(ValueError):
            self.build(groups={'g1': {'requires': ['g2', 'g2'], 'files': {}},
                               'g2': {'requires': [], 'files': {}}})
        with self.assertRaises(ValueError):
            self.build(groups={'g1': {'requires': ['ghost'], 'files': {}}})
        with self.assertRaises(ValueError):
            self.build(groups={'g1': {'requires': ['g1'], 'files': {}}})
        with self.assertRaises(ValueError):
            self.build(groups={'g1': {'requires': ['g2'], 'files': {}},
                               'g2': {'requires': ['g1'], 'files': {}}})

    def test_file_entry_validation(self):
        def groups(files, **kw):
            return {'g1': dict(requires=kw.pop('requires', []), files=files), **kw}

        with self.assertRaises(ValueError):
            self.build(groups=groups({'a/../b.txt': b'x'}))
        with self.assertRaises(ValueError):
            self.build(groups=groups({'/abs.txt': b'x'}))
        with self.assertRaises(ValueError):
            self.build(groups=groups({'x' * 241: b'x'}))
        with self.assertRaises(ValueError):
            self.build(groups=groups({'check.py': b'x'}))
        with self.assertRaises(ValueError):
            self.build(groups=groups({'check.py': None}))
        with self.assertRaises(ValueError):
            self.build(groups=groups({'ghost.txt': None}))
        with self.assertRaises(ValueError):
            self.build(groups=groups({'a.txt': 'text'}))
        with self.assertRaises(ValueError):
            self.build(groups=groups({'a.txt': b'x' * (256 * 1024 + 1)}))
        with self.assertRaises(ValueError):
            self.build(groups={'g1': {'requires': [], 'files': {'same.txt': b'1'}},
                               'g2': {'requires': [], 'files': {'same.txt': b'2'}}})
        with self.assertRaises(ValueError):
            self.build(groups=groups({f'f{i}.txt': b'x' for i in range(129)}))

    def test_no_path_may_be_both_file_and_directory(self):
        (self.base / 'sub').mkdir()
        (self.base / 'sub' / 'inner.txt').write_text('x')
        with self.assertRaises(ValueError):
            self.build(groups={'g1': {'requires': [], 'files': {'sub': b'x'}}})
        with self.assertRaises(ValueError):
            self.build(groups={'g1': {'requires': [], 'files': {'x': b'1'}},
                               'g2': {'requires': [], 'files': {'x/y': b'2'}}})

    def test_baseline_restrictions(self):
        (self.base / 'link').symlink_to(self.base / 'check.py')
        with self.assertRaises(ValueError):
            self.build()

    def test_baseline_file_count_and_size_caps(self):
        for i in range(1025):
            (self.base / f'f{i}.txt').write_text('x')
        with self.assertRaises(ValueError):
            self.build()
        with TemporaryDirectory() as temp:
            root = Path(temp)
            base = root / 'base'
            scratch = root / 'scratch'
            base.mkdir()
            scratch.mkdir()
            (base / 'check.py').write_text('pass\n')
            (base / 'huge.bin').write_bytes(b'x' * (32 * 1024 * 1024))
            with self.assertRaises(ValueError):
                Reproducer(base, scratch, 'check.py',
                           {'g1': {'requires': [], 'files': {}}},
                           workspace_limit=40 * 1024 * 1024)

    def test_max_probes_bounds(self):
        repro = self.build()
        for bad in (0, 1, 129, 2.5, 'many', True, None):
            with self.assertRaises(ValueError):
                repro.reduce(max_probes=bad)
        # A passing full set is unreproducible, but the budget is accepted.
        self.assertEqual(repro.reduce(max_probes=2),
                         Reduction('unreproducible', (), None, 2))


class WorkspaceTests(unittest.TestCase):
    def test_candidate_exceeding_workspace_is_rejected_before_starting(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            base = root / 'base'
            scratch = root / 'scratch'
            base.mkdir()
            scratch.mkdir()
            (base / 'check.py').write_text('pass\n')
            (base / 'data.bin').write_bytes(b'x' * 100)
            groups = {'g': {'requires': [], 'files': {'new.bin': b'y' * 50}}}
            repro = Reproducer(base, scratch, 'check.py', groups, workspace_limit=120)
            self.assertEqual(repro.probe([]), Probe('pass', None))
            with self.assertRaises(ValueError):
                repro.probe(['g'])
            self.assertEqual(list(scratch.iterdir()), [])
            tight = Reproducer(base, scratch, 'check.py', groups, workspace_limit=50)
            with self.assertRaises(ValueError):
                tight.probe([])
            self.assertEqual(list(scratch.iterdir()), [])


if __name__ == '__main__':
    unittest.main()
