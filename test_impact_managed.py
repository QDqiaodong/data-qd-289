"""Managed-mode tests for :class:`impact.Checks`.

The acceptance suite mirrors the README example: ``a_tree.py`` delegates
through ``middle.py`` to ``leaf.py``, whose grandchild work outlives both
ancestors, while ``z_other.py`` observes an independent dependency.
"""
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from impact import Checks, Run, delegate  # noqa: E402

SUITE = ('a_tree.py', 'z_other.py')

LEAF_BASE = (
    'import leaf_dep\n'
    'from impact import delegate\n'
    'leaf_dep.value()\n'
)
LEAF_WITH_SUBPROCESS = LEAF_BASE + (
    'import subprocess, sys\n'
    'try:\n'
    '    subprocess.run([sys.executable, "-c", '
    '"import external_dep; external_dep.value()"])\n'
    'except Exception:\n'
    '    pass\n'
)
A_TREE_BASE = 'from impact import delegate\ndelegate("middle.py")\n'
MIDDLE_BASE = 'from impact import delegate\ndelegate("leaf.py")\n'


class ManagedFixture:
    def __init__(self, root):
        self.root = Path(root)
        self._write_common()
        (self.root / 'a_tree.py').write_text(A_TREE_BASE)
        (self.root / 'middle.py').write_text(MIDDLE_BASE)
        (self.root / 'leaf.py').write_text(LEAF_BASE)

    def _write_common(self):
        (self.root / 'z_other.py').write_text(
            'import other_dep\nother_dep.value()\n')
        (self.root / 'other_dep.py').write_text(
            'def value():\n    return 1\n')
        (self.root / 'leaf_dep.py').write_text(
            'def value():\n    return 2\n')
        (self.root / 'external_dep.py').write_text(
            'def value():\n    return 3\n')

    def checks(self, suite=SUITE, managed=True, name='coverage.json'):
        return Checks(self.root, self.root / name, suite, managed=managed)

    def catalog(self, name='coverage.json'):
        return json.loads((self.root / name).read_text())

    def wait_for(self, marker, timeout=5):
        deadline = time.monotonic() + timeout
        while not marker.is_file() and time.monotonic() < deadline:
            time.sleep(0.01)
        return marker.is_file()


class ManagedAcceptanceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.mkdtemp(prefix='impact-managed-')
        self.fixture = ManagedFixture(self.temp)
        self.checks = self.fixture.checks()

    def tearDown(self):
        shutil.rmtree(self.temp, ignore_errors=True)

    def test_delegation_tree_builds_complete_coverage(self):
        result = self.checks.run(set())
        self.assertEqual(result, Run(SUITE, ()))
        catalog = self.fixture.catalog()
        self.assertEqual(catalog['tests']['a_tree.py'], {
            'complete': True,
            'coverage': ['a_tree.py', 'leaf.py', 'leaf_dep.py', 'middle.py'],
        })
        self.assertEqual(catalog['tests']['z_other.py'], {
            'complete': True,
            'coverage': ['other_dep.py', 'z_other.py'],
        })

    def test_changes_select_only_the_root_whose_tree_observed_them(self):
        self.checks.run(set())
        self.assertEqual(self.checks.run({'leaf_dep.py'}),
                         Run(('a_tree.py',), ()))
        self.assertEqual(self.checks.run({'other_dep.py'}),
                         Run(('z_other.py',), ()))

    def test_subprocess_popen_marks_the_root_incomplete_even_when_caught(self):
        self.checks.run(set())
        (Path(self.temp) / 'leaf.py').write_text(LEAF_WITH_SUBPROCESS)
        # external_dep.py is an unknown changed path, so the full suite runs;
        # the run itself still succeeds.
        result = self.checks.run({'external_dep.py'})
        self.assertEqual(result, Run(SUITE, ()))
        catalog = self.fixture.catalog()
        self.assertFalse(catalog['tests']['a_tree.py']['complete'])
        self.assertIn('leaf.py', catalog['tests']['a_tree.py']['coverage'])
        self.assertTrue(catalog['tests']['z_other.py']['complete'])
        # A non-empty change forces the incomplete root to rerun even though
        # the change is known and disjoint from its observed paths.
        self.assertEqual(self.checks.run({'other_dep.py'}), Run(SUITE, ()))
        # The complete root is not dragged down by the incomplete one when no
        # change touches its paths: a disjoint change selects only the bad one.
        self.assertEqual(self.checks.run({'leaf_dep.py'}),
                         Run(('a_tree.py',), ()))

    def test_extra_complete_disjoint_root_stays_skippable(self):
        self.checks.run(set())
        (Path(self.temp) / 'x_extra.py').write_text(
            'import extra_dep\nextra_dep.value()\n')
        (Path(self.temp) / 'extra_dep.py').write_text(
            'def value():\n    return 4\n')
        three = self.fixture.checks(('a_tree.py', 'x_extra.py', 'z_other.py'))
        self.assertEqual(three.run(set()).selected,
                         ('a_tree.py', 'x_extra.py', 'z_other.py'))
        # a_tree is complete and other_dep is disjoint from it and x_extra,
        # so only z runs; the extra complete root stays skippable.
        self.assertEqual(three.run({'other_dep.py'}),
                         Run(('z_other.py',), ()))
        # Once a_tree is complete again, x_extra remains precisely skippable.
        self.assertEqual(three.run({'leaf_dep.py'}),
                         Run(('a_tree.py',), ()))
        self.assertEqual(three.run({'extra_dep.py'}),
                         Run(('x_extra.py',), ()))

    def test_completing_a_tree_restores_precise_selection(self):
        self.checks.run(set())
        (Path(self.temp) / 'leaf.py').write_text(LEAF_WITH_SUBPROCESS)
        self.checks.run({'external_dep.py'})
        self.assertFalse(self.fixture.catalog()['tests']['a_tree.py']['complete'])
        (Path(self.temp) / 'leaf.py').write_text(LEAF_BASE)
        # Known paths, but the root is incomplete: still selected alone...
        self.assertEqual(self.checks.run({'other_dep.py'}),
                         Run(('a_tree.py', 'z_other.py'), ()))
        self.assertTrue(self.fixture.catalog()['tests']['a_tree.py']['complete'])
        # ...and precise selection is back.
        self.assertEqual(self.checks.run({'other_dep.py'}),
                         Run(('z_other.py',), ()))

    def test_no_change_with_matching_catalog_starts_nothing(self):
        self.checks.run(set())
        self.assertEqual(self.checks.run(set()), Run((), ()))


class ManagedFailureTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.mkdtemp(prefix='impact-managed-fail-')
        self.fixture = ManagedFixture(self.temp)

    def tearDown(self):
        shutil.rmtree(self.temp, ignore_errors=True)

    def test_root_os_exit_kills_blocking_descendant_and_keeps_batch_order(self):
        root = Path(self.temp)
        checks = self.fixture.checks()
        # Establish a passing catalog with the healthy tree first.
        self.assertEqual(checks.run(set()), Run(SUITE, ()))
        marker = root / 'leaf.connected'
        (root / 'leaf.py').write_text(
            'import socket, time\n'
            's = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)\n'
            's.connect("\\x00impact-managed-osexit")\n'
            's.sendall(b"up")\n'
            'open(%r, "w").write("up")\n'
            'time.sleep(30)\n' % str(marker))
        (root / 'a_tree.py').write_text(
            'import os, time\n'
            'from impact import delegate\n'
            'delegate("middle.py")\n'
            'time.sleep(0.4)\n'
            'os._exit(23)\n')
        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        server.bind(b'\x00impact-managed-osexit')
        server.listen(2)
        holder = {}
        threading.Thread(target=lambda: holder.update(conn=server.accept()[0]),
                         daemon=True).start()
        started = time.monotonic()
        result = checks.run({'unknown_change.py'})
        elapsed = time.monotonic() - started
        # The failed root must not burn the whole five-second deadline.
        self.assertLess(elapsed, 4)
        self.assertEqual(result.failed, ('a_tree.py',))
        # The same-batch sibling still runs, in suite order.
        self.assertEqual(result.selected, ('a_tree.py', 'z_other.py'))
        conn = holder['conn']
        conn.settimeout(5)
        self.assertEqual(conn.recv(10), b'up')
        # Real exit evidence: the leaf's end of the socket is closed, not
        # merely an internal report that cleanup ran.
        self.assertEqual(conn.recv(10), b'')
        server.close()
        self._assert_no_workers()
        # The previous passing catalog is retained, including z's observation.
        catalog = self.fixture.catalog()
        self.assertTrue(catalog['tests']['z_other.py']['complete'])
        # Reopen: selection still follows the last successful coverage.
        reopened = self.fixture.checks()
        self.assertEqual(reopened.run({'other_dep.py'}),
                         Run(('z_other.py',), ()))

    def test_deadline_is_measured_from_root_start_with_late_delegation(self):
        root = Path(self.temp)
        (root / 'leaf.py').write_text(
            'import socket, time\n'
            's = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)\n'
            's.connect("\\x00impact-managed-late")\n'
            's.sendall(b"up")\n'
            'time.sleep(30)\n')
        (root / 'a_tree.py').write_text(
            'import time\n'
            'from impact import delegate\n'
            'time.sleep(4.2)\n'
            'delegate("middle.py")\n')
        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        server.bind(b'\x00impact-managed-late')
        server.listen(2)
        holder = {}
        threading.Thread(target=lambda: holder.update(conn=server.accept()[0]),
                         daemon=True).start()
        checks = self.fixture.checks()
        started = time.monotonic()
        result = checks.run(set())
        elapsed = time.monotonic() - started
        self.assertEqual(result, Run(('a_tree.py', 'z_other.py'),
                                     ('a_tree.py',)))
        # The deadline is anchored at root start (~5s), not at the 4.2s
        # delegation, so the root fails near five seconds.
        self.assertGreater(elapsed, 4.5)
        self.assertLess(elapsed, 6)
        conn = holder['conn']
        conn.settimeout(5)
        self.assertEqual(conn.recv(10), b'up')
        self.assertEqual(conn.recv(10), b'')
        server.close()
        self._assert_no_workers()

    def test_nonzero_system_exit_fails_the_root(self):
        (Path(self.temp) / 'a_tree.py').write_text('raise SystemExit(7)\n')
        self.assertEqual(self.fixture.checks().run(set()),
                         Run(SUITE, ('a_tree.py',)))
        self.assertFalse((Path(self.temp) / 'coverage.json').exists())

    def test_uncaught_exception_fails_the_root(self):
        (Path(self.temp) / 'a_tree.py').write_text('raise ValueError("boom")\n')
        result = self.fixture.checks().run(set())
        self.assertEqual(result.failed, ('a_tree.py',))

    def test_managed_call_timeout_fails_the_root(self):
        (Path(self.temp) / 'a_tree.py').write_text(
            'import time\ntime.sleep(6)\n')
        started = time.monotonic()
        result = self.fixture.checks().run(set())
        self.assertLess(time.monotonic() - started, 6)
        self.assertEqual(result.failed, ('a_tree.py',))
        self._assert_no_workers()

    def _assert_no_workers(self):
        out = subprocess.run(['pgrep', '-f', 'managed_worker.py'],
                             capture_output=True, text=True)
        self.assertEqual(out.stdout.strip(), '')


class ManagedDelegationRulesTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.mkdtemp(prefix='impact-managed-rules-')
        self.fixture = ManagedFixture(self.temp)

    def tearDown(self):
        shutil.rmtree(self.temp, ignore_errors=True)

    def test_delegate_outside_managed_process_raises_runtime_error(self):
        with self.assertRaises(RuntimeError):
            delegate('leaf.py')

    def test_invalid_delegation_paths_fail_the_root_even_when_caught(self):
        root = Path(self.temp)
        cases = [
            '../escape.py',
            '/abs/path.py',
            'not_python.txt',
            'missing.py',
            'dir/../leaf.py',
        ]
        for bad in cases:
            (root / 'a_tree.py').write_text(
                'from impact import delegate\n'
                'try:\n'
                '    delegate(%r)\n'
                'except ValueError:\n'
                '    pass\n' % bad)
            result = self.fixture.checks().run(set())
            self.assertEqual(result.failed, ('a_tree.py',),
                             msg=f'path {bad!r} should poison the root')

    def test_path_over_240_bytes_fails_the_root(self):
        long_name = 'd/' * 118 + 'leaf.py'
        self.assertGreater(len(long_name.encode()), 240)
        (Path(self.temp) / 'a_tree.py').write_text(
            'from impact import delegate\n'
            'try:\n'
            '    delegate(%r)\n'
            'except ValueError:\n'
            '    pass\n' % long_name)
        self.assertEqual(self.fixture.checks().run(set()).failed,
                         ('a_tree.py',))

    def test_symlink_escaping_the_project_fails_the_root(self):
        outside_root = Path(tempfile.mkdtemp(prefix='impact-outside-'))
        self.addCleanup(shutil.rmtree, outside_root, ignore_errors=True)
        (outside_root / 'evil.py').write_text('x = 1\n')
        (Path(self.temp) / 'link.py').symlink_to(outside_root / 'evil.py')
        (Path(self.temp) / 'a_tree.py').write_text(
            'from impact import delegate\n'
            'try:\n'
            '    delegate("link.py")\n'
            'except ValueError:\n'
            '    pass\n')
        self.assertEqual(self.fixture.checks().run(set()).failed,
                         ('a_tree.py',))

    def test_delegating_a_non_python_file_fails_the_root(self):
        (Path(self.temp) / 'notes.txt').write_text('hello\n')
        (Path(self.temp) / 'a_tree.py').write_text(
            'from impact import delegate\n'
            'try:\n'
            '    delegate("notes.txt")\n'
            'except ValueError:\n'
            '    pass\n')
        self.assertEqual(self.fixture.checks().run(set()).failed,
                         ('a_tree.py',))

    def test_more_than_32_delegations_fail_the_root(self):
        # 33 requests to the same path: each is a separate invocation, so the
        # 33rd is rejected and poisons the root even though it is caught.
        (Path(self.temp) / 'a_tree.py').write_text(
            'from impact import delegate\n'
            'for _ in range(33):\n'
            '    try:\n'
            '        delegate("leaf.py")\n'
            '    except ValueError:\n'
            '        pass\n')
        result = self.fixture.checks().run(set())
        self.assertEqual(result.failed, ('a_tree.py',))

    def test_depth_beyond_eight_fails_the_root(self):
        root = Path(self.temp)
        # root(depth 0) delegates d0(1) ... d8(9): the ninth-level script is
        # beyond the depth-8 limit.
        for depth in range(9):
            (root / f'd{depth}.py').write_text(
                'from impact import delegate\n'
                f'delegate("d{depth + 1}.py")\n')
        (root / 'd9.py').write_text('x = 1\n')
        (root / 'a_tree.py').write_text(
            'from impact import delegate\ndelegate("d0.py")\n')
        result = self.fixture.checks().run(set())
        self.assertEqual(result.failed, ('a_tree.py',))

    def test_depth_of_eight_is_allowed(self):
        root = Path(self.temp)
        # root(0) -> d0(1) -> ... -> d7(8): the deepest accepted level.
        for depth in range(7):
            (root / f'd{depth}.py').write_text(
                'from impact import delegate\n'
                f'delegate("d{depth + 1}.py")\n')
        (root / 'd7.py').write_text('x = 1\n')
        (root / 'a_tree.py').write_text(
            'from impact import delegate\ndelegate("d0.py")\n')
        result = self.fixture.checks().run(set())
        self.assertEqual(result.failed, ())
        coverage = self.fixture.catalog()['tests']['a_tree.py']['coverage']
        self.assertIn('d7.py', coverage)
        self.assertTrue(
            self.fixture.catalog()['tests']['a_tree.py']['complete'])

    def test_delegate_from_a_worker_thread_fails_the_root(self):
        (Path(self.temp) / 'a_tree.py').write_text(
            'import threading\n'
            'from impact import delegate\n'
            'errors = []\n'
            'def work():\n'
            '    try:\n'
            '        delegate("middle.py")\n'
            '    except ValueError as exc:\n'
            '        errors.append(str(exc))\n'
            'thread = threading.Thread(target=work)\n'
            'thread.start()\n'
            'thread.join()\n'
            'assert errors\n')
        result = self.fixture.checks().run(set())
        self.assertEqual(result.failed, ('a_tree.py',))

    def test_failure_in_an_intermediate_process_fails_the_root(self):
        (Path(self.temp) / 'middle.py').write_text(
            'from impact import delegate\n'
            'delegate("leaf.py")\n'
            'raise RuntimeError("middle broke")\n')
        result = self.fixture.checks().run(set())
        self.assertEqual(result.failed, ('a_tree.py',))
        # The already-accepted leaf still ran and gets reaped before return.
        self._assert_no_workers()

    def test_same_path_delegated_twice_runs_twice(self):
        marker = Path(self.temp) / 'hits.txt'
        (Path(self.temp) / 'a_tree.py').write_text(
            'from impact import delegate\n'
            'delegate("middle.py")\n'
            'delegate("middle.py")\n')
        (Path(self.temp) / 'middle.py').write_text(
            'with open(%r, "a") as handle:\n'
            '    handle.write("x\\n")\n' % str(marker))
        result = self.fixture.checks().run(set())
        self.assertEqual(result.failed, ())
        self.assertEqual(marker.read_text().strip().splitlines(), ['x', 'x'])

    def _assert_no_workers(self):
        out = subprocess.run(['pgrep', '-f', 'managed_worker.py'],
                             capture_output=True, text=True)
        self.assertEqual(out.stdout.strip(), '')


class ManagedCoverageLimitTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.mkdtemp(prefix='impact-managed-limits-')
        self.root = Path(self.temp)
        (self.root / 'z_other.py').write_text('x = 1\n')
        (self.root / 'a_tree.py').write_text(
            'from impact import delegate\n'
            'delegate("many.py")\n')

    def tearDown(self):
        shutil.rmtree(self.temp, ignore_errors=True)

    def test_more_than_4096_distinct_paths_fails_the_root(self):
        lines = ['import importlib']
        for idx in range(4097):
            (self.root / f'm{idx}.py').write_text('value = 1\n')
            lines.append(f'importlib.import_module("m{idx}")')
        (self.root / 'many.py').write_text('\n'.join(lines) + '\n')
        checks = Checks(self.root, self.root / 'coverage.json',
                        ('a_tree.py', 'z_other.py'), managed=True)
        result = checks.run(set())
        self.assertEqual(result.failed, ('a_tree.py',))
        self.assertFalse((self.root / 'coverage.json').exists())

    def test_observed_path_over_240_bytes_fails_the_root(self):
        # 120 two-byte components plus the file name: the observed POSIX path
        # itself exceeds 240 UTF-8 bytes while each directory name stays short.
        parts = ['d'] * 120
        deep_rel = '/'.join(parts) + '/m.py'
        self.assertGreater(len(deep_rel.encode()), 240)
        deep_dir = self.root.joinpath(*parts)
        deep_dir.mkdir(parents=True)
        (deep_dir / 'm.py').write_text('value = 1\n')
        # runpy executes the delegated script by its absolute path, which the
        # line tracer records back as the long project-relative POSIX path.
        (self.root / 'many.py').write_text(
            'import runpy\nrunpy.run_path(%r, run_name="__main__")\n'
            % str(deep_dir / 'm.py'))
        checks = Checks(self.root, self.root / 'coverage.json',
                        ('a_tree.py', 'z_other.py'), managed=True)
        result = checks.run(set())
        self.assertEqual(result.failed, ('a_tree.py',))


class ManagedConstructorTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.mkdtemp(prefix='impact-managed-ctor-')
        self.root = Path(self.temp)
        for idx in range(65):
            (self.root / f'check_{idx:02d}.py').write_text('x = 1\n')

    def tearDown(self):
        shutil.rmtree(self.temp, ignore_errors=True)

    def test_managed_suite_is_limited_to_64_roots(self):
        suite = tuple(f'check_{idx:02d}.py' for idx in range(65))
        with self.assertRaises(ValueError):
            Checks(self.root, self.root / 'c.json', suite, managed=True)

    def test_legacy_suite_has_no_root_limit(self):
        suite = tuple(f'check_{idx:02d}.py' for idx in range(65))
        checks = Checks(self.root, self.root / 'c.json', suite)
        self.assertEqual(len(checks.suite), 65)


class ManagedSelectionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.mkdtemp(prefix='impact-managed-select-')
        self.fixture = ManagedFixture(self.temp)

    def tearDown(self):
        shutil.rmtree(self.temp, ignore_errors=True)

    def test_unknown_change_path_selects_the_whole_suite(self):
        self.fixture.checks().run(set())
        result = self.fixture.checks().run({'brand_new.py'})
        self.assertEqual(result.selected, SUITE)

    def test_suite_change_selects_the_whole_suite(self):
        self.fixture.checks().run(set())
        (Path(self.temp) / 'x_extra.py').write_text('x = 1\n')
        changed = self.fixture.checks(('a_tree.py', 'x_extra.py', 'z_other.py'))
        self.assertEqual(changed.run(set()).selected,
                         ('a_tree.py', 'x_extra.py', 'z_other.py'))

    def test_incomplete_root_reruns_on_any_nonempty_known_change(self):
        checks = self.fixture.checks()
        checks.run(set())
        (Path(self.temp) / 'leaf.py').write_text(LEAF_WITH_SUBPROCESS)
        checks.run({'external_dep.py'})
        # other_dep is known, observed only by z, and disjoint from a_tree.
        result = checks.run({'other_dep.py'})
        self.assertEqual(result.selected, SUITE)

    def test_catalog_decisions_hold_after_reopen(self):
        checks = self.fixture.checks()
        checks.run(set())
        reopened = self.fixture.checks()
        self.assertEqual(reopened.run({'leaf_dep.py'}),
                         Run(('a_tree.py',), ()))
        self.assertEqual(reopened.run({'other_dep.py'}),
                         Run(('z_other.py',), ()))

    def test_legacy_catalog_is_not_managed_evidence(self):
        legacy = self.fixture.checks(managed=False, name='legacy.json')
        legacy.run(set())
        managed = self.fixture.checks(name='legacy.json')
        # No managed coverage information: one full successful run is needed.
        self.assertEqual(managed.run(set()).selected, SUITE)

    def test_mode_switch_back_to_legacy_selects_full_suite(self):
        managed = self.fixture.checks(name='switch.json')
        managed.run(set())
        legacy = self.fixture.checks(managed=False, name='switch.json')
        self.assertEqual(legacy.run(set()).selected, SUITE)

    def test_successful_batch_updates_only_roots_that_ran(self):
        checks = self.fixture.checks()
        checks.run(set())
        before = self.fixture.catalog()['tests']['z_other.py']
        checks.run({'leaf_dep.py'})
        after = self.fixture.catalog()['tests']['z_other.py']
        self.assertEqual(before, after)


if __name__ == '__main__':
    unittest.main(verbosity=2)
