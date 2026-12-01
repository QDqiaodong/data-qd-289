"""Pooled managed-mode tests for :class:`impact.Checks`.

The acceptance suite shares one four-seat pool across a batch:
``a_tree.py`` and ``b_tree.py`` declare three cumulative process slots
each, ``z_peer.py`` declares one, and a fourth root stays unselected.
Handshake connections back to the test process make every start, overlap,
close, and exit deterministic.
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
import uuid
from pathlib import Path
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from impact import Checks, Run  # noqa: E402

A_TREE_HEALTHY = 'from impact import delegate\ndelegate("a_middle.py")\n'
A_MIDDLE = 'from impact import delegate\ndelegate("a_leaf.py")\n'
A_LEAF_HEALTHY = 'import a_dep\na_dep.value()\n'
B_TREE_HEALTHY = ('from impact import delegate\n'
                  'delegate("b_one.py")\n'
                  'delegate("b_two.py")\n')
Z_PEER_HEALTHY = 'import z_dep\nz_dep.value()\n'
X_OTHER_HEALTHY = 'import x_dep\nx_dep.value()\n'


class HandshakeServer:
    """Abstract-socket server collecting script connections by identity.

    Each script sends its identity line right after connecting and then
    waits for a one-byte command, so the test can observe exactly which
    managed processes are alive and overlapping at each moment.
    """

    def __init__(self):
        self.name = f'impact-pool-{uuid.uuid4().hex}'
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.bind(b'\x00' + self.name.encode('ascii'))
        self.sock.listen(16)
        self.conns = {}
        self.lock = threading.Lock()
        self.thread = threading.Thread(target=self._accept, daemon=True)
        self.thread.start()

    def _accept(self):
        while True:
            try:
                conn, _ = self.sock.accept()
            except OSError:
                return
            try:
                conn.settimeout(10)
                ident = b''
                while not ident.endswith(b'\n'):
                    chunk = conn.recv(64)
                    if not chunk:
                        raise OSError('client went away')
                    ident += chunk
            except OSError:
                conn.close()
                continue
            with self.lock:
                self.conns[ident.strip().decode('ascii')] = conn

    def wait_for(self, idents, timeout=10):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self.lock:
                if all(ident in self.conns for ident in idents):
                    return True
            time.sleep(0.01)
        return False

    def has(self, ident):
        with self.lock:
            return ident in self.conns

    def send(self, ident, payload):
        with self.lock:
            conn = self.conns[ident]
        conn.sendall(payload)

    def read_eof(self, ident, timeout=10):
        with self.lock:
            conn = self.conns[ident]
        conn.settimeout(timeout)
        data = b''
        while True:
            chunk = conn.recv(64)
            if not chunk:
                return data
            data += chunk

    def close(self):
        self.sock.close()
        with self.lock:
            conns = list(self.conns.values())
        for conn in conns:
            try:
                conn.close()
            except OSError:
                pass


class PoolAcceptanceTests(unittest.TestCase):
    SUITE = ('a_tree.py', 'b_tree.py', 'x_other.py', 'z_peer.py')
    LIMITS = {'a_tree.py': 3, 'b_tree.py': 3, 'x_other.py': 1, 'z_peer.py': 1}

    def setUp(self):
        self.temp = tempfile.mkdtemp(prefix='impact-pool-')
        self.addCleanup(shutil.rmtree, self.temp, ignore_errors=True)
        self.root = Path(self.temp)
        (self.root / 'a_tree.py').write_text(A_TREE_HEALTHY)
        (self.root / 'a_middle.py').write_text(A_MIDDLE)
        (self.root / 'a_leaf.py').write_text(A_LEAF_HEALTHY)
        (self.root / 'b_tree.py').write_text(B_TREE_HEALTHY)
        (self.root / 'b_one.py').write_text('one = 1\n')
        (self.root / 'b_two.py').write_text('two = 2\n')
        (self.root / 'z_peer.py').write_text(Z_PEER_HEALTHY)
        (self.root / 'x_other.py').write_text(X_OTHER_HEALTHY)
        for name, value in (('a_dep', 1), ('z_dep', 2), ('z_dep2', 3),
                            ('x_dep', 4)):
            (self.root / f'{name}.py').write_text(
                f'def value():\n    return {value}\n')
        self.server = HandshakeServer()
        self.addCleanup(self.server.close)

    def pool_checks(self):
        return Checks(self.root, self.root / 'coverage.json', self.SUITE,
                      managed=True, worker_limit=4,
                      root_process_limits=dict(self.LIMITS))

    def _script(self, ident, *, extra='', wait=True, after=''):
        """Script body: run ``extra``, connect, identify, wait, run ``after``."""
        body = ('import socket\n' + extra
                + '_s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)\n'
                + f'_s.connect(b"\\x00" + {self.server.name!r}.encode("ascii"))\n'
                + f'_s.sendall({ident!r}.encode("ascii") + b"\\n")\n')
        if wait:
            body += '_s.recv(1)\n'
        return body + after

    def _marker(self, name):
        return self.root / f'{name}.done'

    def test_light_root_overtakes_heavy_and_failed_tree_frees_seats(self):
        # Establish successful coverage through the plain managed entry: the
        # pool batch must reuse this managed-1 evidence for selection.
        baseline = Checks(self.root, self.root / 'coverage.json', self.SUITE,
                          managed=True)
        self.assertEqual(baseline.run(set()), Run(self.SUITE, ()))
        before = json.loads((self.root / 'coverage.json').read_text())

        # Rewrite the three selected roots for the supervised batch.
        (self.root / 'a_tree.py').write_text(self._script(
            'a', extra='import os\nfrom impact import delegate\n'
                       'delegate("a_middle.py")\n',
            after='os._exit(23)\n'))
        (self.root / 'a_leaf.py').write_text(self._script(
            'leaf', wait=False, after='import time\ntime.sleep(30)\n'))
        (self.root / 'b_tree.py').write_text(self._script(
            'b', extra='from impact import delegate\n'
                       'delegate("b_one.py")\ndelegate("b_two.py")\n',
            after=f'open({str(self._marker("b"))!r}, "w").write("done")\n'))
        (self.root / 'b_one.py').write_text(self._script(
            'b1', after=f'open({str(self._marker("b1"))!r}, "w").write("done")\n'))
        (self.root / 'b_two.py').write_text(self._script(
            'b2', after=f'open({str(self._marker("b2"))!r}, "w").write("done")\n'))
        # z executes a different dependency path in this (failing) batch.
        (self.root / 'z_peer.py').write_text(self._script(
            'z', extra='import z_dep2\nassert z_dep2.value() == 3\n',
            after=f'open({str(self._marker("z"))!r}, "w").write("done")\n'))

        checks = self.pool_checks()
        self.assertEqual(checks.peak_workers, 0)
        holder = {}
        batch = threading.Thread(
            target=lambda: holder.update(
                result=checks.run({'a_tree.py', 'b_tree.py', 'z_peer.py'})),
            daemon=True)
        started = time.monotonic()
        batch.start()

        # Phase 1: a_tree, its grandchild a_leaf, and the light root z are
        # online together while b_tree's three declared slots cannot be
        # honored next to a_tree's.  The descendant runs while its own root
        # is still online; b_tree may or may not have started yet.
        self.assertTrue(self.server.wait_for({'a', 'leaf', 'z'}))

        # Phase 2: a_tree dies abnormally; only its own tree is torn down.
        self.server.send('a', b'x')
        # Real exit evidence: a_leaf's held connection closes for good.
        self.assertEqual(self.server.read_eof('leaf'), b'')
        # b_tree and its two managed descendants now run while z stays online.
        self.assertTrue(self.server.wait_for({'b', 'b1', 'b2'}))
        self.assertLess(time.monotonic() - started, 5)
        for ident in ('z', 'b', 'b1', 'b2'):
            self.server.send(ident, b'f')
        batch.join(timeout=15)
        self.assertFalse(batch.is_alive())

        result = holder['result']
        self.assertEqual(result.selected, ('a_tree.py', 'b_tree.py', 'z_peer.py'))
        self.assertEqual(result.failed, ('a_tree.py',))
        # Four processes were actually online at once; the pool never
        # exceeded its four seats.
        self.assertEqual(checks.peak_workers, 4)
        for ident in ('z', 'b', 'b1', 'b2'):
            self.assertTrue(self._marker(ident).is_file(), ident)
        self.assertFalse(self._marker('leaf').exists())
        self._assert_no_workers()

        # The failed batch preserved the whole previous coverage, including
        # the unselected root and z's old dependency path.
        self.assertEqual(json.loads((self.root / 'coverage.json').read_text()),
                         before)

        # Recovery: repair a_tree, reopen the catalog, and report only z's
        # previously known change; selection still follows the old coverage.
        (self.root / 'a_tree.py').write_text(A_TREE_HEALTHY)
        (self.root / 'b_tree.py').write_text(B_TREE_HEALTHY)
        (self.root / 'z_peer.py').write_text(Z_PEER_HEALTHY)
        reopened = self.pool_checks()
        self.assertEqual(reopened.run({'z_dep.py'}), Run(('z_peer.py',), ()))
        self.assertEqual(reopened.peak_workers, 1)

    def _assert_no_workers(self):
        out = subprocess.run(['pgrep', '-f', 'managed_worker.py'],
                             capture_output=True, text=True)
        self.assertEqual(out.stdout.strip(), '')


class PoolCumulativeLimitTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.mkdtemp(prefix='impact-pool-limit-')
        self.addCleanup(shutil.rmtree, self.temp, ignore_errors=True)
        self.root = Path(self.temp)

    def test_redelegation_after_confirmed_exit_is_still_rejected(self):
        hits = self.root / 'hits.txt'
        (self.root / 'c_leaf.py').write_text(
            f'with open({str(hits)!r}, "a") as handle:\n'
            '    handle.write("x\\n")\n')
        # The root delegates once, waits until the first leaf has really
        # exited (hits file visible plus settle time), then delegates the
        # same path again.  The cumulative limit of 2 (root + first leaf)
        # rejects the second request even though the seat is free again.
        (self.root / 'c_tree.py').write_text(
            'import time\n'
            'from pathlib import Path\n'
            'from impact import delegate\n'
            'delegate("c_leaf.py")\n'
            f'for _ in range(400):\n'
            f'    if Path({str(hits)!r}).is_file():\n'
            '        break\n'
            '    time.sleep(0.01)\n'
            'time.sleep(0.5)\n'
            'try:\n'
            '    delegate("c_leaf.py")\n'
            'except ValueError:\n'
            '    pass\n')
        z_done = self.root / 'z.done'
        (self.root / 'z_peer.py').write_text(
            f'open({str(z_done)!r}, "w").write("done")\n')
        checks = Checks(self.root, self.root / 'coverage.json',
                        ('c_tree.py', 'z_peer.py'), managed=True,
                        worker_limit=2,
                        root_process_limits={'c_tree.py': 2, 'z_peer.py': 1})
        result = checks.run(set())
        # Swallowing the ValueError cannot save the root.
        self.assertEqual(result.failed, ('c_tree.py',))
        self.assertEqual(result.selected, ('c_tree.py', 'z_peer.py'))
        # The rejected request never started the script a second time.
        self.assertEqual(hits.read_text().splitlines(), ['x'])
        # The independent root still ran after the seats came back.
        self.assertTrue(z_done.is_file())
        self.assertEqual(checks.peak_workers, 2)
        self.assertFalse((self.root / 'coverage.json').exists())


class PoolQueueTests(unittest.TestCase):
    def test_queued_roots_do_not_burn_their_five_second_deadline(self):
        temp = tempfile.mkdtemp(prefix='impact-pool-queue-')
        self.addCleanup(shutil.rmtree, temp, ignore_errors=True)
        root = Path(temp)
        records = root / 'records.jsonl'
        for idx in (1, 2, 3):
            (root / f'q{idx}.py').write_text(
                'import json, time\n'
                '_start = time.monotonic()\n'
                'time.sleep(2.6)\n'
                f'with open({str(records)!r}, "a") as handle:\n'
                '    handle.write(json.dumps({'
                f'"root": "q{idx}.py", "start": _start, '
                '"end": time.monotonic()}) + "\\n")\n')
        suite = ('q1.py', 'q2.py', 'q3.py')
        checks = Checks(root, root / 'coverage.json', suite, managed=True,
                        worker_limit=1,
                        root_process_limits={name: 1 for name in suite})
        started = time.monotonic()
        result = checks.run(set())
        self.assertEqual(result, Run(suite, ()))
        by_root = {}
        for line in records.read_text().splitlines():
            entry = json.loads(line)
            by_root[entry['root']] = entry
        # One seat serializes the roots...
        self.assertGreaterEqual(by_root['q2.py']['start'],
                                by_root['q1.py']['end'])
        self.assertGreaterEqual(by_root['q3.py']['start'],
                                by_root['q2.py']['end'])
        # ...so the third root queued for more than five seconds, yet its
        # deadline only started with its process and it still passed.
        self.assertGreater(by_root['q3.py']['start'] - started, 5)
        self.assertEqual(checks.peak_workers, 1)


class PoolStartFailureTests(unittest.TestCase):
    def test_root_start_failure_fails_only_that_root(self):
        temp = tempfile.mkdtemp(prefix='impact-pool-spawn-')
        self.addCleanup(shutil.rmtree, temp, ignore_errors=True)
        root = Path(temp)
        (root / 'a.py').write_text('x = 1\n')
        marker = root / 'b.done'
        (root / 'b.py').write_text(
            f'open({str(marker)!r}, "w").write("done")\n')
        checks = Checks(root, root / 'coverage.json', ('a.py', 'b.py'),
                        managed=True, worker_limit=2,
                        root_process_limits={'a.py': 1, 'b.py': 1})
        real_popen = subprocess.Popen
        state = {'raised': False}

        def flaky(command, **kwargs):
            if not state['raised']:
                state['raised'] = True
                raise OSError('cannot fork')
            return real_popen(command, **kwargs)

        # The first root of the batch cannot be spawned; the sibling root
        # must still run and the batch must report only the failed root.
        with mock.patch('subprocess.Popen', side_effect=flaky):
            result = checks.run(set())
        self.assertEqual(result.selected, ('a.py', 'b.py'))
        self.assertEqual(result.failed, ('a.py',))
        self.assertTrue(marker.is_file())
        self.assertEqual(checks.peak_workers, 1)
        self.assertFalse((root / 'coverage.json').exists())


class PoolDeadlineTests(unittest.TestCase):
    def test_deadline_starts_at_root_start_and_covers_accepted_descendants(self):
        temp = tempfile.mkdtemp(prefix='impact-pool-deadline-')
        self.addCleanup(shutil.rmtree, temp, ignore_errors=True)
        root = Path(temp)
        (root / 'slow_tree.py').write_text(
            'import time\n'
            'from impact import delegate\n'
            'time.sleep(4.2)\n'
            'delegate("slow_leaf.py")\n')
        (root / 'slow_leaf.py').write_text('import time\ntime.sleep(30)\n')
        (root / 'z_peer.py').write_text('x = 1\n')
        checks = Checks(root, root / 'coverage.json',
                        ('slow_tree.py', 'z_peer.py'), managed=True,
                        worker_limit=2,
                        root_process_limits={'slow_tree.py': 2,
                                             'z_peer.py': 1})
        started = time.monotonic()
        result = checks.run(set())
        elapsed = time.monotonic() - started
        self.assertEqual(result.selected, ('slow_tree.py', 'z_peer.py'))
        self.assertEqual(result.failed, ('slow_tree.py',))
        # The deadline is anchored at the root's start (~5s), not at the
        # late delegation, and the accepted descendant is torn down too.
        self.assertGreater(elapsed, 4.5)
        self.assertLess(elapsed, 7)
        out = subprocess.run(['pgrep', '-f', 'managed_worker.py'],
                             capture_output=True, text=True)
        self.assertEqual(out.stdout.strip(), '')


class PoolConstructorTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.mkdtemp(prefix='impact-pool-ctor-')
        self.addCleanup(shutil.rmtree, self.temp, ignore_errors=True)
        self.root = Path(self.temp)
        (self.root / 'a.py').write_text('x = 1\n')
        (self.root / 'b.py').write_text('x = 1\n')
        self.catalog = self.root / 'coverage.json'
        self.limits = {'a.py': 1, 'b.py': 2}

    def checks(self, **kwargs):
        return Checks(self.root, self.catalog, ('a.py', 'b.py'), **kwargs)

    def test_pool_params_must_be_passed_together(self):
        with self.assertRaises(ValueError):
            self.checks(managed=True, worker_limit=2)
        with self.assertRaises(ValueError):
            self.checks(managed=True, root_process_limits=dict(self.limits))

    def test_pool_params_require_managed_mode(self):
        with self.assertRaises(ValueError):
            self.checks(worker_limit=2, root_process_limits=dict(self.limits))
        with self.assertRaises(ValueError):
            self.checks(managed=False, worker_limit=2,
                        root_process_limits=dict(self.limits))

    def test_worker_limit_bounds(self):
        for bad in (0, 17, -1, 2.5, '2', True, False):
            with self.assertRaises(ValueError, msg=repr(bad)):
                self.checks(managed=True, worker_limit=bad,
                            root_process_limits=dict(self.limits))
        for good in (1, 16):
            checks = self.checks(managed=True, worker_limit=good,
                                 root_process_limits=
                                 {'a.py': 1, 'b.py': 1} if good == 1
                                 else dict(self.limits))
            self.assertEqual(checks.worker_limit, good)

    def test_root_process_limits_must_cover_exactly_the_suite(self):
        with self.assertRaises(ValueError):
            self.checks(managed=True, worker_limit=2,
                        root_process_limits={'a.py': 1})
        with self.assertRaises(ValueError):
            self.checks(managed=True, worker_limit=2,
                        root_process_limits={'a.py': 1, 'b.py': 1,
                                             'c.py': 1})
        with self.assertRaises(ValueError):
            self.checks(managed=True, worker_limit=2,
                        root_process_limits='a.py')

    def test_root_process_limit_values(self):
        for bad in (0, 3, -1, 1.5, '1', True):
            with self.assertRaises(ValueError, msg=repr(bad)):
                self.checks(managed=True, worker_limit=2,
                            root_process_limits={'a.py': bad, 'b.py': 1})

    def test_pool_suite_is_still_limited_to_64_roots(self):
        root = self.root
        suite = tuple(f'check_{idx:02d}.py' for idx in range(65))
        limits = {name: 1 for name in suite}
        with self.assertRaises(ValueError):
            Checks(root, self.catalog, suite, managed=True,
                   worker_limit=4, root_process_limits=limits)

    def test_peak_workers_is_zero_before_the_first_run(self):
        checks = self.checks(managed=True, worker_limit=2,
                             root_process_limits=dict(self.limits))
        self.assertEqual(checks.peak_workers, 0)
        # An empty selection starts no process: the peak stays zero.
        self.assertEqual(checks.run(set()), Run(('a.py', 'b.py'), ()))
        self.assertEqual(checks.run(set()), Run((), ()))
        self.assertEqual(checks.peak_workers, 0)


class PoolSelectionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.mkdtemp(prefix='impact-pool-select-')
        self.addCleanup(shutil.rmtree, self.temp, ignore_errors=True)
        self.root = Path(self.temp)
        (self.root / 'm_tree.py').write_text(
            'from impact import delegate\ndelegate("m_leaf.py")\n')
        (self.root / 'm_leaf.py').write_text('import m_dep\nm_dep.value()\n')
        (self.root / 'm_dep.py').write_text('def value():\n    return 1\n')
        (self.root / 'z_peer.py').write_text('import z_dep\nz_dep.value()\n')
        (self.root / 'z_dep.py').write_text('def value():\n    return 2\n')
        self.suite = ('m_tree.py', 'z_peer.py')
        self.limits = {'m_tree.py': 2, 'z_peer.py': 1}

    def pool_checks(self):
        return Checks(self.root, self.root / 'coverage.json', self.suite,
                      managed=True, worker_limit=2,
                      root_process_limits=dict(self.limits))

    def test_pool_catalog_is_managed1_evidence_for_plain_managed(self):
        pool = self.pool_checks()
        self.assertEqual(pool.run(set()), Run(self.suite, ()))
        catalog = json.loads((self.root / 'coverage.json').read_text())
        self.assertEqual(catalog['version'], 'managed-1')
        plain = Checks(self.root, self.root / 'coverage.json', self.suite,
                       managed=True)
        self.assertEqual(plain.run({'z_dep.py'}), Run(('z_peer.py',), ()))
        self.assertEqual(plain.run({'m_dep.py'}), Run(('m_tree.py',), ()))

    def test_pool_selects_from_plain_managed_evidence(self):
        plain = Checks(self.root, self.root / 'coverage.json', self.suite,
                       managed=True)
        self.assertEqual(plain.run(set()), Run(self.suite, ()))
        pool = self.pool_checks()
        self.assertEqual(pool.run({'m_dep.py'}), Run(('m_tree.py',), ()))
        self.assertEqual(pool.run(set()), Run((), ()))


if __name__ == '__main__':
    unittest.main(verbosity=2)
