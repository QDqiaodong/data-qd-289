"""Select and actually execute quality checks using last passing file coverage.

Default (unmanaged) runs execute each selected root script in one isolated
process and record the project paths its main thread executes.  With
``managed=True`` the runner supervises a whole process tree per root:
scripts may call :func:`delegate` from their main thread to schedule further
project scripts, ancestors may exit before their descendants, and a single
five-second deadline measured from the root's start bounds every managed
process in the tree.
"""
import json
import os
import signal
import socket
import struct
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory

from impact_runtime import (MAX_DELEGATES, MAX_DEPTH, MAX_PATH_BYTES,
                            validate_path)

WORKER = Path(__file__).with_name('coverage_worker.py').resolve()
MANAGED_WORKER = Path(__file__).with_name('managed_worker.py').resolve()

MAX_ROOTS = 64
MAX_OBSERVED_PATHS = 4096
DEADLINE_SECONDS = 5
CATALOG_VERSION = 'managed-1'


@dataclass(frozen=True)
class Run:
    selected: tuple
    failed: tuple


def relative(name):
    path = PurePosixPath(name)
    if path.is_absolute() or '..' in path.parts or not path.parts or path.as_posix() != name:
        raise ValueError(f'expected normalized project-relative path: {name}')
    return name


def delegate(path):
    """Delegate to a project ``.py`` file; only valid inside managed scripts."""
    # Imported lazily so unmanaged processes keep paying nothing.
    from impact_runtime import delegate as _delegate
    return _delegate(path)


class Checks:
    def __init__(self, project, catalog, suite, *, managed=False):
        self.project = Path(project).resolve()
        self.catalog = Path(catalog).resolve()
        self.managed = bool(managed)
        self.suite = tuple(sorted({relative(test) for test in suite}))
        if not self.suite:
            raise ValueError('empty suite')
        if self.managed and len(self.suite) > MAX_ROOTS:
            raise ValueError(f'at most {MAX_ROOTS} root checks are supported')
        if any(not (self.project / test).resolve().is_relative_to(self.project)
               for test in self.suite):
            raise ValueError('checks must live in the project directory')

    # ------------------------------------------------------------------ run

    def run(self, changed):
        changed = {relative(path) for path in changed}
        prior = self._read_catalog()
        selected = self._select(prior, changed)
        if not selected:
            return Run((), ())
        with TemporaryDirectory(dir=self.catalog.parent) as work:
            if self.managed:
                success = self._run_managed(selected, work)
            else:
                success = self._run_legacy(selected, work)
            failed = tuple(test for test in selected if test not in success)
            if not failed:
                observed = dict(prior.get('tests', {}))
                observed.update(success)
                if self.managed:
                    payload = {'version': CATALOG_VERSION,
                               'project': str(self.project),
                               'managed': True,
                               'tests': observed}
                else:
                    payload = {'project': str(self.project), 'tests': observed}
                staged = Path(work) / 'catalog.json'
                staged.write_text(json.dumps(payload, sort_keys=True))
                os.replace(staged, self.catalog)
        return Run(tuple(selected), failed)

    # -------------------------------------------------------------- catalog

    def _read_catalog(self):
        if not self.catalog.exists():
            return {'tests': {}}
        try:
            data = json.loads(self.catalog.read_text())
        except (OSError, ValueError):
            return {'tests': {}}
        if data.get('project') != str(self.project):
            return {'tests': {}}
        tests = data.get('tests')
        if not isinstance(tests, dict):
            return {'tests': {}}
        if self.managed and data.get('version') != CATALOG_VERSION:
            # A legacy catalog (or any foreign format) establishes no managed
            # evidence; one full successful run builds the new evidence.
            return {'tests': {}}
        return {'tests': tests}

    def _usable(self, prior):
        tests = prior.get('tests', {})
        if set(tests) != set(self.suite):
            return False
        if not self.managed:
            # A managed catalog (dict entries) is foreign evidence for a
            # legacy runner: switching modes selects the whole suite.
            return all(isinstance(entry, list) for entry in tests.values())
        return all(isinstance(entry, dict)
                   and isinstance(entry.get('coverage'), list)
                   and isinstance(entry.get('complete'), bool)
                   for entry in tests.values())

    def _select(self, prior, changed):
        if not self._usable(prior):
            return self.suite
        tests = prior['tests']
        known = {path for entry in tests.values()
                 for path in (entry['coverage'] if self.managed else entry)}
        if changed - known:
            # Unknown changed paths: no root can be proven unaffected.
            return self.suite
        if not changed:
            return ()
        if not self.managed:
            return tuple(test for test in self.suite
                         if changed.intersection(tests[test]))
        selected = []
        for test in self.suite:
            entry = tests[test]
            if not entry['complete']:
                # A non-empty change forces every incomplete root to rerun,
                # even when the changed paths are known and disjoint.
                selected.append(test)
            elif changed.intersection(entry['coverage']):
                selected.append(test)
        return tuple(selected)

    # ------------------------------------------------------- legacy runner

    def _run_legacy(self, selected, work):
        success = {}
        for idx, test in enumerate(selected):
            output = Path(work) / f'{idx}.json'
            command = [sys.executable, '-I', '-B', '-X',
                       f'pycache_prefix={Path(work) / "pycache"}',
                       str(WORKER), str(self.project), test, str(output)]
            try:
                result = subprocess.run(command, cwd=self.project,
                                        capture_output=True, timeout=DEADLINE_SECONDS)
            except subprocess.TimeoutExpired:
                continue
            if result.returncode != 0 or not output.is_file():
                continue
            try:
                paths = json.loads(output.read_text())
            except (OSError, ValueError):
                continue
            success[test] = paths
        return success

    # ------------------------------------------------------ managed runner

    def _run_managed(self, selected, work):
        success = {}
        for idx, test in enumerate(selected):
            tree = _Tree(self.project, Path(work) / f'tree-{idx}',
                         test, DEADLINE_SECONDS)
            entry = tree.run()
            if entry is not None:
                success[test] = entry
        return success


class _Tree:
    """Supervise one root script and all of its accepted managed descendants."""

    def __init__(self, project, work_dir, root, timeout):
        self.project = project
        self.work_dir = work_dir
        self.root = root
        self.deadline = time.monotonic() + timeout
        self.sock_name = f'impact-{os.getpid()}-{uuid.uuid4().hex}'
        self.procs = {}
        self.result_paths = {}
        self.results = {}
        self.depths = {}
        self.used = 0
        self.delegations = 0
        self.server = None

    def run(self):
        self.work_dir.mkdir(parents=True, exist_ok=True)
        self.server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.server.bind(b'\x00' + self.sock_name.encode('ascii'))
        self.server.listen(MAX_DELEGATES)
        self.server.setblocking(False)
        self._spawn(self.root, 0)
        entry = None
        try:
            entry = self._loop()
        finally:
            self._kill_all()
            try:
                self.server.close()
            except OSError:
                pass
        return entry

    # ----------------------------------------------------------- spawning

    def _spawn(self, script, depth):
        index = self.used
        self.used += 1
        result_path = self.work_dir / f'{index}.json'
        descriptor = self.work_dir / f'{index}.desc.json'
        descriptor.write_text(json.dumps({
            'project': str(self.project),
            'script': script,
            'result': str(result_path),
            'sock_name': self.sock_name,
            'deadline': self.deadline,
            'depth': depth,
        }))
        command = [sys.executable, '-I', '-B', '-X',
                   f'pycache_prefix={self.work_dir / "pycache"}',
                   str(MANAGED_WORKER), str(descriptor)]
        proc = subprocess.Popen(command, cwd=self.project,
                                start_new_session=True)
        self.procs[proc.pid] = proc
        self.result_paths[proc.pid] = result_path
        self.depths[proc.pid] = depth
        return proc

    def _evaluate(self, conn, request):
        """Return the JSON reply for a delegation request."""
        raw = request.get('path') if isinstance(request, dict) else None
        try:
            path = validate_path(self.project, raw)
        except ValueError as exc:
            return {'status': 'error', 'reason': str(exc)}
        cred = conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED,
                               struct.calcsize('3i'))
        peer_pid = struct.unpack('3i', cred)[0]
        if peer_pid not in self.procs:
            return {'status': 'error', 'reason': 'delegation from an unknown process'}
        if self.delegations >= MAX_DELEGATES:
            return {'status': 'error',
                    'reason': f'at most {MAX_DELEGATES} delegations are accepted per root'}
        depth = self.depths[peer_pid] + 1
        if depth > MAX_DEPTH:
            return {'status': 'error',
                    'reason': f'delegation depth may not exceed {MAX_DEPTH} (root is depth 0)'}
        if time.monotonic() >= self.deadline:
            return {'status': 'error',
                    'reason': 'the five-second tree deadline has passed'}
        # Two delegations of the same path are distinct invocations: the
        # spawn happens unconditionally once the request is valid.
        self.delegations += 1
        self._spawn(path, depth)
        return {'status': 'ok'}

    # -------------------------------------------------------------- loop

    def _loop(self):
        while self.procs:
            # 1. Service every delegation request that is already waiting.
            while True:
                try:
                    conn, _ = self.server.accept()
                except BlockingIOError:
                    break
                with conn:
                    # A half-open request must not block the loop past the
                    # shared deadline.
                    conn.settimeout(max(0.001, self.deadline - time.monotonic()))
                    try:
                        payload = b''
                        stalled = False
                        while not payload.endswith(b'\n'):
                            try:
                                chunk = conn.recv(65536)
                            except socket.timeout:
                                stalled = True
                                break
                            if not chunk:
                                break
                            payload += chunk
                        if stalled:
                            reply = {'status': 'error',
                                     'reason': 'delegation request stalled past the tree deadline'}
                        else:
                            try:
                                request = json.loads(payload.decode('utf-8'))
                                reply = self._evaluate(conn, request)
                            except (ValueError, OSError) as exc:
                                reply = {'status': 'error', 'reason': str(exc)}
                        try:
                            conn.sendall((json.dumps(reply) + '\n').encode('utf-8'))
                            conn.shutdown(socket.SHUT_RDWR)
                        except OSError:
                            pass
                    except OSError:
                        # A dead client simply gets no accepted delegation;
                        # its process exit is reaped below.
                        pass

            # 2. Reap every managed process that has exited.
            for pid, proc in list(self.procs.items()):
                rc = proc.poll()
                if rc is None:
                    continue
                del self.procs[pid]
                result_path = self.result_paths.pop(pid)
                self.depths.pop(pid)
                if rc != 0:
                    return None
                try:
                    result = json.loads(result_path.read_text())
                except (OSError, ValueError):
                    return None
                if (not isinstance(result, dict) or result.get('pid') != pid
                        or not isinstance(result.get('coverage'), list)
                        or not isinstance(result.get('incomplete'), bool)):
                    return None
                self.results[pid] = result

            # 3. The shared deadline has passed: nothing new may start and
            # anything still running makes the root fail.
            if time.monotonic() >= self.deadline:
                return None

            if self.procs:
                time.sleep(0.01)
        return self._collect()

    def _collect(self):
        coverage, incomplete = set(), False
        for result in self.results.values():
            paths = result['coverage']
            if any(not isinstance(path, str)
                   or len(path.encode('utf-8')) > MAX_PATH_BYTES
                   for path in paths):
                return None
            coverage.update(paths)
            incomplete = incomplete or result['incomplete']
        if len(coverage) > MAX_OBSERVED_PATHS:
            return None
        return {'coverage': sorted(coverage), 'complete': not incomplete}

    def _kill_all(self):
        """Terminate every still-running descendant before returning.

        Managed scripts share one process group (the root is its leader), so
        SIGKILL on the group also removes ordinary subprocesses the scripts
        spawned.  Wait for the actual process exits: the guarantee is about
        real descendants being gone, not about an internal state report.
        """
        groups = set()
        for proc in self.procs.values():
            if proc.poll() is not None:
                continue
            try:
                groups.add(os.getpgid(proc.pid))
            except ProcessLookupError:
                pass
        for pgid in groups:
            try:
                os.killpg(pgid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        for proc in list(self.procs.values()):
            try:
                proc.wait(timeout=DEADLINE_SECONDS)
            except (ProcessLookupError, subprocess.TimeoutExpired):
                pass
        self.procs.clear()
