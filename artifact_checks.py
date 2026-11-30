"""Artifact-aware quality gate for pipelined Python checks.

A :class:`ArtifactChecks` instance runs the same kind of isolated, five-second
Python check scripts as :mod:`impact`, but the jobs additionally declare named
binary artifacts they consume and produce.  A consumer only reruns when it is
directly affected by a changed source path or when one of its declared inputs
actually gets different bytes.

Published bytes stay readable while a candidate batch is running.  The switch
of artifacts and path coverage happens at most once per batch and only when
every required check succeeds.
"""
import fcntl
import hashlib
import json
import os
import re
import subprocess
import sys
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

WORKER = Path(__file__).with_name('artifact_worker.py').resolve()

NAME_RE = re.compile(r'^[A-Za-z0-9_-]{1,32}$')
MAX_CHUNK = 64 * 1024
MAX_ARTIFACT = 1024 * 1024
MAX_BUDGET = 32 * 1024 * 1024
MAX_JOBS = 64
MAX_ARTIFACTS = 128
MAX_IO = 16
TIMEOUT_SECONDS = 5


class ArtifactError(RuntimeError):
    """Raised inside a check process for an artifact interface violation."""


@dataclass(frozen=True)
class Run:
    """Result of one batch: ``selected`` ran, the rest did not."""
    selected: tuple
    failed: tuple
    blocked: tuple
    published: bool


def relative(name):
    path = PurePosixPath(name)
    if path.is_absolute() or '..' in path.parts or not path.parts or path.as_posix() != name:
        raise ValueError(f'expected normalized project-relative path: {name}')
    return name


def _validated_jobs(project, jobs):
    if not isinstance(jobs, dict) or not jobs:
        raise ValueError('jobs must be a non-empty mapping of script paths')
    if len(jobs) > MAX_JOBS:
        raise ValueError(f'at most {MAX_JOBS} checks are supported')
    normalized = {}
    artifact_names = set()
    producer = {}
    for script, spec in jobs.items():
        relative(script)
        if not isinstance(spec, dict) or set(spec) != {'inputs', 'outputs'}:
            raise ValueError(f'job {script} needs inputs and outputs sequences')
        io_pair = {}
        for kind in ('inputs', 'outputs'):
            names = spec[kind]
            if not isinstance(names, (list, tuple)) or len(names) > MAX_IO:
                raise ValueError(f'{script}.{kind} must be a sequence of at most {MAX_IO} names')
            seen = set()
            for name in names:
                if not isinstance(name, str) or not NAME_RE.fullmatch(name):
                    raise ValueError(f'invalid artifact name: {name!r}')
                if name in seen:
                    raise ValueError(f'duplicate artifact {name} in {script}.{kind}')
                seen.add(name)
            io_pair[kind] = tuple(names)
            artifact_names.update(names)
        normalized[script] = io_pair
        for name in io_pair['outputs']:
            if name in producer:
                raise ValueError(f'artifact {name} has more than one producer')
            producer[name] = script
    if len(artifact_names) > MAX_ARTIFACTS:
        raise ValueError(f'at most {MAX_ARTIFACTS} artifacts are supported')
    for script, spec in normalized.items():
        resolved = (project / script).resolve()
        if not resolved.is_relative_to(project) or not resolved.is_file():
            raise ValueError(f'check script does not exist in the project: {script}')
        for name in spec['inputs']:
            if name not in producer:
                raise ValueError(f'input {name} of {script} has no producer')
    _assert_acyclic(normalized, producer)
    return dict(sorted(normalized.items())), producer


def _assert_acyclic(jobs, producer):
    color = {}

    def visit(script):
        color[script] = 1
        for name in jobs[script]['inputs']:
            upstream = producer[name]
            if color.get(upstream) == 1:
                raise ValueError(f'artifact dependency cycle through {script} -> {upstream}')
            if color.get(upstream) != 2:
                visit(upstream)
        color[script] = 2

    for script in jobs:
        if color.get(script, 0) == 0:
            visit(script)


def payload_usage(payload):
    """Sum ``st_size`` of regular files under ``payload``, deduped by inode."""
    seen = set()
    total = 0
    for dirpath, _dirnames, filenames in os.walk(payload):
        for filename in filenames:
            st = os.stat(os.path.join(dirpath, filename))
            key = (st.st_dev, st.st_ino)
            if key in seen or not os.path.isfile(os.path.join(dirpath, filename)):
                continue
            seen.add(key)
            total += st.st_size
    return total


class _Input:
    def __init__(self, path, task):
        self._fh = open(path, 'rb')
        self._task = task
        self._closed = False

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False

    def read(self, n=-1):
        if self._closed:
            self._task.poison('read on closed input')
        if n is None or n < 0:
            n = MAX_CHUNK
        if not isinstance(n, int) or n > MAX_CHUNK:
            self._task.poison(f'input read size exceeds {MAX_CHUNK} bytes')
        return self._fh.read(n)

    def seek(self, offset, whence=os.SEEK_SET):
        if self._closed:
            self._task.poison('seek on closed input')
        if whence != os.SEEK_SET or not isinstance(offset, int) or offset < 0:
            self._task.poison('input seek only supports a non-negative offset from the start')
        return self._fh.seek(offset, whence)

    def tell(self):
        return self._fh.tell()

    def close(self):
        if not self._closed:
            self._closed = True
            self._fh.close()


class _Output:
    """Candidate artifact staged inside the payload directory.

    When a published artifact of the same name exists, the candidate starts as
    a hard link to it: matching-prefix writes cost nothing and the first
    divergent write materializes a whole new file after a budget pre-check.
    """

    def __init__(self, name, temp_path, old_path, task):
        self.name = name
        self.temp_path = Path(temp_path)
        self.task = task
        self.old_path = Path(old_path) if old_path else None
        self._pos = 0
        self._closed = False
        self.sha256 = None
        if self.old_path is not None:
            self.old_size = self.old_path.stat().st_size
            self._shared = True
            if self.old_size:
                os.link(self.old_path, self.temp_path)
            else:
                open(self.temp_path, 'wb').close()
            self._old_fh = open(self.old_path, 'rb')
        else:
            self.old_size = 0
            self._shared = False
            self._old_fh = None
            open(self.temp_path, 'wb').close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False

    def _charge(self, new_size):
        if new_size > MAX_ARTIFACT:
            self.task.poison(f'artifact {self.name} exceeds the 1 MiB per-artifact limit')
        usage = payload_usage(self.task.payload)
        charged = 0 if self._shared else self.temp_path.stat().st_size
        if usage - charged + new_size > self.task.budget:
            self.task.poison(f'writing {self.name} would exceed the store byte budget')

    def write(self, data):
        if self._closed:
            self.task.poison('write on closed output')
        if not isinstance(data, bytes) or len(data) > MAX_CHUNK:
            self.task.poison(f'output writes must be bytes of at most {MAX_CHUNK} bytes')
        if not self._shared:
            new_size = self._pos + len(data)
            self._charge(new_size)
            with open(self.temp_path, 'ab') as fh:
                fh.write(data)
            self._pos = new_size
            return len(data)
        # The candidate still shares the published inode.
        self._old_fh.seek(self._pos)
        if self._pos + len(data) <= self.old_size and self._old_fh.read(len(data)) == data:
            self._pos += len(data)
            return len(data)
        prefix = self._pos
        new_size = prefix + len(data)
        self._charge(new_size)
        self._old_fh.seek(0)
        prefix_bytes = self._old_fh.read(prefix)
        os.unlink(self.temp_path)
        with open(self.temp_path, 'wb') as fh:
            fh.write(prefix_bytes)
            fh.write(data)
        self._shared = False
        self._pos = new_size
        return len(data)

    def close(self):
        if self._closed:
            self.task.poison(f'output {self.name} closed more than once')
        self._closed = True
        if self._shared and self._pos < self.old_size:
            # A true prefix of the old artifact is still different content.
            self._charge(self._pos)
            self._old_fh.seek(0)
            prefix_bytes = self._old_fh.read(self._pos)
            os.unlink(self.temp_path)
            with open(self.temp_path, 'wb') as fh:
                fh.write(prefix_bytes)
            self._shared = False
        if self._old_fh is not None:
            self._old_fh.close()
        # Hash the whole finalized candidate rather than incremental writes,
        # so bytes produced before and after an inode split are both covered.
        self.sha256 = hashlib.sha256(self.temp_path.read_bytes()).hexdigest()
        self.task.record_output(self)

    @property
    def closed(self):
        return self._closed


class _Task:
    """Process-local binding used by ``open_input`` / ``open_output``."""

    def __init__(self, descriptor):
        self.project = Path(descriptor['project'])
        self.script = descriptor['script']
        self.payload = Path(descriptor['payload'])
        self.budget = descriptor['budget']
        self.inputs = dict(descriptor['inputs'])
        self.outputs = dict(descriptor['outputs'])
        self.result_path = Path(descriptor['result'])
        self.marker_path = Path(descriptor['marker'])
        self._opened_outputs = {}
        self._finished_outputs = {}
        self.poisoned = False

    def poison(self, reason):
        self.poisoned = True
        try:
            self.marker_path.write_text(reason)
        except OSError:
            pass
        raise ArtifactError(reason)

    def open_input(self, name):
        if name not in self.inputs:
            self.poison(f'{self.script} did not declare input {name}')
        path = self.inputs[name]
        if not Path(path).is_file():
            self.poison(f'missing input artifact {name} for {self.script}')
        return _Input(path, self)

    def open_output(self, name):
        if name not in self.outputs:
            self.poison(f'{self.script} did not declare output {name}')
        if name in self._opened_outputs:
            self.poison(f'output {name} opened more than once by {self.script}')
        spec = self.outputs[name]
        output = _Output(name, spec['temp'], spec.get('old'), self)
        self._opened_outputs[name] = output
        return output

    def record_output(self, output):
        self._finished_outputs[output.name] = output

    def finalize(self, coverage):
        missing = [name for name in self.outputs
                   if name not in self._finished_outputs
                   or not self._finished_outputs[name].closed]
        if missing:
            self.poisoned = True
            try:
                self.marker_path.write_text(f'outputs not completed: {missing}')
            except OSError:
                pass
        if self.poisoned:
            sys.exit(1)
        results = {}
        for name, output in self._finished_outputs.items():
            st = output.temp_path.stat()
            results[name] = {
                'temp': str(output.temp_path),
                'size': st.st_size,
                'sha256': output.sha256,
            }
        self.result_path.write_text(json.dumps({'coverage': coverage, 'outputs': results}))


_BOUND_TASK = None


def _bind(descriptor_path):
    global _BOUND_TASK
    with open(descriptor_path) as fh:
        _BOUND_TASK = _Task(json.load(fh))
    return _BOUND_TASK


def open_input(name):
    """Open a declared input artifact of the currently running check."""
    if _BOUND_TASK is None:
        raise RuntimeError('open_input is only available inside a check process')
    return _BOUND_TASK.open_input(name)


def open_output(name):
    """Open a declared output artifact of the currently running check."""
    if _BOUND_TASK is None:
        raise RuntimeError('open_output is only available inside a check process')
    return _BOUND_TASK.open_output(name)


class ArtifactChecks:
    def __init__(self, project, store, jobs, *, byte_budget):
        self.project = Path(project).resolve()
        self.store = Path(store).resolve()
        if (not isinstance(byte_budget, int) or isinstance(byte_budget, bool)
                or not 1 <= byte_budget <= MAX_BUDGET):
            raise ValueError(f'byte_budget must be between 1 byte and {MAX_BUDGET} bytes')
        self.budget = byte_budget
        self.jobs, self.producer = _validated_jobs(self.project, jobs)
        self.consumers = {}
        for script, spec in self.jobs.items():
            for name in spec['inputs']:
                self.consumers.setdefault(name, []).append(script)
        fingerprint = hashlib.sha256(json.dumps(
            {'project': str(self.project), 'budget': self.budget, 'jobs': self.jobs},
            sort_keys=True).encode()).hexdigest()
        self.fingerprint = fingerprint
        self.payload = self.store / 'payload'
        self.ca_dir = self.payload / 'ca'
        self.tmp_dir = self.payload / 'tmp'
        self.meta = self.store / 'meta'
        self.manifest_path = self.meta / 'published.json'
        self.lock_path = self.meta / 'run.lock'
        self.payload.mkdir(parents=True, exist_ok=True)
        self.ca_dir.mkdir(parents=True, exist_ok=True)
        self.tmp_dir.mkdir(parents=True, exist_ok=True)
        self.meta.mkdir(parents=True, exist_ok=True)
        if self.manifest_path.is_file():
            manifest = self._load_manifest()
            if manifest.get('fingerprint') != fingerprint:
                raise ValueError('a store may only be reopened with the same job configuration')

    def close(self):
        """Nothing to release: readers never hold batch locks."""

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False

    def _load_manifest(self):
        if not self.manifest_path.is_file():
            return None
        with open(self.manifest_path) as fh:
            return json.load(fh)

    @contextmanager
    def _batch_lock(self):
        handle = open(self.lock_path, 'w')
        try:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                raise RuntimeError('another batch is already running on this store')
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)
            handle.close()

    def read_published(self, name, offset=0, size=MAX_CHUNK):
        """Read a slice of the currently published artifact ``name``."""
        if not isinstance(offset, int) or offset < 0:
            raise ValueError('offset must be a non-negative integer')
        if not isinstance(size, int) or not 0 <= size <= MAX_CHUNK:
            raise ValueError(f'size must be between 0 and {MAX_CHUNK}')
        manifest = self._load_manifest()
        if not manifest or name not in manifest['artifacts']:
            raise KeyError(name)
        entry = manifest['artifacts'][name]
        with open(self.store / entry['path'], 'rb') as fh:
            fh.seek(offset)
            return fh.read(size)

    def _upstream(self, script):
        return {self.producer[name] for name in self.jobs[script]['inputs']}

    def run(self, changed):
        changed = {relative(path) for path in changed}
        with self._batch_lock():
            for stale in self.tmp_dir.iterdir():
                if stale.is_file() or stale.is_symlink():
                    stale.unlink()
            manifest = self._load_manifest()
            coverage = manifest.get('coverage', {}) if manifest else {}
            known = {path for paths in coverage.values() for path in paths}
            full_batch = not manifest or bool(changed - known)
            if full_batch:
                rerun = set(self.jobs)
            else:
                rerun = {script for script in self.jobs
                         if changed.intersection(coverage.get(script, ()))}
            if not rerun:
                return Run((), (), (), False)

            status = {script: 'pending' for script in self.jobs}
            candidates = {}
            selected, failed, blocked = [], [], []
            batch_id = uuid.uuid4().hex
            while True:
                ready = sorted(script for script in self.jobs
                               if status[script] == 'pending'
                               and all(status[up] != 'pending'
                                       for up in self._upstream(script)))
                if not ready:
                    break
                script = ready[0]
                upstream = self._upstream(script)
                if any(status[up] in ('failed', 'blocked') for up in upstream):
                    status[script] = 'blocked'
                    blocked.append(script)
                    continue
                if script not in rerun:
                    status[script] = 'skipped'
                    continue
                ok, result, temp_paths = self._execute(script, manifest, candidates, batch_id)
                selected.append(script)
                if not ok:
                    status[script] = 'failed'
                    failed.append(script)
                    for temp in temp_paths:
                        self._unlink(temp)
                    continue
                status[script] = 'success'
                candidates[script] = result
                for name in self.jobs[script]['outputs']:
                    old = (manifest or {}).get('artifacts', {}).get(name)
                    if old is None or old['sha256'] != result['outputs'][name]['sha256']:
                        for consumer in self.consumers.get(name, []):
                            if status[consumer] == 'pending':
                                rerun.add(consumer)

            if failed or blocked:
                for result in candidates.values():
                    for info in result['outputs'].values():
                        self._unlink(info['temp'])
                return Run(tuple(sorted(selected)), tuple(sorted(failed)),
                           tuple(sorted(blocked)), False)
            self._publish(manifest, candidates, selected)
            return Run(tuple(sorted(selected)), (), (), True)

    @staticmethod
    def _unlink(path):
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass

    def _execute(self, script, manifest, candidates, batch_id):
        artifacts = (manifest or {}).get('artifacts', {})
        inputs_spec, outputs_spec, temp_paths = {}, {}, []
        for name in self.jobs[script]['inputs']:
            producer = self.producer[name]
            if producer in candidates:
                inputs_spec[name] = candidates[producer]['outputs'][name]['temp']
            else:
                inputs_spec[name] = str(self.store / artifacts[name]['path'])
        for name in self.jobs[script]['outputs']:
            temp = self.tmp_dir / f'{batch_id}_{script.replace("/", "_")}_{name}'
            temp_paths.append(str(temp))
            spec = {'temp': str(temp)}
            if name in artifacts:
                spec['old'] = str(self.store / artifacts[name]['path'])
            outputs_spec[name] = spec
        descriptor = self.meta / f'task-{batch_id}.json'
        result_path = self.meta / f'result-{batch_id}.json'
        marker = self.meta / f'fail-{batch_id}.marker'
        descriptor.write_text(json.dumps({
            'project': str(self.project),
            'script': script,
            'payload': str(self.payload),
            'budget': self.budget,
            'inputs': inputs_spec,
            'outputs': outputs_spec,
            'result': str(result_path),
            'marker': str(marker),
        }))
        command = [sys.executable, '-I', '-B',
                   '-X', f'pycache_prefix={self.meta / "pycache"}',
                   str(WORKER), str(self.project), script, str(descriptor)]
        try:
            completed = subprocess.run(command, cwd=self.project,
                                       capture_output=True, timeout=TIMEOUT_SECONDS)
            timed_out = False
        except subprocess.TimeoutExpired:
            completed, timed_out = None, True
        ok = (not timed_out and completed.returncode == 0
              and not marker.is_file() and result_path.is_file())
        result = None
        if ok:
            try:
                result = json.loads(result_path.read_text())
                ok = set(result['outputs']) == set(self.jobs[script]['outputs']) and all(
                    Path(info['temp']).is_file() for info in result['outputs'].values())
            except (ValueError, KeyError, OSError):
                ok = False
        for path in (descriptor, result_path, marker):
            self._unlink(path)
        if not ok:
            return False, None, temp_paths
        return True, result, temp_paths

    def _publish(self, manifest, candidates, selected):
        old_artifacts = dict((manifest or {}).get('artifacts', {}))
        new_artifacts = dict(old_artifacts)
        for result in candidates.values():
            for name, info in result['outputs'].items():
                temp = Path(info['temp'])
                name_dir = self.ca_dir / name
                name_dir.mkdir(parents=True, exist_ok=True)
                target = name_dir / info['sha256']
                if target.is_file():
                    # Same name, identical bytes: keep one charged copy.
                    temp.unlink()
                else:
                    os.replace(temp, target)
                new_artifacts[name] = {
                    'path': str(target.relative_to(self.store)),
                    'size': info['size'],
                    'sha256': info['sha256'],
                }
        new_coverage = dict((manifest or {}).get('coverage', {}))
        for script in selected:
            new_coverage[script] = candidates[script]['coverage']
        staged = self.meta / 'published.staged.json'
        staged.write_text(json.dumps({
            'fingerprint': self.fingerprint,
            'project': str(self.project),
            'coverage': new_coverage,
            'artifacts': new_artifacts,
        }, sort_keys=True))
        os.replace(staged, self.manifest_path)
        # Release stored bytes the new publication no longer names.
        # On POSIX an inode unlinked while a reader has it open stays alive
        # until that reader closes the file.
        referenced_paths = {self.store / info['path']
                            for info in new_artifacts.values()}
        for name_dir in self.ca_dir.iterdir():
            if not name_dir.is_dir():
                continue
            for blob in name_dir.iterdir():
                if blob not in referenced_paths:
                    self._unlink(blob)
            try:
                name_dir.rmdir()
            except OSError:
                pass
