"""Reproduce a failing check with a minimal-practical set of change groups.

A :class:`Reproducer` overlays caller-supplied change groups on a stable,
passing baseline and reruns one trusted check script in a fresh Python
process per attempt, classifying each outcome.  :meth:`Reproducer.reduce`
then searches for a group set that still replays the exact failure
signature observed with every group applied.

The baseline is only ever read.  Every candidate is materialized inside the
caller-provided scratch directory, which is empty again once each public
call returns, and the bytes charged against ``workspace_limit`` while a
candidate is prepared never exceed it.
"""
import json
import os
import re
import shutil
import stat
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

WORKER = Path(__file__).with_name('repro_worker.py').resolve()

ID_RE = re.compile(r'^[A-Za-z0-9_-]{1,32}$')
MAX_GROUPS = 24
MAX_FILE_CHANGES = 128
MAX_CONTENT_BYTES = 256 * 1024
MAX_BASELINE_FILES = 1024
MAX_BASELINE_BYTES = 32 * 1024 * 1024
MAX_PATH_BYTES = 240
MAX_WORKSPACE_BYTES = 40 * 1024 * 1024
MAX_PROBES = 128
TIMEOUT_SECONDS = 5
_SCRATCH_ENTRIES = ('candidate', 'result.json', 'pycache')


@dataclass(frozen=True)
class Probe:
    """Outcome of one actual check run.

    ``kind`` is one of ``pass``, ``exception``, ``exit``, ``timeout``, or
    ``worker_error``.  ``signature`` is ``(qualname, relative_path,
    co_name)`` of the actual exception for ``exception`` and ``None`` for
    every other kind.
    """
    kind: str
    signature: tuple


@dataclass(frozen=True)
class Reduction:
    """Result of :meth:`Reproducer.reduce`.

    ``status`` is ``minimal``, ``budget_exhausted``, or ``unreproducible``;
    ``groups`` is the lexicographically sorted tuple of group ids to hand
    back (empty for ``unreproducible``); ``signature`` is the full-set
    fingerprint (``None`` for ``unreproducible``); ``probes`` counts the
    check processes actually started, empty and full sets included.
    """
    status: str
    groups: tuple
    signature: tuple
    probes: int


def relative(name):
    path = PurePosixPath(name)
    if path.is_absolute() or '..' in path.parts or not path.parts or path.as_posix() != name:
        raise ValueError(f'expected normalized project-relative path: {name}')
    return name


def _workspace_usage(directory):
    """Sum ``st_size`` of regular files under ``directory``, deduped by inode."""
    seen = set()
    total = 0
    for dirpath, _dirnames, filenames in os.walk(directory):
        for filename in filenames:
            path = os.path.join(dirpath, filename)
            info = os.lstat(path)
            if not stat.S_ISREG(info.st_mode):
                continue
            key = (info.st_dev, info.st_ino)
            if key in seen:
                continue
            seen.add(key)
            total += info.st_size
    return total


def _parse_outcome(result_path):
    try:
        data = json.loads(result_path.read_text())
    except (OSError, ValueError):
        return Probe('worker_error', None)
    if not isinstance(data, dict):
        return Probe('worker_error', None)
    kind = data.get('kind')
    signature = data.get('signature')
    if kind == 'exception':
        if (isinstance(signature, list) and len(signature) == 3
                and all(isinstance(part, str) for part in signature)):
            return Probe('exception', tuple(signature))
        return Probe('worker_error', None)
    if kind in ('pass', 'exit', 'worker_error') and signature is None:
        return Probe(kind, None)
    return Probe('worker_error', None)


class _BudgetExhausted(Exception):
    """Internal control flow: the probe budget ran out mid-reduction."""


class Reproducer:
    """Replay and reduce a failing check over grouped changes.

    ``base`` is the stable, passing checkout and is never modified.
    ``scratch`` is an empty directory reserved for this instance alone; it
    is empty again when every public call returns.  ``check`` is the
    normalized project-relative path of the check script inside ``base``.
    ``groups`` maps group ids to ``{"requires": [...], "files": {...}}``
    where ``files`` maps normalized project-relative paths to full
    replacement bytes, or ``None`` to delete a baseline file.
    """

    def __init__(self, base, scratch, check, groups, *, workspace_limit):
        if isinstance(workspace_limit, bool) or not isinstance(workspace_limit, int):
            raise ValueError('workspace_limit must be an integer')
        if not 1 <= workspace_limit <= MAX_WORKSPACE_BYTES:
            raise ValueError(
                f'workspace_limit must be between 1 and {MAX_WORKSPACE_BYTES} bytes')
        if not isinstance(check, str):
            raise ValueError('check must be a normalized project-relative path string')
        relative(check)
        if len(check.encode('utf-8')) > MAX_PATH_BYTES:
            raise ValueError(f'check path exceeds {MAX_PATH_BYTES} bytes')
        if not isinstance(base, (str, os.PathLike)):
            raise ValueError('base must be a directory path')
        if not isinstance(scratch, (str, os.PathLike)):
            raise ValueError('scratch must be a directory path')
        self.base = Path(base).resolve()
        self.scratch = Path(scratch).resolve()
        if not self.base.is_dir():
            raise ValueError('base must be an existing directory')
        if not self.scratch.is_dir():
            raise ValueError('scratch must be an existing empty directory')
        if (self.base == self.scratch
                or self.base.is_relative_to(self.scratch)
                or self.scratch.is_relative_to(self.base)):
            raise ValueError('base and scratch must not contain one another')
        if any(self.scratch.iterdir()):
            raise ValueError('scratch must start empty')
        self.check = check
        self.workspace_limit = workspace_limit
        self._baseline = self._scan_baseline()
        if check not in self._baseline:
            raise ValueError(f'check script does not exist in the baseline: {check}')
        self._groups = self._validated_groups(groups)
        self._dependents = {gid: set() for gid in self._groups}
        for gid, spec in self._groups.items():
            for required in spec['requires']:
                self._dependents[required].add(gid)

    # ---------------------------------------------------------- validation

    def _scan_baseline(self):
        files = {}
        total = 0
        for dirpath, dirnames, filenames in os.walk(self.base):
            dirnames.sort()
            for name in sorted(filenames):
                path = os.path.join(dirpath, name)
                info = os.lstat(path)
                if not stat.S_ISREG(info.st_mode):
                    raise ValueError(
                        'baseline may only contain directories and regular files')
                rel = Path(os.path.relpath(path, self.base)).as_posix()
                if len(rel.encode('utf-8')) > MAX_PATH_BYTES:
                    raise ValueError(f'baseline path exceeds {MAX_PATH_BYTES} bytes: {rel}')
                files[rel] = info.st_size
                total += info.st_size
                if len(files) > MAX_BASELINE_FILES:
                    raise ValueError(
                        f'baseline holds more than {MAX_BASELINE_FILES} regular files')
                if total > MAX_BASELINE_BYTES:
                    raise ValueError(f'baseline exceeds {MAX_BASELINE_BYTES} bytes')
        return files

    def _validated_groups(self, groups):
        if not isinstance(groups, dict) or not 1 <= len(groups) <= MAX_GROUPS:
            raise ValueError(f'groups must map between 1 and {MAX_GROUPS} group ids')
        normalized = {}
        owner = {}
        changes = 0
        for gid, spec in groups.items():
            if not isinstance(gid, str) or not ID_RE.fullmatch(gid):
                raise ValueError(f'invalid group id: {gid!r}')
            if not isinstance(spec, dict) or set(spec) != {'requires', 'files'}:
                raise ValueError(f'group {gid} needs exactly requires and files')
            requires = spec['requires']
            if not isinstance(requires, (list, tuple)):
                raise ValueError(f'group {gid} requires must be a list of group ids')
            if any(not isinstance(required, str) for required in requires):
                raise ValueError(f'group {gid} requires must be group id strings')
            if len(set(requires)) != len(requires):
                raise ValueError(f'group {gid} repeats a dependency')
            files = spec['files']
            if not isinstance(files, dict):
                raise ValueError(f'group {gid} files must be a mapping')
            fmap = {}
            for path, content in files.items():
                if not isinstance(path, str):
                    raise ValueError(f'group {gid} has a non-string path')
                relative(path)
                if len(path.encode('utf-8')) > MAX_PATH_BYTES:
                    raise ValueError(f'path exceeds {MAX_PATH_BYTES} bytes: {path}')
                if path == self.check:
                    raise ValueError(f'group {gid} may not modify the check script')
                if path in owner:
                    raise ValueError(
                        f'path {path} is claimed by both {owner[path]} and {gid}')
                owner[path] = gid
                if content is None:
                    if path not in self._baseline:
                        raise ValueError(
                            f'group {gid} deletes {path}, which is not in the baseline')
                    fmap[path] = None
                elif isinstance(content, bytes):
                    if len(content) > MAX_CONTENT_BYTES:
                        raise ValueError(
                            f'replacement for {path} exceeds {MAX_CONTENT_BYTES} bytes')
                    fmap[path] = content
                else:
                    raise ValueError(f'group {gid} must map {path} to bytes or None')
            changes += len(fmap)
            if changes > MAX_FILE_CHANGES:
                raise ValueError(f'more than {MAX_FILE_CHANGES} file changes')
            normalized[gid] = {'requires': tuple(requires), 'files': fmap}
        for gid, spec in normalized.items():
            for required in spec['requires']:
                if required not in normalized:
                    raise ValueError(f'group {gid} requires unknown group {required}')
        self._assert_acyclic(normalized)
        self._assert_no_file_directory_conflict(set(owner))
        return normalized

    @staticmethod
    def _assert_acyclic(groups):
        color = {}

        def visit(gid):
            color[gid] = 1
            for required in groups[gid]['requires']:
                if color.get(required) == 1:
                    raise ValueError(f'dependency cycle through {gid} -> {required}')
                if color.get(required) != 2:
                    visit(required)
            color[gid] = 2

        for gid in groups:
            if color.get(gid, 0) == 0:
                visit(gid)

    def _assert_no_file_directory_conflict(self, added):
        paths = set(self._baseline) | added
        for path in paths:
            parts = path.split('/')
            for cut in range(1, len(parts)):
                ancestor = '/'.join(parts[:cut])
                if ancestor in paths:
                    raise ValueError(f'path {ancestor} is both a file and a directory')

    # ------------------------------------------------------------- probing

    def probe(self, group_ids):
        """Run the check once against ``base`` overlaid with ``group_ids``.

        The set must not repeat ids, must only name known groups, and must
        include every transitive prerequisite of the selected groups;
        violations raise ``ValueError`` before anything is started.
        """
        if isinstance(group_ids, (str, bytes)):
            raise ValueError('group_ids must be an iterable of group id strings')
        try:
            selected = list(group_ids)
        except TypeError:
            raise ValueError('group_ids must be an iterable of group id strings') from None
        if any(not isinstance(gid, str) for gid in selected):
            raise ValueError('group ids must be strings')
        if len(set(selected)) != len(selected):
            raise ValueError('duplicate group id')
        unknown = sorted(set(selected) - set(self._groups))
        if unknown:
            raise ValueError(f'unknown group ids: {unknown}')
        selected = frozenset(selected)
        missing = sorted(self._requires_closure(selected) - selected)
        if missing:
            raise ValueError(f'missing prerequisite groups: {missing}')
        return self._observe(selected)

    def _requires_closure(self, selected):
        closure = set()
        stack = list(selected)
        while stack:
            gid = stack.pop()
            if gid not in closure:
                closure.add(gid)
                stack.extend(self._groups[gid]['requires'])
        return closure

    def _removal_closure(self, gid):
        """``gid`` plus every group that directly or transitively requires it."""
        closure = set()
        stack = [gid]
        while stack:
            current = stack.pop()
            if current not in closure:
                closure.add(current)
                stack.extend(self._dependents[current])
        return closure

    def _manifest(self, selected):
        """Final file listing for a group set: path -> bytes, or None for a
        baseline file to copy.  Depends only on the set, never on ordering."""
        manifest = dict.fromkeys(self._baseline)
        for gid in selected:
            for path, content in self._groups[gid]['files'].items():
                if content is None:
                    del manifest[path]
                else:
                    manifest[path] = content
        return manifest

    def _reset_scratch(self):
        for name in _SCRATCH_ENTRIES:
            path = self.scratch / name
            if path.is_symlink() or path.is_file():
                path.unlink()
            elif path.is_dir():
                shutil.rmtree(path)

    def _observe(self, selected):
        self._reset_scratch()
        try:
            candidate = self.scratch / 'candidate'
            for rel, content in sorted(self._manifest(selected).items()):
                destination = candidate / rel
                destination.parent.mkdir(parents=True, exist_ok=True)
                if content is None:
                    shutil.copyfile(self.base / rel, destination)
                else:
                    destination.write_bytes(content)
            if _workspace_usage(self.scratch) > self.workspace_limit:
                raise ValueError('candidate inputs exceed workspace_limit')
            result_path = self.scratch / 'result.json'
            command = [sys.executable, '-I', '-B',
                       '-X', f'pycache_prefix={self.scratch / "pycache"}',
                       str(WORKER), str(candidate), self.check, str(result_path)]
            try:
                completed = subprocess.run(command, cwd=candidate, capture_output=True,
                                           timeout=TIMEOUT_SECONDS)
            except subprocess.TimeoutExpired:
                return Probe('timeout', None)
            if completed.returncode != 0:
                return Probe('worker_error', None)
            return _parse_outcome(result_path)
        finally:
            self._reset_scratch()

    # ------------------------------------------------------------ reducing

    def reduce(self, *, max_probes=64):
        """Shrink the full group set while the full failure still replays.

        The empty set must pass and the full set must raise a signed
        exception, otherwise the result is ``unreproducible``.  The
        delivered ``minimal`` set replays the full fingerprint and no
        single group (with its dependents) can be dropped from it without
        losing that fingerprint.  If the probe budget runs out before that
        is proven, ``budget_exhausted`` still delivers a set measured this
        call to replay the full fingerprint.
        """
        if isinstance(max_probes, bool) or not isinstance(max_probes, int):
            raise ValueError('max_probes must be an integer')
        if not 2 <= max_probes <= MAX_PROBES:
            raise ValueError(f'max_probes must be between 2 and {MAX_PROBES}')
        cache = {}
        started = 0

        def observe(selected):
            nonlocal started
            if selected in cache:
                return cache[selected]
            if started >= max_probes:
                raise _BudgetExhausted
            outcome = self._observe(selected)
            started += 1
            cache[selected] = outcome
            return outcome

        if observe(frozenset()).kind != 'pass':
            return Reduction('unreproducible', (), None, started)
        full = observe(frozenset(self._groups))
        if full.kind != 'exception':
            return Reduction('unreproducible', (), None, started)
        target = full.signature

        def reproduces(outcome):
            return outcome.kind == 'exception' and outcome.signature == target

        current = frozenset(self._groups)
        try:
            while True:
                changed = False
                for gid in sorted(current):
                    if gid not in current:
                        continue
                    remainder = current - self._removal_closure(gid)
                    if reproduces(observe(remainder)):
                        current = remainder
                        changed = True
                if not changed:
                    break
        except _BudgetExhausted:
            return Reduction('budget_exhausted', tuple(sorted(current)), target, started)
        return Reduction('minimal', tuple(sorted(current)), target, started)
