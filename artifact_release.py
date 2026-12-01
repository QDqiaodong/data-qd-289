"""Retryable, idempotent delivery of one approved ``ArtifactChecks`` release.

A CI gate publishes a whole set of named artifacts atomically.  The
:class:`ReleaseSender` binds the most recent successful CI publication at
``begin`` time and copies every artifact's bytes into its private
``work/payload`` directory, so the bound delivery stays available even when the
CI store later publishes and garbage-collects newer generations.  Each
:class:`ReleaseTarget` validates a complete delivery (sizes and SHA-256),
switches its active deployment exactly once, and keeps a receipt per activated
release id.

The transport between sender and target is any object exposing
``install(release_id, expected_active, manifest, blocks)``; the built-in
:class:`ReleaseTarget` is that object for a local directory.  A failed link
(``OSError``) or rejected content (``ValueError``) leaves the pending delivery
and its bytes in place for a from-scratch retry; terminal target statuses
(``activated`` / ``already_activated`` / ``conflict``) end the pending delivery
and reclaim the sender's copies.

Only the standard library and :mod:`artifact_checks` constants are used.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import shutil
import uuid
from collections.abc import Mapping
from contextlib import contextmanager
from pathlib import Path

try:  # Same directory as artifact_checks in the supported checkout layout.
    from artifact_checks import MAX_ARTIFACT, MAX_CHUNK, NAME_RE
except ImportError:  # pragma: no cover - unusual import path bootstrap
    import sys

    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from artifact_checks import MAX_ARTIFACT, MAX_CHUNK, NAME_RE

MIN_RELEASE_LIMIT = 1
MAX_RELEASE_LIMIT = 4 * 1024 * 1024
MAX_RELEASE_ARTIFACTS = 4
STATE_VERSION = 1
STATE_KIND = 'artifact-release-sender'
STATE_NAME = 'release-state.json'
SHA256_RE = re.compile(r'^[0-9a-f]{64}$')

IDLE = 'idle'
ACTIVATED = 'activated'
ALREADY_ACTIVATED = 'already_activated'
CONFLICT = 'conflict'
TERMINAL_STATUSES = frozenset({ACTIVATED, ALREADY_ACTIVATED, CONFLICT})

__all__ = [
    'ReleaseSender',
    'ReleaseTarget',
    'IDLE',
    'ACTIVATED',
    'ALREADY_ACTIVATED',
    'CONFLICT',
    'MIN_RELEASE_LIMIT',
    'MAX_RELEASE_LIMIT',
    'MAX_RELEASE_ARTIFACTS',
]


def _check_release_limit(value):
    if (isinstance(value, bool) or not isinstance(value, int)
            or not MIN_RELEASE_LIMIT <= value <= MAX_RELEASE_LIMIT):
        raise ValueError(
            'release_limit must be an integer between 1 byte and 4 MiB '
            f'({MAX_RELEASE_LIMIT} bytes)')
    return value


def _check_id(value, label):
    # Release ids use the same 1-32 character ASCII alphabet as artifact names.
    if not isinstance(value, str) or NAME_RE.fullmatch(value) is None:
        raise ValueError(
            f'invalid {label}: {value!r}; expected 1-32 ASCII letters, '
            'digits, underscores or hyphens')
    return value


def _normalize_manifest(manifest, release_limit):
    """Validate a delivery manifest and return ``{name: (size, sha256)}``.

    The manifest maps every artifact name to its full-byte size and lowercase
    64-hex SHA-256.  At most four artifacts may be listed, each no larger than
    the CI per-artifact limit (1 MiB), and the summed sizes must not exceed
    ``release_limit``.
    """
    if not isinstance(manifest, Mapping):
        raise ValueError('manifest must be a mapping of artifact name to (size, sha256)')
    if len(manifest) > MAX_RELEASE_ARTIFACTS:
        raise ValueError(f'at most {MAX_RELEASE_ARTIFACTS} release artifacts are supported')
    normalized = {}
    total = 0
    for name, entry in manifest.items():
        _check_id(name, 'artifact name')
        if isinstance(entry, (tuple, list)) and len(entry) == 2:
            size, sha = entry
        else:
            raise ValueError(f'manifest entry for artifact {name!r} must be (size, sha256)')
        if isinstance(size, bool) or not isinstance(size, int) or not 0 <= size <= MAX_ARTIFACT:
            raise ValueError(
                f'artifact {name!r} size must be an integer between 0 and {MAX_ARTIFACT}')
        if not isinstance(sha, str) or SHA256_RE.fullmatch(sha) is None:
            raise ValueError(
                f'artifact {name!r} sha256 must be 64 lowercase hexadecimal digits')
        total += size
        if total > release_limit:
            raise ValueError(
                f'release total size {total} exceeds release_limit {release_limit}')
        normalized[name] = (size, sha)
    return normalized


def _atomic_write_json(path, record):
    path = Path(path)
    tmp = path.with_name(
        f'.{path.name}.tmp-{os.getpid()}-{uuid.uuid4().hex[:12]}')
    try:
        with open(tmp, 'w', encoding='utf-8') as handle:
            json.dump(record, handle, sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


class ReleaseSender:
    """Binds one approved CI publication and retries its delivery.

    A ``work`` directory is private to this sender, bound to one
    :class:`~artifact_checks.ArtifactChecks` gate/store configuration, and holds
    at most one pending delivery.  All artifact bytes owned by the sender live
    under ``work/payload/``; everything else in ``work`` is metadata.
    """

    def __init__(self, gate, work, *, release_limit):
        self.gate = gate
        self.work = Path(work).resolve()
        self.payload = self.work / 'payload'
        self.state_path = self.work / STATE_NAME
        self.release_limit = _check_release_limit(release_limit)
        self.work.mkdir(parents=True, exist_ok=True)
        self.payload.mkdir(parents=True, exist_ok=True)
        self._state = self._load_state()
        raw_pending = self._state.get('pending')
        self._pending = None if raw_pending is None else self._decode_pending(raw_pending)

    @property
    def pending_id(self):
        """The release id currently waiting for delivery, or ``None``."""
        return None if self._pending is None else self._pending['release_id']

    def _load_state(self):
        if not self.state_path.is_file():
            return {
                'version': STATE_VERSION,
                'kind': STATE_KIND,
                'gate_fingerprint': self.gate.fingerprint,
                'store': str(self.gate.store),
                'release_limit': self.release_limit,
                'pending': None,
            }
        with open(self.state_path, encoding='utf-8') as handle:
            state = json.load(handle)
        if state.get('kind') != STATE_KIND or state.get('version') != STATE_VERSION:
            raise ValueError(f'unrecognized release sender state: {self.state_path}')
        if state.get('release_limit') != self.release_limit:
            raise ValueError('release_limit disagrees with the persisted sender state')
        if (state.get('gate_fingerprint') != getattr(self.gate, 'fingerprint', None)
                or state.get('store') != str(getattr(self.gate, 'store', None))):
            raise ValueError('this work directory is bound to a different CI gate/store')
        return state

    def _decode_pending(self, raw):
        rid = _check_id(raw.get('release_id'), 'pending release_id')
        expected = raw.get('expected_active')
        expected = None if expected is None else _check_id(expected, 'pending expected_active')
        directory = raw.get('dir')
        if not isinstance(directory, str) or not directory:
            raise ValueError('persisted pending delivery is missing its payload directory')
        manifest = _normalize_manifest(raw.get('manifest'), self.release_limit)
        return {
            'release_id': rid,
            'expected_active': expected,
            'dir': directory,
            'manifest': manifest,
        }

    def begin(self, release_id, expected_active):
        """Bind the newest successful CI publication as one delivery.

        The full publication set is copied (and size/hash verified) into
        ``work/payload`` before this returns.  Repeating the identical request
        while the delivery is still pending returns without rebinding; a
        different id or predecessor while a delivery is pending raises
        ``ValueError``.  A store with no successful publication raises
        ``KeyError``.  This method never touches the target.
        """
        rid = _check_id(release_id, 'release_id')
        expected = (None if expected_active is None
                    else _check_id(expected_active, 'expected_active'))
        if self._pending is not None:
            if (rid == self._pending['release_id']
                    and expected == self._pending['expected_active']):
                return None
            raise ValueError(
                f'work already has pending release {self._pending["release_id"]!r}; '
                'another release id or predecessor cannot replace it')

        published = self.gate._load_manifest()
        if not published:
            raise KeyError('no successful CI publication is available to bind')
        artifacts = published.get('artifacts')
        if not isinstance(artifacts, dict):
            raise ValueError('latest CI publication has no artifact map')

        raw_manifest = {}
        for name, info in artifacts.items():
            if not isinstance(info, dict):
                raise ValueError(f'published artifact {name!r} has invalid metadata')
            raw_manifest[name] = (info.get('size'), info.get('sha256'))
        bound = _normalize_manifest(raw_manifest, self.release_limit)

        delivery_dir = self.payload / f'delivery-{uuid.uuid4().hex}'
        delivery_dir.mkdir(parents=True)
        try:
            for name, (size, sha) in bound.items():
                source = self.gate.store / artifacts[name]['path']
                self._copy_verified(source, delivery_dir / name, size, sha)
        except BaseException:
            shutil.rmtree(delivery_dir, ignore_errors=True)
            raise

        pending_record = {
            'release_id': rid,
            'expected_active': expected,
            'dir': delivery_dir.relative_to(self.work).as_posix(),
            'manifest': {name: [size, sha] for name, (size, sha) in bound.items()},
        }
        state = dict(self._state)
        state['pending'] = pending_record
        _atomic_write_json(self.state_path, state)
        self._state = state
        self._pending = {
            'release_id': rid,
            'expected_active': expected,
            'dir': pending_record['dir'],
            'manifest': bound,
        }
        return None

    @staticmethod
    def _copy_verified(source, destination, size, sha):
        """Copy one CI blob in <=64 KiB chunks and verify full bytes."""
        source = Path(source)
        temp = destination.with_name(
            f'.{destination.name}.copy-{os.getpid()}-{uuid.uuid4().hex[:8]}')
        digest = hashlib.sha256()
        total = 0
        try:
            with open(source, 'rb') as src, open(temp, 'wb') as dst:
                while True:
                    chunk = src.read(MAX_CHUNK)
                    if not chunk:
                        break
                    digest.update(chunk)
                    total += len(chunk)
                    dst.write(chunk)
            if total != size or digest.hexdigest() != sha:
                raise ValueError(
                    f'bound artifact {destination.name!r} failed size/hash verification')
            os.replace(temp, destination)
        except BaseException:
            try:
                os.unlink(temp)
            except OSError:
                pass
            raise

    def _iter_blocks(self, pending):
        """Yield ``(name, bytes)`` blocks of at most 64 KiB from work copies."""
        base = self.work / pending['dir']
        for name in pending['manifest']:
            path = base / name
            with open(path, 'rb') as handle:
                while True:
                    chunk = handle.read(MAX_CHUNK)
                    if not chunk:
                        break
                    yield name, chunk

    def advance(self, target):
        """Attempt to deliver the pending release to ``target``.

        Returns ``idle`` when nothing is pending, otherwise the target's
        ``activated`` / ``already_activated`` / ``conflict`` status.  ``OSError``
        from the transport and ``ValueError`` from content validation propagate
        with the pending delivery preserved for a later retry.  Any terminal
        status ends the delivery and deletes this sender's copied bytes.
        """
        if self._pending is None:
            return IDLE
        pending = self._pending
        blocks = self._iter_blocks(pending)
        manifest = {name: entry for name, entry in pending['manifest'].items()}
        status = target.install(
            pending['release_id'], pending['expected_active'], manifest, blocks)
        if status in TERMINAL_STATUSES:
            self._finish_pending()
        return status

    def _finish_pending(self):
        pending = self._pending
        delivery_dir = self.work / pending['dir']
        # Only bytes copied into this work directory are reclaimed; the CI
        # store's blobs are owned by ArtifactChecks and are never touched.
        shutil.rmtree(delivery_dir, ignore_errors=True)
        state = dict(self._state)
        state['pending'] = None
        _atomic_write_json(self.state_path, state)
        self._state = state
        self._pending = None


class ReleaseTarget:
    """Persistent target side of a release delivery.

    Layout under ``root`` (all private to the target):

    * ``active.json`` — atomic pointer to the current activation record;
    * ``receipts/<release_id>.json`` — durable receipt per activated id
      (callers stay within sixteen successful ids);
    * ``blobs/<sha256>`` — verified artifact bytes content-addressed by hash;
    * ``staging/`` — per-attempt candidate bytes, discarded on any failure;
    * ``writer.lock`` — serializes writers while readers stay lock-free.
    """

    def __init__(self, root, *, release_limit):
        self.root = Path(root).resolve()
        self.release_limit = _check_release_limit(release_limit)
        self.receipts_dir = self.root / 'receipts'
        self.blobs_dir = self.root / 'blobs'
        self.staging_dir = self.root / 'staging'
        self.active_path = self.root / 'active.json'
        self.lock_path = self.root / 'writer.lock'
        for directory in (self.receipts_dir, self.blobs_dir, self.staging_dir):
            directory.mkdir(parents=True, exist_ok=True)

    @contextmanager
    def _writer_lock(self):
        handle = open(self.lock_path, 'w')
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            yield
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            handle.close()

    def _read_active_record(self):
        if not self.active_path.is_file():
            return None
        with open(self.active_path, encoding='utf-8') as handle:
            return json.load(handle)

    def active(self):
        """Return the current active release id, or ``None`` on an empty target."""
        record = self._read_active_record()
        return None if record is None else record.get('release_id')

    def read_active(self, name, offset=0, size=MAX_CHUNK):
        """Read a slice of the active artifact, mirroring ``read_published``.

        ``offset`` is a non-negative integer and ``size`` is ``0..64 KiB``;
        an unknown artifact (or any read on an empty target) raises
        ``KeyError(name)``.
        """
        if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
            raise ValueError('offset must be a non-negative integer')
        if (isinstance(size, bool) or not isinstance(size, int)
                or not 0 <= size <= MAX_CHUNK):
            raise ValueError(f'size must be between 0 and {MAX_CHUNK}')
        record = self._read_active_record()
        if record is None or name not in record.get('manifest', {}):
            raise KeyError(name)
        _size, sha = record['manifest'][name]
        with open(self.blobs_dir / sha, 'rb') as handle:
            handle.seek(offset)
            return handle.read(size)

    def _receipt_path(self, release_id):
        return self.receipts_dir / f'{release_id}.json'

    def _read_receipt(self, release_id):
        path = self._receipt_path(release_id)
        if not path.is_file():
            return None
        with open(path, encoding='utf-8') as handle:
            return json.load(handle)

    def install(self, release_id, expected_active, manifest, blocks):
        """Validate and activate one complete delivery.

        Returns ``activated``, ``already_activated`` or ``conflict``.  Protocol
        and content violations raise ``ValueError``; exceptions raised while
        iterating ``blocks`` (including ``OSError`` from a transport) propagate
        unchanged after the candidate bytes are discarded.
        """
        rid = _check_id(release_id, 'release_id')
        expected = (None if expected_active is None
                    else _check_id(expected_active, 'expected_active'))
        bound = _normalize_manifest(manifest, self.release_limit)

        with self._writer_lock():
            receipt = self._read_receipt(rid)
            if receipt is not None:
                stored = _normalize_manifest(receipt.get('manifest'), self.release_limit)
                if (receipt.get('expected_active') != expected or stored != bound):
                    raise ValueError(
                        f'release {rid!r} was already activated with a different '
                        'predecessor or manifest')
                # Idempotent replay after a lost acknowledgement: never touch
                # the block stream and never move the current deployment.
                return ALREADY_ACTIVATED

            active_record = self._read_active_record()
            current_id = None if active_record is None else active_record.get('release_id')
            if current_id != expected:
                # Stale predecessor: the block stream is never iterated.
                return CONFLICT

            return self._receive(rid, expected, bound, blocks)

    def _receive(self, rid, expected, bound, blocks):
        staging = self.staging_dir / f'{rid}-{uuid.uuid4().hex}'
        staging.mkdir(parents=True)
        handles = {}
        try:
            for name in bound:
                # Declared up front so zero-byte artifacts have a candidate file.
                (staging / name).touch()

            totals = {name: 0 for name in bound}
            hashers = {name: hashlib.sha256() for name in bound}

            for item in blocks:
                if not isinstance(item, (tuple, list)) or len(item) != 2:
                    raise ValueError('each block must be a (name, bytes) pair')
                name, chunk = item
                if not isinstance(name, str) or name not in bound:
                    raise ValueError(f'block references undeclared artifact {name!r}')
                if not isinstance(chunk, (bytes, bytearray, memoryview)):
                    raise ValueError(f'block for artifact {name!r} must be bytes')
                if not 1 <= len(chunk) <= MAX_CHUNK:
                    raise ValueError(
                        f'block for artifact {name!r} must be 1..{MAX_CHUNK} bytes')
                declared_size = bound[name][0]
                if totals[name] + len(chunk) > declared_size:
                    raise ValueError(f'too many bytes for artifact {name!r}')
                handle = handles.get(name)
                if handle is None:
                    handle = open(staging / name, 'wb')
                    handles[name] = handle
                hashers[name].update(chunk)
                handle.write(chunk)
                totals[name] += len(chunk)

            for handle in handles.values():
                handle.close()
            handles.clear()

            for name, (size, sha) in bound.items():
                if totals[name] != size or hashers[name].hexdigest() != sha:
                    raise ValueError(
                        f'artifact {name!r} does not match its manifest size/hash')

            # All bytes verified: promote candidates to content-addressed blobs
            # before publishing the pointer that makes the deployment visible.
            for name, (_size, sha) in bound.items():
                staged = staging / name
                blob = self.blobs_dir / sha
                if blob.exists():
                    staged.unlink()
                else:
                    os.replace(staged, blob)

            record = {
                'release_id': rid,
                'expected_active': expected,
                'manifest': {name: [size, sha] for name, (size, sha) in bound.items()},
            }
            # Receipt and active pointer are each atomically replaced; the
            # single active-pointer switch is what readers observe.
            _atomic_write_json(self._receipt_path(rid), record)
            _atomic_write_json(self.active_path, record)
            return ACTIVATED
        finally:
            for handle in handles.values():
                try:
                    handle.close()
                except OSError:
                    pass
            shutil.rmtree(staging, ignore_errors=True)
