"""Tests for the retryable ``artifact_release`` delivery layer.

The module-level ``run_phase_a`` / ``run_phase_b`` helpers double as the
two-stage acceptance scenario from the task: phase A runs inside the unittest
process (interrupted transfer with concurrent CI publications and byte
accounting), then a fresh Python process executes phase B against the same
persistent directories (reopen, corrupt bytes, lost acknowledgement,
hotfix, idempotent replay and stale-predecessor conflict).

Running this file directly with ``--child <config.json>`` executes phase B in
the spawned process; without arguments it runs the unittest suite.
"""
from __future__ import annotations

import hashlib
import json
import subprocess
import sys
import threading
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

# The subprocess child runs this file with ``python -I`` (which drops the
# script directory from sys.path), so make the sibling modules importable
# before importing them.
PROJECT_DIR = Path(__file__).resolve().parent
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))

from artifact_checks import ArtifactChecks, payload_usage  # noqa: E402
from artifact_release import (  # noqa: E402
    ACTIVATED,
    ALREADY_ACTIVATED,
    CONFLICT,
    IDLE,
    MAX_RELEASE_LIMIT,
    MIN_RELEASE_LIMIT,
    ReleaseSender,
    ReleaseTarget,
)

RELEASE_LIMIT = 2 * 1024 * 1024      # 2 MiB: two 1 MiB artifacts fill it exactly
HALF = RELEASE_LIMIT // 2            # each CI artifact is exactly 1 MiB

JOBS = {
    'checks/gen.py': {'inputs': [], 'outputs': ['bundle', 'schema']},
}

GEN_FILLS = {
    'base': {'bundle': 0x11, 'schema': 0x22},
    'rel': {'bundle': 0x33, 'schema': 0x44},
    'n1': {'bundle': 0x55, 'schema': 0x66},
    'n2': {'bundle': 0x77, 'schema': 0x88},
}
HOTFIX_BUNDLE = b'hotfix-bundle-' + bytes([0x48]) * 1000
HOTFIX_SCHEMA = b'hotfix-schema-' + bytes([0x53]) * 500


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------

def sha256(data):
    return hashlib.sha256(data).hexdigest()


def manifest_of(artifacts):
    return {name: (len(data), sha256(data)) for name, data in artifacts.items()}


def chunked_blocks(artifacts, chunk_size=65536):
    """Return a blocks iterator sending each artifact name in order."""
    def generate():
        for name, data in artifacts.items():
            for offset in range(0, len(data), chunk_size):
                yield name, data[offset:offset + chunk_size]
    return generate()


def read_all(source, name):
    """Read a whole artifact through either a gate or a release target."""
    read = getattr(source, 'read_active', None) or source.read_published
    parts = []
    offset = 0
    while True:
        chunk = read(name, offset, 65536)
        if not chunk:
            break
        parts.append(chunk)
        offset += len(chunk)
    return b''.join(parts)


def gen_bytes(generation, name):
    return bytes([GEN_FILLS[generation][name]]) * HALF


def write_acceptance_project(root):
    """Write the one-generator CI project used by the acceptance scenario."""
    checks = root / 'checks'
    checks.mkdir(parents=True, exist_ok=True)
    fills_literal = repr(GEN_FILLS)
    (checks / 'gen.py').write_text(
        'import time\n'
        'from pathlib import Path\n'
        'import artifact_checks\n'
        '\n'
        f'ROOT = Path(__file__).resolve().parents[1]\n'
        f'FILLS = {fills_literal}\n'
        f'HALF = {HALF}\n'
        '\n'
        'gid = (ROOT / "gen_id.txt").read_text().strip()\n'
        '\n'
        'def emit(name, fill):\n'
        '    data = bytes([fill]) * HALF\n'
        '    with artifact_checks.open_output(name) as out:\n'
        '        for i in range(0, len(data), 65536):\n'
        '            out.write(data[i:i + 65536])\n'
        '\n'
        'emit("bundle", FILLS[gid]["bundle"])\n'
        'emit("schema", FILLS[gid]["schema"])\n'
        '\n'
        '# Acceptance hook: park after both finalized candidates exist.\n'
        'if (ROOT / "pause.flag").is_file():\n'
        '    deadline = time.monotonic() + 30\n'
        '    while not (ROOT / "resume.flag").is_file() \\\n'
        '            and time.monotonic() < deadline:\n'
        '        time.sleep(0.01)\n'
    )
    (root / 'gen_id.txt').write_text('base')


def make_single_artifact_gate(root, data, *, limit=4096, budget=None,
                              name='data', script_name='checks/gen.py'):
    """Build a tiny gate whose generator emits one artifact ``data``."""
    script = root / script_name
    script.parent.mkdir(parents=True, exist_ok=True)
    script.write_text(
        'import artifact_checks\n'
        f'_DATA = {data!r}\n'
        f'with artifact_checks.open_output({name!r}) as out:\n'
        '    for i in range(0, len(_DATA), 65536):\n'
        '        out.write(_DATA[i:i + 65536])\n'
    )
    jobs = {script_name: {'inputs': [], 'outputs': [name]}}
    return ArtifactChecks(
        root, root / 'store', jobs,
        byte_budget=budget if budget is not None else 3 * limit)


class HoldTransport:
    """Proxy that lets the real target consume one block, then holds and fails."""

    def __init__(self, real):
        self.real = real
        self.started = threading.Event()
        self.release = threading.Event()
        self.chunks = 0

    def install(self, release_id, expected_active, manifest, blocks):
        outer = self

        def guarded():
            for name, chunk in blocks:
                outer.chunks += 1
                yield name, chunk
                if outer.chunks == 1:
                    outer.started.set()
                    if not outer.release.wait(30):
                        raise TimeoutError('hold transport timed out')
                    raise OSError('simulated transport reset mid-delivery')

        return self.real.install(release_id, expected_active, manifest, guarded())


class LoseAckTransport:
    """Delegate to the real target, then report the response as lost."""

    def __init__(self, real):
        self.real = real

    def install(self, release_id, expected_active, manifest, blocks):
        status = self.real.install(release_id, expected_active, manifest, blocks)
        raise OSError('simulated lost acknowledgement after activation')


class CorruptingTransport:
    """Flip one byte of the first block before forwarding to the real target."""

    def __init__(self, real):
        self.real = real

    def install(self, release_id, expected_active, manifest, blocks):
        def corrupted():
            first = True
            for name, chunk in blocks:
                if first:
                    bad = bytearray(chunk)
                    bad[0] ^= 0xFF
                    chunk = bytes(bad)
                    first = False
                yield name, chunk
        return self.real.install(release_id, expected_active, manifest, corrupted())


class CountingTransport:
    """Wrap the block stream to record whether the target ever iterated it."""

    def __init__(self, real):
        self.real = real
        self.items = 0
        self.generator_started = False

    def install(self, release_id, expected_active, manifest, blocks):
        outer = self

        def counting():
            outer.generator_started = True
            for item in blocks:
                outer.items += 1
                yield item

        return self.real.install(release_id, expected_active, manifest, counting())


class TrackingBlocks:
    """A blocks iterable that records whether iteration ever starts."""

    def __init__(self, artifacts):
        self.artifacts = artifacts
        self.iter_count = 0
        self.chunks = 0

    def __iter__(self):
        self.iter_count += 1
        for name, data in self.artifacts.items():
            for offset in range(0, len(data), 65536):
                self.chunks += 1
                yield name, data[offset:offset + 65536]


class ChunkSizeRecorder:
    """Forward blocks to the real target while recording every chunk size."""

    def __init__(self, real):
        self.real = real
        self.sizes = []

    def install(self, release_id, expected_active, manifest, blocks):
        def recorded():
            for name, chunk in blocks:
                self.sizes.append(len(chunk))
                yield name, chunk
        return self.real.install(release_id, expected_active, manifest, recorded())


class RaisingBlocks:
    def __iter__(self):
        raise AssertionError('block stream must not be read on this fast path')
        yield  # pragma: no cover


# ---------------------------------------------------------------------------
# Phase A / Phase B of the acceptance scenario (also used by the subprocess)
# ---------------------------------------------------------------------------

def run_generation_while_held(gate, project, generation):
    """Publish one full-size generation while the held transfer is in flight.

    The generator pauses after both candidates are finalized; poll the store
    payload usage until the two generations coexist (exactly 2*RELEASE_LIMIT),
    release the pause, and return the peak usage observed.
    """
    (project / 'gen_id.txt').write_text(generation)
    resume = project / 'resume.flag'
    pause = project / 'pause.flag'
    resume.unlink(missing_ok=True)
    pause.touch()

    holder = {}
    thread = threading.Thread(
        target=lambda: holder.update(result=gate.run({'gen_id.txt'})))
    thread.start()

    peak = 0
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        usage = payload_usage(gate.payload)
        if usage > peak:
            peak = usage
        if usage >= 2 * RELEASE_LIMIT:
            break
        time.sleep(0.005)

    resume.touch()
    thread.join(30)
    assert not thread.is_alive(), 'CI run did not finish after resume'
    result = holder['result']
    assert result.published and not result.failed and not result.blocked, result
    return peak


def run_phase_a(base):
    project = base / 'project'
    work = base / 'sender-work'
    target_root = base / 'target-root'
    store = project / 'store'
    write_acceptance_project(project)

    gate = ArtifactChecks(project, store, JOBS, byte_budget=3 * RELEASE_LIMIT)
    assert gate.budget == 3 * RELEASE_LIMIT  # exactly three times the limit

    first = gate.run({'gen_id.txt'})
    assert first.published and not first.failed, first

    target = ReleaseTarget(target_root, release_limit=RELEASE_LIMIT)
    sender = ReleaseSender(gate, work, release_limit=RELEASE_LIMIT)

    base_bundle = gen_bytes('base', 'bundle')
    base_schema = gen_bytes('base', 'schema')

    # Deploy base through the public sender -> real target path.
    sender.begin('base', None)
    assert sender.advance(target) == ACTIVATED
    assert target.active() == 'base'
    assert read_all(target, 'bundle') == base_bundle
    assert read_all(target, 'schema') == base_schema
    assert payload_usage(work / 'payload') == 0

    # Bind a different, full-size CI publication as the pending release.
    (project / 'gen_id.txt').write_text('rel')
    rel_run = gate.run({'gen_id.txt'})
    assert rel_run.published and not rel_run.failed, rel_run
    assert read_all(gate, 'bundle') == gen_bytes('rel', 'bundle')

    sender.begin('release', 'base')
    assert sender.pending_id == 'release'
    work_bound_usage = payload_usage(work / 'payload')
    assert work_bound_usage == RELEASE_LIMIT, work_bound_usage
    copied = {
        path.name: path.read_bytes()
        for path in (work / 'payload').rglob('*') if path.is_file()
    }
    assert copied['bundle'] == gen_bytes('rel', 'bundle')
    assert copied['schema'] == gen_bytes('rel', 'schema')

    # Start the transfer through a proxy that consumes one real block and then
    # holds the failure open so CI can publish meanwhile.
    proxy = HoldTransport(target)
    holder = {}

    def drive():
        try:
            holder['status'] = sender.advance(proxy)
        except BaseException as exc:  # recorded for the main thread
            holder['error'] = exc

    transfer = threading.Thread(target=drive, daemon=True)
    transfer.start()
    assert proxy.started.wait(20), 'proxy never saw the target consume a block'

    metrics = {}
    metrics['store_peak_n1'] = run_generation_while_held(gate, project, 'n1')
    metrics['store_after_n1'] = payload_usage(store / 'payload')
    metrics['store_peak_n2'] = run_generation_while_held(gate, project, 'n2')
    metrics['store_after_n2'] = payload_usage(store / 'payload')
    metrics['work_while_held'] = payload_usage(work / 'payload')

    proxy.release.set()
    transfer.join(30)
    assert not transfer.is_alive(), 'interrupted transfer thread did not return'
    assert isinstance(holder.get('error'), OSError), holder

    metrics['work_after_interrupt'] = payload_usage(work / 'payload')
    metrics['target_staging_files'] = sum(
        1 for path in (target_root / 'staging').rglob('*') if path.is_file())
    metrics['target_active_after_interrupt'] = target.active()

    # The target never switched away from base, and the interrupted candidate
    # bytes were discarded.
    assert target.active() == 'base'
    assert read_all(target, 'bundle') == base_bundle
    assert read_all(target, 'schema') == base_schema
    assert metrics['target_staging_files'] == 0

    # Two full generations coexist at the paused candidate point; after each
    # publish the store settles back to one release set.
    assert metrics['store_peak_n1'] == 2 * RELEASE_LIMIT, metrics
    assert metrics['store_peak_n2'] == 2 * RELEASE_LIMIT, metrics
    assert metrics['store_after_n2'] == RELEASE_LIMIT, metrics
    assert metrics['store_after_n1'] == RELEASE_LIMIT, metrics
    # The interrupted delivery's bound bytes remain untouched in work.
    assert metrics['work_after_interrupt'] == RELEASE_LIMIT, metrics
    assert metrics['work_while_held'] == RELEASE_LIMIT, metrics

    # The CI reader keeps serving the newest publication.
    assert read_all(gate, 'bundle') == gen_bytes('n2', 'bundle')
    assert read_all(gate, 'schema') == gen_bytes('n2', 'schema')

    config = {
        'project': str(project),
        'store': str(store),
        'work': str(work),
        'root': str(target_root),
        'release_limit': RELEASE_LIMIT,
        'metrics': metrics,
    }
    return config, metrics


def run_phase_b(config):
    project = Path(config['project'])
    work = Path(config['work'])
    target_root = Path(config['root'])
    limit = config['release_limit']

    # Fresh process: reopen both persistent directories and re-bind the gate
    # with the same configuration.
    gate = ArtifactChecks(project, project / 'store', JOBS,
                          byte_budget=3 * limit)
    sender = ReleaseSender(gate, work, release_limit=limit)
    target = ReleaseTarget(target_root, release_limit=limit)

    assert target.active() == 'base'
    assert read_all(target, 'bundle') == gen_bytes('base', 'bundle')
    assert read_all(target, 'schema') == gen_bytes('base', 'schema')
    assert sender.pending_id == 'release'
    assert payload_usage(work / 'payload') == limit

    rel_bundle = gen_bytes('rel', 'bundle')
    rel_schema = gen_bytes('rel', 'schema')
    rel_manifest = manifest_of({'bundle': rel_bundle, 'schema': rel_schema})

    # 1) Same-length release with replaced bytes: hash check rejects it and
    #    the target keeps serving base.
    def corrupted_release_blocks():
        for name, data in (('bundle', rel_bundle), ('schema', rel_schema)):
            for offset in range(0, len(data), 65536):
                chunk = bytearray(data[offset:offset + 65536])
                if name == 'bundle' and offset == 0:
                    chunk[0] ^= 0xFF
                yield name, bytes(chunk)

    try:
        target.install('release', 'base', rel_manifest, corrupted_release_blocks())
    except ValueError:
        pass
    else:
        raise AssertionError('corrupt same-length release must be rejected')
    assert target.active() == 'base'
    assert read_all(target, 'bundle') == gen_bytes('base', 'bundle')
    assert read_all(target, 'schema') == gen_bytes('base', 'schema')
    assert sum(1 for p in (target_root / 'staging').rglob('*') if p.is_file()) == 0

    # 2) Correct release through a proxy that loses the acknowledgement:
    #    the target commits the bound (pre-n1/n2) bytes, the sender keeps the
    #    todo because it only sees OSError.
    lost = LoseAckTransport(target)
    try:
        sender.advance(lost)
    except OSError:
        pass
    else:
        raise AssertionError('lost acknowledgement must propagate OSError')
    assert target.active() == 'release'
    assert read_all(target, 'bundle') == rel_bundle
    assert read_all(target, 'schema') == rel_schema
    assert sender.pending_id == 'release'
    assert payload_usage(work / 'payload') == limit

    # 3) Deploy the next version with the real target interface.
    hotfix = {'bundle': HOTFIX_BUNDLE, 'schema': HOTFIX_SCHEMA}
    assert target.install(
        'hotfix', 'release', manifest_of(hotfix), chunked_blocks(hotfix)
    ) == ACTIVATED
    assert target.active() == 'hotfix'
    assert read_all(target, 'bundle') == HOTFIX_BUNDLE
    assert read_all(target, 'schema') == HOTFIX_SCHEMA

    # 4) Retry the original release: its receipt matches the stored request,
    #    so the real target answers already_activated without reading the
    #    block stream; hotfix stays active and sender bytes are reclaimed.
    counter = CountingTransport(target)
    status = sender.advance(counter)
    assert status == ALREADY_ACTIVATED, status
    assert counter.generator_started is False
    assert counter.items == 0
    assert sender.pending_id is None
    assert payload_usage(work / 'payload') == 0
    assert target.active() == 'hotfix'
    assert read_all(target, 'bundle') == HOTFIX_BUNDLE
    assert read_all(target, 'schema') == HOTFIX_SCHEMA

    # 5) A new id carrying a stale predecessor conflicts and consumes nothing.
    late = {'bundle': b'late-bundle-bytes', 'schema': b'late-schema-bytes'}
    tracker = TrackingBlocks(late)
    conflict = target.install(
        'late-release', 'release', manifest_of(late), tracker)
    assert conflict == CONFLICT, conflict
    assert tracker.iter_count == 0
    assert tracker.chunks == 0
    assert target.active() == 'hotfix'
    assert read_all(target, 'bundle') == HOTFIX_BUNDLE

    receipts = sorted(p.name for p in (target_root / 'receipts').glob('*.json'))
    assert receipts == ['base.json', 'hotfix.json', 'release.json'], receipts
    print('PHASE_B_OK receipts=%s work_usage=0' % receipts)
    return 0


# ---------------------------------------------------------------------------
# Acceptance scenario entry point (in-process + subprocess reopen)
# ---------------------------------------------------------------------------

class AcceptanceScenarioTests(unittest.TestCase):
    def test_full_narrative_with_new_process_reopen(self):
        with TemporaryDirectory(prefix='artifact-release-accept-') as temp:
            base = Path(temp)
            config, metrics = run_phase_a(base)
            print('\nphase A byte metrics:', json.dumps(metrics, sort_keys=True))

            config_path = base / 'phase-b-config.json'
            config_path.write_text(json.dumps(config))
            child = subprocess.run(
                [sys.executable, '-I', '-B',
                 str(PROJECT_DIR / 'test_artifact_release.py'),
                 '--child', str(config_path)],
                capture_output=True, text=True, timeout=240)
            print(child.stdout)
            if child.returncode != 0:
                print('CHILD STDERR:\n', child.stderr)
            self.assertEqual(child.returncode, 0, child.stderr)
            self.assertIn('PHASE_B_OK', child.stdout)


# ---------------------------------------------------------------------------
# Constructor and identity validation
# ---------------------------------------------------------------------------

class ValidationTests(unittest.TestCase):
    def test_release_limit_bounds(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            ReleaseTarget(root / 't', release_limit=MIN_RELEASE_LIMIT)
            ReleaseTarget(root / 't2', release_limit=MAX_RELEASE_LIMIT)
            fake_gate = SimpleNamespace(
                fingerprint='f' * 64, store=root / 'store')
            ReleaseSender(fake_gate, root / 'w', release_limit=1)
            for bad in (0, -1, MAX_RELEASE_LIMIT + 1, 1.0, True, '1024', None):
                bad_name = repr(bad).replace('/', '_')
                with self.assertRaises(ValueError):
                    ReleaseTarget(root / f't-bad-{bad_name}', release_limit=bad)
                with self.assertRaises(ValueError):
                    ReleaseSender(fake_gate, root / f'w-bad-{bad_name}',
                                  release_limit=bad)

    def test_invalid_ids_raise_value_error_and_leave_no_delivery(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            gate = make_single_artifact_gate(root, b'abc', limit=4096)
            gate.run(set())
            work = root / 'work'
            sender = ReleaseSender(gate, work, release_limit=4096)
            for bad_id in ('', 'a' * 33, 'bad id', 'a/b', 'a.b', 'ümlaut', 123):
                with self.assertRaises(ValueError):
                    sender.begin(bad_id, None)
                with self.assertRaises(ValueError):
                    sender.begin('good-id', bad_id)
            self.assertFalse((work / 'release-state.json').exists())
            self.assertEqual(list((work / 'payload').iterdir()), [])

    def test_manifest_limits_and_shapes(self):
        with TemporaryDirectory() as temp:
            target = ReleaseTarget(Path(temp) / 'root', release_limit=1024)
            good_sha = sha256(b'x')
            cases = [
                ({f'a{i}': (1, good_sha) for i in range(5)}, None),          # >4
                ({'a': (1024 * 1024 + 1, good_sha)}, None),                    # item cap
                ({'a': (600, good_sha), 'b': (600, good_sha)}, None),          # total cap
                ({'bad name': (1, good_sha)}, None),                           # name
                ({'a': (1, good_sha.upper())}, None),                          # uppercase sha
                ({'a': (1, 'z' * 64)}, None),                                  # non-hex sha
                ({'a': (True, good_sha)}, None),                               # bool size
                ({'a': (-1, good_sha)}, None),                                 # negative size
                ({'a': (1, good_sha[:-1])}, None),                             # short sha
                ({'a': [1]}, None),                                            # bad entry shape
                ('not-a-dict', None),
            ]
            for manifest, _ in cases:
                with self.subTest(manifest=manifest):
                    with self.assertRaises(ValueError):
                        target.install('r1', None, manifest, iter(()))


# ---------------------------------------------------------------------------
# Target protocol
# ---------------------------------------------------------------------------

class TargetProtocolTests(unittest.TestCase):
    def test_empty_target_reads_and_keyerror_semantics(self):
        with TemporaryDirectory() as temp:
            target = ReleaseTarget(Path(temp), release_limit=4096)
            self.assertIsNone(target.active())
            with self.assertRaises(KeyError):
                target.read_active('missing')
            with self.assertRaises(ValueError):
                target.read_active('missing', offset=-1)
            with self.assertRaises(ValueError):
                target.read_active('missing', size=65537)
            with self.assertRaises(ValueError):
                target.read_active('missing', size='x')

    def test_zero_byte_artifact_and_offset_slicing(self):
        with TemporaryDirectory() as temp:
            target = ReleaseTarget(Path(temp), release_limit=4096)
            manifest = {'empty': (0, sha256(b''))}
            self.assertEqual(
                target.install('r0', None, manifest, iter(())), ACTIVATED)
            self.assertEqual(target.active(), 'r0')
            self.assertEqual(target.read_active('empty'), b'')
            self.assertEqual(target.read_active('empty', 0, 0), b'')
            with self.assertRaises(KeyError):
                target.read_active('ghost')

    def test_interleaved_blocks_concatenate_in_order(self):
        with TemporaryDirectory() as temp:
            target = ReleaseTarget(Path(temp), release_limit=4096)
            data = {'a': b'abcdef', 'b': b'wxyz'}
            blocks = [
                ('a', b'abc'),
                ('b', b'w'),
                ('a', b'def'),
                ('b', b'xyz'),
            ]
            self.assertEqual(
                target.install('r1', None, manifest_of(data), iter(blocks)),
                ACTIVATED)
            self.assertEqual(target.read_active('a'), b'abcdef')
            self.assertEqual(target.read_active('b'), b'wxyz')
            self.assertEqual(target.read_active('a', 2, 2), b'cd')
            self.assertEqual(target.read_active('a', 100, 10), b'')

    def test_invalid_content_is_rejected_and_candidate_discarded(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            target = ReleaseTarget(root, release_limit=4096)
            good = {'data': b'abcdefghij'}
            self.assertEqual(
                target.install('base', None, manifest_of(good),
                               chunked_blocks(good)), ACTIVATED)

            bad_cases = [
                ('hash mismatch',
                 {'data': (len(good['data']), sha256(b'other'))},
                 chunked_blocks(good)),
                ('short declared content',
                 {'data': (5, sha256(good['data'][:5]))},
                 chunked_blocks({'data': good['data'][:4]})),
                ('missing blocks',
                 {'data': (10, sha256(b'0123456789'))},
                 iter([('data', b'01234')])),
                ('extra bytes',
                 {'data': (3, sha256(b'abc'))},
                 iter([('data', b'abc'), ('data', b'x')])),
                ('undeclared artifact',
                 {'data': (3, sha256(b'abc'))},
                 iter([('data', b'abc'), ('ghost', b'zzz')])),
                ('oversized block',
                 {'data': (70000, sha256(b'x' * 70000))},
                 iter([('data', b'x' * 65537)])),
                ('empty block',
                 {'data': (0, sha256(b''))},
                 iter([('data', b'')])),
                ('non-bytes block',
                 {'data': (1, sha256(b'a'))},
                 iter([('data', 'a')])),
            ]
            for label, manifest, blocks in bad_cases:
                with self.subTest(label=label):
                    with self.assertRaises(ValueError):
                        target.install('bad-' + label.replace(' ', '-'),
                                       'base', manifest, blocks)
                    # Existing deployment is untouched and candidates are gone.
                    self.assertEqual(target.active(), 'base')
                    self.assertEqual(target.read_active('data'), good['data'])
                    self.assertEqual(
                        sum(1 for p in (root / 'staging').rglob('*')
                            if p.is_file()), 0)

    def test_conflict_does_not_read_blocks(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            target = ReleaseTarget(root, release_limit=4096)
            target.install('base', None, manifest_of({'d': b'base'}),
                           chunked_blocks({'d': b'base'}))
            tracker = TrackingBlocks({'d': b'new'})
            status = target.install('late', 'someone-else',
                                    manifest_of({'d': b'new'}), tracker)
            self.assertEqual(status, CONFLICT)
            self.assertEqual(tracker.iter_count, 0)
            self.assertEqual(target.active(), 'base')

    def test_already_activated_is_idempotent_and_guards_content(self):
        with TemporaryDirectory() as temp:
            target = ReleaseTarget(Path(temp), release_limit=4096)
            manifest = manifest_of({'d': b'abc'})
            self.assertEqual(
                target.install('r1', None, manifest,
                                chunked_blocks({'d': b'abc'})), ACTIVATED)
            # Same request: blocks must not be read.
            self.assertEqual(
                target.install('r1', None, manifest, RaisingBlocks()),
                ALREADY_ACTIVATED)
            # Same id, different bytes/manifest -> ValueError.
            with self.assertRaises(ValueError):
                target.install('r1', None, manifest_of({'d': b'abd'}),
                               chunked_blocks({'d': b'abd'}))
            # Same id, different predecessor -> ValueError.
            with self.assertRaises(ValueError):
                target.install('r1', 'other', manifest, RaisingBlocks())
            # Current deployment never moved.
            self.assertEqual(target.active(), 'r1')
            self.assertEqual(target.read_active('d'), b'abc')

    def test_persistence_across_reopen(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'target'
            target = ReleaseTarget(root, release_limit=4096)
            target.install('r1', None, manifest_of({'d': b'persisted'}),
                           chunked_blocks({'d': b'persisted'}))
            del target
            reopened = ReleaseTarget(root, release_limit=4096)
            self.assertEqual(reopened.active(), 'r1')
            self.assertEqual(reopened.read_active('d'), b'persisted')
            self.assertEqual(
                reopened.install('r1', None, manifest_of({'d': b'persisted'}),
                                  RaisingBlocks()),
                ALREADY_ACTIVATED)

    def test_sixteen_receipts_are_recorded(self):
        with TemporaryDirectory() as temp:
            target = ReleaseTarget(Path(temp), release_limit=4096)
            previous = None
            for i in range(16):
                rid = f'r{i:02d}'
                data = bytes([65 + i]) * 4
                status = target.install(
                    rid, previous, manifest_of({'d': data}),
                    chunked_blocks({'d': data}))
                self.assertEqual(status, ACTIVATED)
                previous = rid
            self.assertEqual(len(list((Path(temp) / 'receipts').glob('*.json'))), 16)
            self.assertEqual(target.active(), 'r15')
            # The first receipt still replays idempotently.
            first_data = b'A' * 4
            self.assertEqual(
                target.install('r00', None, manifest_of({'d': first_data}),
                                RaisingBlocks()),
                ALREADY_ACTIVATED)
            self.assertEqual(target.active(), 'r15')


# ---------------------------------------------------------------------------
# Sender flow
# ---------------------------------------------------------------------------

class SenderFlowTests(unittest.TestCase):
    def test_begin_without_publication_is_keyerror(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            gate = make_single_artifact_gate(root, b'abc')
            sender = ReleaseSender(gate, root / 'work', release_limit=4096)
            with self.assertRaises(KeyError):
                sender.begin('r1', None)

    def test_empty_publication_delivers_empty_release(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            (root / 'noop.py').write_text('import artifact_checks\n')
            gate = ArtifactChecks(
                root, root / 'store',
                {'noop.py': {'inputs': [], 'outputs': []}}, byte_budget=1024)
            self.assertTrue(gate.run(set()).published)
            target = ReleaseTarget(root / 'target', release_limit=16)
            sender = ReleaseSender(gate, root / 'work', release_limit=16)
            sender.begin('empty', None)
            self.assertEqual(sender.advance(target), ACTIVATED)
            self.assertEqual(target.active(), 'empty')
            with self.assertRaises(KeyError):
                target.read_active('any-artifact')
            self.assertEqual(payload_usage(root / 'work' / 'payload'), 0)

    def test_bind_survives_ci_blob_cleanup_and_happy_delivery_reclaims(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            gate = make_single_artifact_gate(root, b'A' * 100, limit=4096)
            self.assertTrue(gate.run(set()).published)
            a_sha = sha256(b'A' * 100)

            work = root / 'work'
            target = ReleaseTarget(root / 'target', release_limit=4096)
            sender = ReleaseSender(gate, work, release_limit=4096)
            sender.begin('rel-a', None)
            self.assertEqual(payload_usage(work / 'payload'), 100)

            # CI publishes different bytes; the old content-addressed blob is
            # garbage collected from the store.
            (root / 'checks' / 'gen.py').write_text(
                'import artifact_checks\n'
                f'_DATA = {b"B" * 100!r}\n'
                'with artifact_checks.open_output("data") as out:\n'
                '    out.write(_DATA)\n')
            result = gate.run({'checks/gen.py'})
            self.assertTrue(result.published, result)
            self.assertFalse((root / 'store' / 'payload' / 'ca' / 'data' / a_sha).exists())
            self.assertEqual(gate.read_published('data'), b'B' * 100)

            # The bound delivery still carries the original A bytes.
            self.assertEqual(sender.advance(target), ACTIVATED)
            self.assertEqual(target.active(), 'rel-a')
            self.assertEqual(read_all(target, 'data'), b'A' * 100)
            self.assertEqual(sender.advance(target), IDLE)
            self.assertIsNone(sender.pending_id)
            self.assertEqual(payload_usage(work / 'payload'), 0)
            # CI bytes were not touched.
            self.assertTrue(
                (root / 'store' / 'payload' / 'ca' / 'data' / sha256(b'B' * 100)).exists())

    def test_duplicate_begin_and_conflicting_requests(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            gate = make_single_artifact_gate(root, b'abc')
            gate.run(set())
            sender = ReleaseSender(gate, root / 'work', release_limit=4096)
            sender.begin('r1', None)
            self.assertIsNone(sender.begin('r1', None))  # identical replay
            with self.assertRaises(ValueError):
                sender.begin('r2', None)
            with self.assertRaises(ValueError):
                sender.begin('r1', 'base')
            self.assertEqual(sender.pending_id, 'r1')
            target = ReleaseTarget(root / 'target', release_limit=4096)
            self.assertEqual(sender.advance(target), ACTIVATED)

    def test_oserror_retains_todo_for_retry_in_new_process(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            gate = make_single_artifact_gate(root, b'payload-bytes')
            gate.run(set())
            work = root / 'work'
            target = ReleaseTarget(root / 'target', release_limit=4096)
            sender = ReleaseSender(gate, work, release_limit=4096)
            sender.begin('r1', None)

            class BrokenTransport:
                def install(self, *args):
                    raise OSError('connection reset')

            with self.assertRaises(OSError):
                sender.advance(BrokenTransport())
            self.assertEqual(sender.pending_id, 'r1')
            self.assertGreater(payload_usage(work / 'payload'), 0)

            # Reopen the sender in a fresh object (same persistent work dir)
            # and retry against the real target.
            reopened = ReleaseSender(gate, work, release_limit=4096)
            self.assertEqual(reopened.pending_id, 'r1')
            self.assertEqual(reopened.advance(target), ACTIVATED)
            self.assertEqual(target.read_active('data'), b'payload-bytes')
            self.assertEqual(payload_usage(work / 'payload'), 0)

    def test_value_error_content_retains_todo_until_transport_fixed(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            gate = make_single_artifact_gate(root, b'correct-bytes')
            gate.run(set())
            work = root / 'work'
            target = ReleaseTarget(root / 'target', release_limit=4096)
            sender = ReleaseSender(gate, work, release_limit=4096)
            sender.begin('r1', None)

            with self.assertRaises(ValueError):
                sender.advance(CorruptingTransport(target))
            self.assertEqual(sender.pending_id, 'r1')
            self.assertIsNone(target.active())
            # Repair the transport (use the real target) and retry from scratch.
            self.assertEqual(sender.advance(target), ACTIVATED)
            self.assertEqual(target.read_active('data'), b'correct-bytes')

    def test_conflict_ends_delivery_and_reclaims_bytes(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            gate = make_single_artifact_gate(root, b'release-bytes')
            gate.run(set())
            work = root / 'work'
            target = ReleaseTarget(root / 'target', release_limit=4096)

            # Current target already runs 'next' with predecessor 'base'.
            target.install('base', None, manifest_of({'data': b'base'}),
                           chunked_blocks({'data': b'base'}))
            target.install('next', 'base', manifest_of({'data': b'next'}),
                           chunked_blocks({'data': b'next'}))

            sender = ReleaseSender(gate, work, release_limit=4096)
            sender.begin('late', 'base')  # stale predecessor vs current 'next'
            self.assertEqual(sender.advance(target), CONFLICT)
            self.assertIsNone(sender.pending_id)
            self.assertEqual(payload_usage(work / 'payload'), 0)
            self.assertEqual(target.active(), 'next')
            self.assertEqual(target.read_active('data'), b'next')

    def test_lost_ack_then_hotfix_then_already_activated_no_rollback(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            gate = make_single_artifact_gate(root, b'release-bytes')
            gate.run(set())
            work = root / 'work'
            target = ReleaseTarget(root / 'target', release_limit=4096)
            sender = ReleaseSender(gate, work, release_limit=4096)

            sender.begin('release', None)
            with self.assertRaises(OSError):
                sender.advance(LoseAckTransport(target))
            self.assertEqual(target.active(), 'release')
            self.assertEqual(target.read_active('data'), b'release-bytes')

            hotfix = {'data': b'hotfix-bytes'}
            self.assertEqual(
                target.install('hotfix', 'release', manifest_of(hotfix),
                               chunked_blocks(hotfix)), ACTIVATED)

            counter = CountingTransport(target)
            self.assertEqual(sender.advance(counter), ALREADY_ACTIVATED)
            self.assertFalse(counter.generator_started)
            self.assertEqual(counter.items, 0)
            self.assertIsNone(sender.pending_id)
            self.assertEqual(payload_usage(work / 'payload'), 0)
            self.assertEqual(target.active(), 'hotfix')
            self.assertEqual(target.read_active('data'), b'hotfix-bytes')

    def test_blocks_are_chunked_at_64k(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            payload = bytes([7]) * 200_000
            gate = make_single_artifact_gate(
                root, payload, limit=300_000, budget=900_000)
            gate.run(set())
            target = ReleaseTarget(root / 'target', release_limit=300_000)
            sender = ReleaseSender(gate, root / 'work',
                                   release_limit=300_000)
            sender.begin('big', None)

            recorder = ChunkSizeRecorder(target)
            self.assertEqual(sender.advance(recorder), ACTIVATED)
            self.assertLessEqual(max(recorder.sizes), 65536)
            self.assertEqual(sum(recorder.sizes), 200_000)
            self.assertEqual(len(recorder.sizes), 4)
            self.assertEqual(read_all(target, 'data'), payload)


class DemoScriptTests(unittest.TestCase):
    def test_release_demo_runs_end_to_end(self):
        script = PROJECT_DIR / 'release_demo.py'
        self.assertTrue(script.is_file())
        result = subprocess.run(
            [sys.executable, '-B', str(script)],
            capture_output=True, text=True, timeout=120, cwd=str(PROJECT_DIR))
        self.assertEqual(result.returncode, 0, result.stderr)
        for expected in ('activated', 'OSError', 'already_activated', 'conflict'):
            self.assertIn(expected, result.stdout)


def _child_main(argv):
    config = json.loads(Path(argv[0]).read_text())
    return run_phase_b(config)


if __name__ == '__main__':
    if len(sys.argv) > 1 and sys.argv[1] == '--child':
        sys.exit(_child_main(sys.argv[2:]))
    unittest.main(verbosity=2)
