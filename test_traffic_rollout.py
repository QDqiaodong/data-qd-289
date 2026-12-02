"""Acceptance and unit tests for the connection-aware :mod:`traffic_rollout`.

Every test drives real :class:`~artifact_release.ReleaseTarget` directories;
the block streams are real artifact bytes, including the interrupted transfer
that lets the target consume one block before failing.
"""
from __future__ import annotations

import hashlib
import subprocess
import sys
import threading
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

PROJECT_DIR = Path(__file__).resolve().parent
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))

from artifact_release import ACTIVATED, ReleaseTarget  # noqa: E402
from traffic_rollout import (  # noqa: E402
    BLOCKED,
    COMPLETE,
    INSTALLED,
    TrafficRollout,
    canonical_protocols_bytes,
)

LIMIT = 4096
V1 = 'v1'
V2 = 'v2'
DIAG = 'diag'


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def build_artifacts(protocols, payload=b''):
    return {
        'protocols': canonical_protocols_bytes(protocols),
        'payload': payload,
    }


def make_target(root, release_id, expected_active, protocols, *, payload=b'ok'):
    target = ReleaseTarget(root, release_limit=LIMIT)
    artifacts = build_artifacts(protocols, payload)
    manifest = {name: (len(data), sha256(data)) for name, data in artifacts.items()}

    def blocks():
        for name, data in artifacts.items():
            yield name, data

    status = target.install(release_id, expected_active, manifest, blocks())
    assert status == ACTIVATED, status
    return target, artifacts, manifest


def candidate_entry(release_id, protocols, payload=b'new-payload'):
    artifacts = build_artifacts(protocols, payload)
    manifest = {name: (len(data), sha256(data)) for name, data in artifacts.items()}
    calls = []

    def factory():
        calls.append(1)

        def iterator():
            for name, data in artifacts.items():
                yield name, data

        return iterator()

    return (release_id, list(protocols), manifest, factory), calls


class HoldFactory:
    """Yield one real block, park, then either fail or continue on demand."""

    def __init__(self, artifacts, *, fail=True):
        self.artifacts = artifacts
        self.fail = fail
        self.started = threading.Event()
        self.resume = threading.Event()
        self.calls = 0

    def __call__(self):
        self.calls += 1

        def iterator():
            first = True
            for name, data in self.artifacts.items():
                yield name, data
                if first:
                    first = False
                    self.started.set()
                    if not self.resume.wait(30):
                        raise TimeoutError('hold factory timed out')
                    if self.fail:
                        raise OSError('simulated transport reset mid-delivery')

        return iterator()


class ScenarioOneTests(unittest.TestCase):
    """The full amber/blue/green narrative with a real interrupted transfer."""

    def _build_fleet(self, base, *, extra_sessions=None):
        amber_target, _, _ = make_target(base / 'amber', 'amber-base', None, [V1])
        blue_target, _, _ = make_target(base / 'blue', 'blue-base', None, [V1, V2])
        green_target, _, _ = make_target(base / 'green', 'green-base', None, [V2])

        amber_candidate, amber_factory_calls = candidate_entry(
            'amber-new', [V2, V1], payload=b'amber-v2')
        blue_artifacts = build_artifacts([V2], payload=b'blue-v2-only')
        blue_manifest = {name: (len(data), sha256(data))
                         for name, data in blue_artifacts.items()}
        blue_factory_calls = []

        def blue_factory():
            blue_factory_calls.append(1)

            def iterator():
                for name, data in blue_artifacts.items():
                    yield name, data

            return iterator()

        self._blue_factory = blue_factory

        initial_sessions = {'long': ('amber', V1)}
        if extra_sessions:
            initial_sessions.update(extra_sessions)

        rollout = TrafficRollout(
            {
                'amber': (amber_target, 3),
                'blue': (blue_target, 3),
                'green': (green_target, 1),
            },
            {
                'amber': amber_candidate,
                'blue': ('blue-new', [V2], blue_manifest, blue_factory),
            },
            {V1: 2, V2: 2},
            sessions=initial_sessions,
        )
        return rollout, amber_target, blue_target, green_target, blue_factory_calls

    def test_full_narrative_with_interruption_and_retry(self):
        with TemporaryDirectory(prefix='rollout-scenario1-') as temp:
            base = Path(temp)
            (rollout, amber_target, blue_target, green_target,
             blue_factory_calls) = self._build_fleet(base)

            # Amber is a safe first move; complete it for real.  The long v1
            # session stays pinned on amber across the whole rollout.
            self.assertEqual(amber_target.active(), 'amber-base')
            self.assertEqual(rollout.advance(), (INSTALLED, 'amber'))
            self.assertEqual(amber_target.active(), 'amber-new')
            self.assertEqual(rollout._sessions['long'], ('amber', V1))
            self.assertEqual(
                amber_target.read_active('protocols'),
                canonical_protocols_bytes([V1, V2]))

            # --- blue starts installing; the stream parks after one block ---
            self.assertEqual(blue_target.active(), 'blue-base')   # id before the attempt
            hold = HoldFactory(build_artifacts([V2], payload=b'blue-v2-only'))
            rollout._candidates['blue']['blocks_factory'] = hold

            holder = {}

            def drive_interrupted_advance():
                try:
                    holder['result'] = rollout.advance()
                except BaseException as exc:  # noqa: BLE001 - surfaced to the test
                    holder['error'] = exc

            thread = threading.Thread(target=drive_interrupted_advance)
            thread.start()
            self.assertTrue(hold.started.wait(20), 'block stream never started')
            self.assertEqual(rollout._updating, 'blue')

            # While bytes are in flight: one more v1 and two v2 sessions.
            # Amber's post-switch seats: one long v1 plus two free seats.
            s_v1 = rollout.acquire('sess-v1', V1)
            self.assertNotEqual(s_v1, 'blue')             # blue stopped admitting removed v1
            self.assertEqual(s_v1, 'amber')
            # Fill amber's remaining seats with v2 so the second v2 must use
            # blue's still-open shared-protocol intake.
            self.assertEqual(rollout.acquire('sess-v2-a', V2), 'amber')
            self.assertEqual(rollout.acquire('sess-v2-b', V2), 'blue')

            # Real active versions actually support every held session.
            for sid, (owner, proto) in rollout._sessions.items():
                target = rollout._replicas[owner]['target']
                self.assertIn(
                    proto,
                    frozenset(target.read_active('protocols').decode().splitlines()))

            # No replica exceeds its seat count.
            for name, replica in rollout._replicas.items():
                self.assertLessEqual(
                    sum(1 for owner, _ in rollout._sessions.values() if owner == name),
                    replica['seats'])

            # Let the interrupted attempt fail.
            hold.resume.set()
            thread.join(30)
            self.assertFalse(thread.is_alive())
            self.assertIsInstance(holder.get('error'), OSError)
            self.assertIsNone(rollout._updating)

            # The target never switched and its artifacts are the old ones.
            self.assertEqual(blue_target.active(), 'blue-base')
            self.assertEqual(
                blue_target.read_active('protocols'),
                canonical_protocols_bytes([V1, V2]))
            self.assertEqual(
                blue_target.read_active('payload'), b'ok')
            self.assertFalse(any((base / 'blue' / 'staging').rglob('*')))

            # Every established session is still on its original replica.
            self.assertEqual(rollout._sessions['long'], ('amber', V1))
            self.assertEqual(rollout._sessions['sess-v1'], ('amber', V1))
            self.assertEqual(rollout._sessions['sess-v2-a'], ('amber', V2))
            self.assertEqual(rollout._sessions['sess-v2-b'], ('blue', V2))

            # Release the three short sessions; the sticky long one survives.
            for sid in ('sess-v1', 'sess-v2-a', 'sess-v2-b'):
                rollout.release(sid)
            self.assertEqual(set(rollout._sessions), {'long'})

            # Three fresh v1 sessions can now use blue's restored intake.
            placed = [rollout.acquire(f'fill-{i}', V1) for i in range(3)]
            self.assertIn('blue', placed)
            for sid in (f'fill-{i}' for i in range(3)):
                rollout.release(sid)
            self.assertEqual(set(rollout._sessions), {'long'})

            # --- Retry blue with a fresh, complete block stream.  Restore the
            # original counting factory so the retry restarts from block zero. ---
            rollout._candidates['blue']['blocks_factory'] = self._blue_factory
            self.assertEqual(blue_target.active(), 'blue-base')   # still the old id
            self.assertEqual(rollout.advance(), (INSTALLED, 'blue'))
            self.assertEqual(blue_target.active(), 'blue-new')    # id after real switch
            self.assertEqual(
                blue_target.read_active('protocols'),
                canonical_protocols_bytes([V2]))
            self.assertEqual(rollout.advance(), (COMPLETE, None))
            self.assertEqual(blue_factory_calls, [1])

            # The long sticky session never moved.
            self.assertEqual(rollout._sessions['long'], ('amber', V1))
            self.assertEqual(amber_target.active(), 'amber-new')
            self.assertEqual(green_target.active(), 'green-base')

            # Minima are simultaneously fillable on the final fleet.
            fills = []
            for i in range(2):
                fills.append(rollout.acquire(f'v1-fill-{i}', V1))
            for i in range(2):
                fills.append(rollout.acquire(f'v2-fill-{i}', V2))
            self.assertTrue(all(name is not None for name in fills))
            self.assertEqual(sorted(set(fills)), ['amber', 'blue'])

    def test_release_and_replenish_from_another_thread_during_transfer(self):
        with TemporaryDirectory(prefix='rollout-thread-') as temp:
            base = Path(temp)
            (rollout, amber_target, blue_target, _green,
             blue_factory_calls) = self._build_fleet(
                base, extra_sessions={'b-v2-1': ('blue', V2)})

            # Complete amber first so the only remaining candidate is blue.
            self.assertEqual(rollout.advance(), (INSTALLED, 'amber'))
            self.assertEqual(amber_target.active(), 'amber-new')
            self.assertEqual(rollout._sessions['b-v2-1'], ('blue', V2))
            before_active = blue_target.active()
            self.assertEqual(before_active, 'blue-base')

            hold = HoldFactory(build_artifacts([V2], payload=b'blue-v2-only'),
                               fail=False)
            rollout._candidates['blue']['blocks_factory'] = hold
            holder = {}

            def drive():
                try:
                    holder['result'] = rollout.advance()
                except BaseException as exc:  # noqa: BLE001 - surfaced to the test
                    holder['error'] = exc

            thread = threading.Thread(target=drive)
            thread.start()
            self.assertTrue(hold.started.wait(20))

            # A second thread finishes releases and new intake while the block
            # stream is parked; all of it must complete before transfer resumes.
            pinned_blue = [sid for sid, (o, _) in rollout._sessions.items()
                           if o == 'blue']

            def churn():
                for sid in pinned_blue:
                    rollout.release(sid)
                replacement = rollout.acquire('b-v2-3', V2)
                self.assertIsNotNone(replacement)
                holder['churn_replica'] = replacement
                # v1 must not land on blue while its candidate removes v1.
                extra_v1 = rollout.acquire('a-v1-1', V1)
                self.assertEqual(extra_v1, 'amber')

            churn_thread = threading.Thread(target=churn)
            churn_thread.start()
            churn_thread.join(30)
            self.assertFalse(churn_thread.is_alive())

            hold.resume.set()
            thread.join(30)
            self.assertFalse(thread.is_alive())
            self.assertNotIn('error', holder, holder.get('error'))
            self.assertEqual(holder['result'], (INSTALLED, 'blue'))
            self.assertEqual(blue_target.active(), 'blue-new')
            # The replacement session exists on an admitting replica and the
            # original sticky long session never moved.
            self.assertIn('b-v2-3', rollout._sessions)
            self.assertEqual(rollout._sessions['long'], ('amber', V1))
            self.assertEqual(rollout.advance(), (COMPLETE, None))


class ScenarioTwoTests(unittest.TestCase):
    """The two conservative rejection decisions."""

    def test_pinned_removed_protocol_blocks_without_touching_blocks(self):
        with TemporaryDirectory(prefix='rollout-block-2a-') as temp:
            base = Path(temp)
            # Other replicas hold enough seats to cover the minima; only blue
            # is a candidate, and its pinned v1 session would lose support.
            amber_target, _, _ = make_target(base / 'amber', 'amber-base', None,
                                             [V1, V2])
            blue_target, _, _ = make_target(base / 'blue', 'blue-base', None,
                                            [V1, V2])
            green_target, _, _ = make_target(base / 'green', 'green-base', None, [V2])
            blue_candidate, factory_calls = candidate_entry('blue-new', [V2])

            rollout = TrafficRollout(
                {'amber': (amber_target, 4),
                 'blue': (blue_target, 2),
                 'green': (green_target, 2)},
                {'blue': blue_candidate},
                {V1: 1, V2: 1},
                sessions={'stuck-v1': ('blue', V1)},
            )
            self.assertEqual(rollout.advance(), (BLOCKED, None))
            self.assertEqual(factory_calls, [])                 # no blocks taken
            self.assertEqual(blue_target.active(), 'blue-base')

            rollout.release('stuck-v1')
            self.assertEqual(rollout.advance(), (INSTALLED, 'blue'))
            self.assertEqual(blue_target.active(), 'blue-new')
            self.assertEqual(rollout.advance(), (COMPLETE, None))

    def test_two_protocols_contending_for_one_seat_blocks(self):
        with TemporaryDirectory(prefix='rollout-block-2b-') as temp:
            base = Path(temp)
            amber_target, _, _ = make_target(base / 'amber', 'amber-base', None,
                                             [V1, V2])
            blue_target, _, _ = make_target(base / 'blue', 'blue-base', None, [V2])
            green_target, _, _ = make_target(base / 'green', 'green-base', None,
                                             [DIAG])
            blue_candidate, factory_calls = candidate_entry('blue-new', [DIAG])

            rollout = TrafficRollout(
                {'amber': (amber_target, 1),
                 'blue': (blue_target, 1),
                 'green': (green_target, 2)},
                {'blue': blue_candidate},
                {V1: 1, V2: 1, DIAG: 1},
            )

            # Each protocol individually has a seat and the total free count
            # suffices, but v1 and v2 cannot share amber's single seat.
            self.assertEqual(rollout.advance(), (BLOCKED, None))
            self.assertEqual(factory_calls, [])
            self.assertEqual(blue_target.active(), 'blue-base')
            self.assertEqual(
                blue_target.read_active('protocols'),
                canonical_protocols_bytes([V2]))

            # The untouched old fleet really can serve all three protocols at once.
            self.assertEqual(rollout.acquire('one-v1', V1), 'amber')
            # With amber's single seat held by v1, v2 still routes to blue.
            self.assertEqual(rollout.acquire('one-v2', V2), 'blue')
            self.assertEqual(rollout.acquire('one-diag', DIAG), 'green')
            rollout.release('one-v1')
            rollout.release('one-v2')
            rollout.release('one-diag')

            # Demonstrate the shared-seat conflict directly: once amber's only
            # seat is held by v1, a second v1 cannot be admitted anywhere.
            self.assertEqual(rollout.acquire('held-v1', V1), 'amber')
            self.assertIsNone(rollout.acquire('extra-v1', V1))
            rollout.release('held-v1')

            # The joint min-max conflict (v1 and v2 both need amber's single
            # seat once blue switches to diag-only) keeps blocking the install.
            self.assertEqual(rollout.advance(), (BLOCKED, None))
            self.assertEqual(blue_target.active(), 'blue-base')

    def test_rejected_content_propagates_and_retry_succeeds(self):
        with TemporaryDirectory(prefix='rollout-bad-content-') as temp:
            base = Path(temp)
            amber_target, _, _ = make_target(base / 'amber', 'amber-base', None, [V1])
            good_artifacts = build_artifacts([V1, V2], payload=b'good')
            good_manifest = {name: (len(data), sha256(data))
                             for name, data in good_artifacts.items()}

            def bad_factory():
                def iterator():
                    for name, data in good_artifacts.items():
                        if name == 'payload':
                            yield name, b'BAD-bytes-here'   # hash mismatch
                        else:
                            yield name, data
                return iterator()

            def good_factory():
                def iterator():
                    for name, data in good_artifacts.items():
                        yield name, data
                return iterator()

            rollout = TrafficRollout(
                {'amber': (amber_target, 2)},
                {'amber': ('amber-new', [V1, V2], good_manifest, bad_factory)},
                {V1: 1, V2: 0},
            )
            with self.assertRaises(ValueError):
                rollout.advance()
            self.assertIsNone(rollout._updating)
            self.assertEqual(amber_target.active(), 'amber-base')

            # Swap in the correct stream and retry; the factory restarts fresh.
            rollout._candidates['amber']['blocks_factory'] = good_factory
            self.assertEqual(rollout.advance(), (INSTALLED, 'amber'))
            self.assertEqual(amber_target.active(), 'amber-new')
            self.assertEqual(
                amber_target.read_active('protocols'),
                canonical_protocols_bytes([V1, V2]))
            self.assertEqual(rollout.advance(), (COMPLETE, None))


    def test_interrupted_transfer_restores_full_admission_and_factory_restarts(self):
        with TemporaryDirectory(prefix='rollout-restore-') as temp:
            base = Path(temp)
            amber_target, _, _ = make_target(base / 'amber', 'amber-base', None,
                                             [V1, V2])
            blue_target, _, _ = make_target(base / 'blue', 'blue-base', None,
                                            [V1, V2])
            green_target, _, _ = make_target(base / 'green', 'green-base', None, [V2])
            blue_candidate, _ = candidate_entry('blue-new', [V2])
            rollout = TrafficRollout(
                {'amber': (amber_target, 3), 'blue': (blue_target, 3),
                 'green': (green_target, 1)},
                {'blue': blue_candidate}, {V1: 1, V2: 1})

            hold = HoldFactory(build_artifacts([V2], payload=b'new-payload'))
            rollout._candidates['blue']['blocks_factory'] = hold
            holder = {}

            def drive():
                try:
                    rollout.advance()
                except OSError as exc:
                    holder['error'] = exc

            thread = threading.Thread(target=drive)
            thread.start()
            self.assertTrue(hold.started.wait(20))
            # The candidate removes v1, so blue cannot take it mid-transfer.
            during = rollout.acquire('during-v1', V1)
            self.assertNotEqual(during, 'blue')
            rollout.release('during-v1')
            hold.resume.set()
            thread.join(20)
            self.assertIsInstance(holder.get('error'), OSError)
            self.assertIsNone(rollout._updating)
            self.assertEqual(blue_target.active(), 'blue-base')

            # Fill amber's seats so v1 must use blue: its removed-protocol
            # admission was fully restored on the still-active old version.
            for i in range(3):
                self.assertEqual(rollout.acquire(f'fill-{i}', V1), 'amber')
            self.assertEqual(rollout.acquire('after-blue', V1), 'blue')
            for i in range(3):
                rollout.release(f'fill-{i}')
            rollout.release('after-blue')

            # A replacement factory sees exactly one fresh from-scratch run.
            starts = []

            def counting_factory():
                def iterator():
                    starts.append('start')
                    for name, data in build_artifacts([V2], payload=b'new-payload').items():
                        yield name, data
                return iterator()

            rollout._candidates['blue']['blocks_factory'] = counting_factory
            self.assertEqual(rollout.advance(), (INSTALLED, 'blue'))
            self.assertEqual(blue_target.active(), 'blue-new')
            self.assertEqual(rollout.advance(), (COMPLETE, None))
            self.assertEqual(starts, ['start'])


class SessionRoutingTests(unittest.TestCase):
    def _simple_fleet(self, base, *, seats=None):
        seats = seats or {'amber': 2, 'blue': 2}
        targets = {}
        replicas = {}
        for name, protos in (('amber', [V1]), ('blue', [V1, V2])):
            target, _, _ = make_target(base / name, f'{name}-base', None, protos)
            targets[name] = target
            replicas[name] = (target, seats[name])
        return TrafficRollout(
            replicas, {}, {V1: 1, V2: 1}), targets

    def test_sticky_repeat_and_protocol_switch_rejected(self):
        with TemporaryDirectory() as temp:
            rollout, _ = self._simple_fleet(Path(temp))
            self.assertEqual(rollout.acquire('s1', V1), 'amber')
            self.assertEqual(rollout.acquire('s1', V1), 'amber')   # idempotent
            with self.assertRaises(ValueError):
                rollout.acquire('s1', V2)
            rollout.release('s1')
            rollout.release('s1')                                  # unknown no-op
            self.assertNotIn('s1', rollout._sessions)

    def test_invalid_session_and_protocol_names(self):
        with TemporaryDirectory() as temp:
            rollout, _ = self._simple_fleet(Path(temp))
            for bad in ('', 'x' * 33, 'bad id', 'a/b'):
                with self.assertRaises(ValueError):
                    rollout.acquire(bad, V1)
                with self.assertRaises(ValueError):
                    rollout.release(bad)
            with self.assertRaises(ValueError):
                rollout.acquire('s1', 'nope')

    def test_acquire_returns_none_when_no_safe_choice(self):
        with TemporaryDirectory() as temp:
            rollout, _ = self._simple_fleet(
                Path(temp), seats={'amber': 1, 'blue': 1})
            # minima v1=1, v2=1: amber is the only v1 replica, so its single
            # seat must stay available for v1; a second v1 cannot be admitted.
            self.assertEqual(rollout.acquire('a', V1), 'amber')
            self.assertIsNone(rollout.acquire('b', V1))
            # v2 still routes to blue while the v1 guarantee is held on amber.
            self.assertEqual(rollout.acquire('c', V2), 'blue')

    def test_over_capacity_registration_rejected(self):
        with TemporaryDirectory() as temp:
            base = Path(temp)
            target, _, _ = make_target(base / 'amber', 'amber-base', None, [V1])
            with self.assertRaises(ValueError):
                TrafficRollout(
                    {'amber': (target, 1)}, {}, {V1: 0},
                    sessions={'s1': ('amber', V1), 's2': ('amber', V1)})

    def test_initial_minima_infeasible_rejected(self):
        with TemporaryDirectory() as temp:
            base = Path(temp)
            target, _, _ = make_target(base / 'amber', 'amber-base', None, [V1])
            with self.assertRaises(ValueError):
                TrafficRollout(
                    {'amber': (target, 1)}, {}, {V1: 2})


class ValidationTests(unittest.TestCase):
    def test_integer_arguments_reject_bools_and_out_of_range(self):
        with TemporaryDirectory() as temp:
            base = Path(temp)
            target, _, _ = make_target(base / 'amber', 'amber-base', None, [V1])
            for bad_seats in (0, 33, True, False, 1.0, '2'):
                with self.assertRaises(ValueError):
                    TrafficRollout({'amber': (target, bad_seats)}, {}, {V1: 0})
            for bad_min in (-1, 33, True, 2.0):
                with self.assertRaises(ValueError):
                    TrafficRollout({'amber': (target, 2)}, {}, {V1: bad_min})

    def test_replica_limits_and_target_rules(self):
        with TemporaryDirectory() as temp:
            base = Path(temp)
            entries = {}
            for i in range(9):
                root = base / f'r{i}'
                target, _, _ = make_target(root, f'id{i}', None, [V1])
                entries[f'r{i}'] = (target, 1)
            with self.assertRaises(ValueError):
                TrafficRollout(entries, {}, {V1: 0})           # too many replicas

            target_a, _, _ = make_target(base / 'a', 'id-a', None, [V1])
            with self.assertRaises(ValueError):
                TrafficRollout(
                    {'a': (target_a, 1), 'b': (target_a, 1)},  # shared directory
                    {}, {V1: 0})

            empty = ReleaseTarget(base / 'empty', release_limit=LIMIT)
            with self.assertRaises(ValueError):
                TrafficRollout({'empty': (empty, 1)}, {}, {V1: 0})

            odd_target, _, _ = make_target(base / 'odd', 'id-odd', None, [V2])
            with self.assertRaises(ValueError):
                TrafficRollout({'odd': (odd_target, 1)}, {}, {V1: 0})

    def test_protocol_limits_and_names(self):
        with TemporaryDirectory() as temp:
            base = Path(temp)
            target, _, _ = make_target(base / 'amber', 'amber-base', None, [V1])
            candidate, _ = candidate_entry('amber-new', [V1, V1])
            with self.assertRaises(ValueError):
                TrafficRollout({'amber': (target, 2)},
                               {'amber': candidate}, {V1: 0})
            candidate, _ = candidate_entry('amber-new', [])
            with self.assertRaises(ValueError):
                TrafficRollout({'amber': (target, 2)},
                               {'amber': candidate}, {V1: 0})
            candidate, _ = candidate_entry('amber-new', ['nope'])
            with self.assertRaises(ValueError):
                TrafficRollout({'amber': (target, 2)},
                               {'amber': candidate}, {V1: 0})
            with self.assertRaises(ValueError):
                TrafficRollout({'amber': (target, 2)}, {},
                               {V1: 0, 'p0': 0, 'p1': 0, 'p2': 0, 'p3': 0})

    def test_manifest_protocols_mismatch_rejected(self):
        with TemporaryDirectory() as temp:
            base = Path(temp)
            target, _, _ = make_target(base / 'amber', 'amber-base', None, [V1])
            entry, _ = candidate_entry('amber-new', [V1, V2])
            release_id, protocols, manifest, factory = entry
            # Tamper with the declared protocols length without touching bytes.
            name_size, sha = manifest['protocols']
            broken = dict(manifest)
            broken['protocols'] = (name_size + 1, sha)
            with self.assertRaises(ValueError):
                TrafficRollout(
                    {'amber': (target, 2)},
                    {'amber': (release_id, protocols, broken, factory)},
                    {V1: 0, V2: 0})

    def test_non_callable_factory_and_unknown_replica(self):
        with TemporaryDirectory() as temp:
            base = Path(temp)
            target, _, _ = make_target(base / 'amber', 'amber-base', None, [V1])
            entry, _ = candidate_entry('amber-new', [V1])
            release_id, protocols, manifest, _ = entry
            with self.assertRaises(ValueError):
                TrafficRollout(
                    {'amber': (target, 2)},
                    {'amber': (release_id, protocols, manifest, 'not-callable')},
                    {V1: 0})
            with self.assertRaises(ValueError):
                TrafficRollout(
                    {'amber': (target, 2)},
                    {'ghost': entry}, {V1: 0})

    def test_already_active_candidate_is_done_and_advance_completes(self):
        with TemporaryDirectory() as temp:
            base = Path(temp)
            target, artifacts, manifest = make_target(
                base / 'amber', 'same-id', None, [V1])
            calls = []

            def factory():
                calls.append(1)
                raise AssertionError('factory must not run for an active id')

            rollout = TrafficRollout(
                {'amber': (target, 2)},
                {'amber': ('same-id', [V1], manifest, factory)},
                {V1: 0})
            self.assertEqual(rollout.advance(), (COMPLETE, None))
            self.assertEqual(calls, [])

    def test_active_id_with_different_protocols_rejected(self):
        with TemporaryDirectory() as temp:
            base = Path(temp)
            target, _artifacts, manifest_v1 = make_target(
                base / 'amber', 'same-id', None, [V1])
            entry, _ = candidate_entry('same-id', [V1, V2])
            release_id, protocols, _manifest, factory = entry
            with self.assertRaises(ValueError):
                TrafficRollout(
                    {'amber': (target, 2)},
                    {'amber': (release_id, protocols, manifest_v1, factory)},
                    {V1: 0, V2: 0})


class RolloutDemoScriptTests(unittest.TestCase):
    def test_rollout_demo_runs_end_to_end(self):
        script = PROJECT_DIR / 'rollout_demo.py'
        self.assertTrue(script.is_file())
        result = subprocess.run(
            [sys.executable, '-I', '-B', str(script)],
            capture_output=True, text=True, timeout=60, cwd=str(PROJECT_DIR))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('ROLLOUT_DEMO_OK', result.stdout)
        self.assertIn('blocked', result.stdout)
        self.assertIn('transport interrupted', result.stdout)


if __name__ == '__main__':
    unittest.main(verbosity=2)
