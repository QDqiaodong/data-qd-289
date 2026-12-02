"""Minimal runnable example for the connection-aware ``traffic_rollout`` API.

It builds three real :class:`~artifact_release.ReleaseTarget` directories with
active versions, registers one sticky long-lived session, and walks through
the three operational situations a rolling deployer has to handle:

* a conservative ``blocked`` answer because a pinned session would lose a
  protocol - no block is taken and the active version is untouched;
* a candidate stream that fails mid-delivery with ``OSError`` - sessions and
  admission state survive and the same candidate retries from block zero;
* a completed rollout whose long-lived sticky session never moved and whose
  minima are still simultaneously fillable.

Run with:  python3 -B rollout_demo.py
"""
from __future__ import annotations

import hashlib
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parent))

from artifact_release import ReleaseTarget  # noqa: E402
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


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def install_version(root, release_id, expected_active, protocols, payload):
    target = ReleaseTarget(root, release_limit=LIMIT)
    artifacts = {
        'protocols': canonical_protocols_bytes(protocols),
        'payload': payload,
    }
    manifest = {name: (len(data), sha256(data)) for name, data in artifacts.items()}

    def blocks():
        for name, data in artifacts.items():
            yield name, data

    target.install(release_id, expected_active, manifest, blocks())
    return target, manifest


def candidate(release_id, protocols, payload, *, fail_once=False):
    artifacts = {
        'protocols': canonical_protocols_bytes(protocols),
        'payload': payload,
    }
    manifest = {name: (len(data), sha256(data)) for name, data in artifacts.items()}
    state = {'attempts': 0}

    def blocks_factory():
        state['attempts'] += 1
        fail_this_attempt = fail_once and state['attempts'] == 1

        def iterator():
            if fail_this_attempt:
                # Consume one real block so the target really started the
                # transfer, then the link resets.
                first = True
                for name, data in artifacts.items():
                    yield name, data
                    if first:
                        first = False
                        raise OSError('simulated slow link reset mid-delivery')
            for name, data in artifacts.items():
                yield name, data

        return iterator()

    return (release_id, list(protocols), manifest, blocks_factory), state


def main():
    with TemporaryDirectory(prefix='rollout-demo-') as temp:
        base = Path(temp)
        amber, _ = install_version(base / 'amber', 'amber-base', None, [V1, V2], b'base')
        blue, _ = install_version(base / 'blue', 'blue-base', None, [V1, V2], b'base')
        green, _ = install_version(base / 'green', 'green-base', None, [V2], b'base')

        # This candidate removes v1; the first factory attempt fails on purpose.
        blue_candidate, blue_state = candidate(
            'blue-new', [V2], b'blue-v2', fail_once=True)

        # Register a sticky long-lived v1 connection on amber.  Reopened
        # objects re-register still-active sessions the same way.
        rollout = TrafficRollout(
            {'amber': (amber, 3), 'blue': (blue, 3), 'green': (green, 1)},
            {'blue': blue_candidate},
            {V1: 2, V2: 2},
            sessions={'long-conn': ('amber', V1)},
        )

        # --- A conservative blocked answer: pin a v1 session onto blue, whose
        # candidate is v2-only.  Keeping it would drop a supported protocol. ---
        # Fill amber's remaining free seats first so the next v1 lands on blue.
        rollout.acquire('fill-a', V1)
        rollout.acquire('fill-b', V1)
        assert rollout.acquire('pinned-v1', V1) == 'blue'
        verdict = rollout.advance()
        assert verdict[0] == BLOCKED, verdict
        assert blue_state['attempts'] == 0          # no block factory call
        assert blue.active() == 'blue-base'         # active version untouched
        print('blocked while v1 is pinned on blue; active =', blue.active())

        # Releasing the pinned session unblocks the rollout.
        for sid in ('pinned-v1', 'fill-a', 'fill-b'):
            rollout.release(sid)

        # --- Drive the candidate; the first attempt raises OSError. ---
        done = []
        while True:
            try:
                result = rollout.advance()
            except OSError as exc:
                # The transfer failed after real blocks were consumed.  The
                # target keeps its old version; retry the same candidate - its
                # factory restarts from block zero and succeeds next time.
                print('transport interrupted:', exc)
                continue
            if result == (COMPLETE, None):
                break
            done.append(result[1])
        assert done == ['blue']
        assert blue_state['attempts'] == 2          # one failure, one fresh retry

        # The sticky session never left amber and the final fleet still covers
        # both minima at the same time.
        assert rollout.acquire('long-conn', V1) == 'amber'
        placements = [rollout.acquire(f'v1-{i}', V1) for i in range(2)]
        placements += [rollout.acquire(f'v2-{i}', V2) for i in range(2)]
        assert all(placement is not None for placement in placements)
        print('rollout complete:', done)
        print('sticky session:', rollout.acquire('long-conn', V1))
        print('active ids:', amber.active(), blue.active(), green.active())
        print('ROLLOUT_DEMO_OK')


if __name__ == '__main__':
    main()
