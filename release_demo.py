"""Minimal end-to-end example for the retryable ``artifact_release`` API.

It builds a tiny CI project whose generator publishes two artifacts
(``bundle`` and ``schema``), deploys ``base``, binds a different ``release``
publication, and then walks through the three recovery cases the delivery
layer is designed for:

* a transport ``OSError`` before the answer arrives -> the pending delivery
  and its bytes stay on disk and the same request is retried;
* replaying an already activated id -> ``already_activated`` without reading
  the block stream or rolling back the current deployment;
* a new id carrying a stale predecessor -> ``conflict`` without consuming
  any candidate blocks.

Run with:  python3 -B release_demo.py
"""
from __future__ import annotations

import hashlib
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parent))

from artifact_checks import ArtifactChecks  # noqa: E402
from artifact_release import ReleaseSender, ReleaseTarget  # noqa: E402

LIMIT = 64 * 1024  # any value in [1 byte, 4 MiB]; the CI budget is >= 3x it.

GENERATIONS = {
    'base': {'bundle': b'{"version":1,"name":"base"}',
             'schema': b'{"type":"object","base":true}'},
    'release': {'bundle': b'{"version":2,"name":"release"}',
                'schema': b'{"type":"object","release":true}'},
    'hotfix': {'bundle': b'{"version":2,"name":"hotfix"}',
               'schema': b'{"type":"object","hotfix":true}'},
}

GEN_SCRIPT = '''
from pathlib import Path
import artifact_checks

root = Path(__file__).resolve().parents[1]
gid = (root / "gen_id.txt").read_text().strip()
for name, data in GENERATIONS[gid].items():
    with artifact_checks.open_output(name) as out:
        out.write(data)
'''


def manifest_of(artifacts):
    return {name: (len(data), hashlib.sha256(data).hexdigest())
            for name, data in artifacts.items()}


def blocks_of(artifacts):
    for name, data in artifacts.items():
        for offset in range(0, len(data), 65536):
            yield name, data[offset:offset + 65536]


class FlakyTransport:
    """A transport that loses the first attempt (no target contact)."""

    def __init__(self, real):
        self.real = real
        self.attempts = 0

    def install(self, release_id, expected_active, manifest, blocks):
        self.attempts += 1
        if self.attempts == 1:
            raise OSError('simulated link reset before the answer')
        return self.real.install(release_id, expected_active, manifest, blocks)


def deliver_with_retry(sender, transport):
    """Retry ``advance`` after link failures; content errors are not retried."""
    while True:
        try:
            return sender.advance(transport)
        except OSError as exc:
            # The todo and the bound bytes are preserved in work/; a later
            # call (here the next loop iteration, or a new process) retries
            # the whole delivery from block zero.
            print(f'  caught OSError: {exc}; pending delivery kept, retrying')


def read_all(target, name):
    chunks = []
    offset = 0
    while True:
        chunk = target.read_active(name, offset, 65536)
        if not chunk:
            break
        chunks.append(chunk)
        offset += len(chunk)
    return b''.join(chunks)


def main():
    with TemporaryDirectory(prefix='artifact-release-demo-') as temp:
        project = Path(temp) / 'ci-project'
        work = Path(temp) / 'sender-work'
        target_root = Path(temp) / 'target-root'
        checks = project / 'checks'
        checks.mkdir(parents=True)
        (checks / 'gen.py').write_text(
            'GENERATIONS = ' + repr(GENERATIONS) + '\n' + GEN_SCRIPT)
        (project / 'gen_id.txt').write_text('base')

        jobs = {'checks/gen.py': {'inputs': [], 'outputs': ['bundle', 'schema']}}
        gate = ArtifactChecks(project, project / 'store', jobs,
                              byte_budget=3 * LIMIT)
        gate.run({'gen_id.txt'})

        target = ReleaseTarget(target_root, release_limit=LIMIT)
        sender = ReleaseSender(gate, work, release_limit=LIMIT)

        # 1) First approved deployment: empty target expects predecessor None.
        sender.begin('base', None)
        print('base delivery ->', deliver_with_retry(sender, target))
        print('  active =', target.active(),
              '| bundle =', read_all(target, 'bundle').decode())

        # 2) CI publishes a different approved set; bind exactly that snapshot.
        (project / 'gen_id.txt').write_text('release')
        gate.run({'gen_id.txt'})
        sender.begin('release', 'base')

        # 3) The link fails once with OSError, then the retry succeeds.
        status = deliver_with_retry(sender, FlakyTransport(target))
        print('release delivery after retry ->', status)
        print('  active =', target.active(),
              '| bundle =', read_all(target, 'bundle').decode())

        # 4) A lost acknowledgement can leave the target committed while the
        #    sender still holds the todo.  Replaying the same request against
        #    the real target yields already_activated without reading blocks.
        replay_blocks = iter(blocks_of(GENERATIONS['release']))
        replay = target.install('release', 'base',
                                manifest_of(GENERATIONS['release']),
                                replay_blocks)
        print('duplicate success replay ->', replay,
              '| active stays', target.active())

        # 5) Deploy hotfix as the new current version, then submit a new id
        #    with the old predecessor 'base': conflict, no candidate consumed.
        target.install('hotfix', 'release',
                       manifest_of(GENERATIONS['hotfix']),
                       blocks_of(GENERATIONS['hotfix']))
        late_blocks = blocks_of(GENERATIONS['release'])
        conflict = target.install('late', 'base',
                                  manifest_of(GENERATIONS['release']),
                                  late_blocks)
        print('stale predecessor ->', conflict,
              '| active remains', target.active(),
              '| bundle =', read_all(target, 'bundle').decode())

    print('DEMO_OK')


if __name__ == '__main__':
    main()
