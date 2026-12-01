"""Managed check worker: one process of a delegating check tree.

The worker runs one trusted project script with coverage tracing under the
same runtime contract as :mod:`coverage_worker`, but additionally:

* binds an :mod:`impact_runtime` context so the script can call
  ``impact.delegate`` from its main thread;
* installs an audit hook that marks the tree incomplete whenever the script
  (at any depth) triggers a ``subprocess.Popen`` audit event, including
  attempts the script catches;
* only writes a valid completion result after the script returned normally.
"""
import json
import os
import runpy
import sys
from pathlib import Path

# -I (implied -P) does not put this file's directory on sys.path; the check
# scripts need to be able to ``import impact`` and the runner modules.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import impact_runtime  # noqa: E402


def run(descriptor_path):
    with open(descriptor_path) as fh:
        descriptor = json.load(fh)
    project = Path(descriptor['project'])
    script = descriptor['script']
    result_path = Path(descriptor['result'])
    ctx = impact_runtime.bind(
        project, descriptor['sock_name'], descriptor['deadline'],
        descriptor['depth'], descriptor['result'], script)
    seen = set()
    root_prefix = str(project) + '/'

    def observe(frame, event, arg):
        if event == 'line':
            filename = frame.f_code.co_filename
            if filename.startswith(root_prefix):
                seen.add(Path(filename).relative_to(project).as_posix())
        return observe

    def audit(event, args):
        if event == 'subprocess.Popen':
            # Mark only: raising here would also block the attempt, but the
            # contract must hold even when the script catches a raised
            # error, so a flag is the reliable record.
            ctx.incomplete = True

    sys.path.insert(0, str(project))
    sys.addaudithook(audit)
    sys.settrace(observe)
    try:
        try:
            runpy.run_path(str(project / script), run_name='__main__')
        except SystemExit as exit_:
            if exit_.code not in (None, 0):
                raise
    finally:
        sys.settrace(None)
    result_path.write_text(json.dumps({
        'pid': os.getpid(),
        'depth': ctx.depth,
        'script': script,
        'coverage': sorted(seen),
        'incomplete': bool(ctx.incomplete or ctx.poisoned),
    }))
    if ctx.poisoned:
        # A poisoned process never counts as a normal completion even if
        # the script swallowed the offending error.
        sys.exit(1)


if __name__ == '__main__':
    run(sys.argv[1])
