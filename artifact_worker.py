"""Run one trusted artifact check in an isolated Python process.

The worker binds the task descriptor (declared inputs/outputs and budget) into
:mod:`artifact_checks`, runs the check script with coverage tracing, and only
writes its result file when every declared output completed without an
artifact-interface error.
"""
import json
import os
import runpy
import sys
from pathlib import Path

# -I (implied -P) does not put this file's directory on sys.path; the check
# scripts also need to be able to ``import artifact_checks``.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import artifact_checks


def run(root, test, descriptor_path):
    task = artifact_checks._bind(descriptor_path)
    seen = set()
    root = Path(root)

    def observe(frame, event, arg):
        if event == 'line':
            filename = frame.f_code.co_filename
            if filename.startswith(str(root) + '/'):
                seen.add(Path(filename).relative_to(root).as_posix())
        return observe

    sys.path.insert(0, str(root))
    sys.settrace(observe)
    try:
        try:
            runpy.run_path(str(root / test), run_name='__main__')
        except SystemExit as exit_:
            if exit_.code not in (None, 0):
                raise
    finally:
        sys.settrace(None)
    task.finalize(sorted(seen))


if __name__ == '__main__':
    run(*sys.argv[1:])
