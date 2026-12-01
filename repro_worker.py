"""Run one trusted check in a fresh Python process and classify its outcome.

The worker executes the check script with ``runpy`` exactly like the
coverage worker does (project root importable, ``__main__`` semantics) and
writes a small JSON outcome for the parent :mod:`check_repro` reproducer.
Only the exception class, the innermost project frame's relative path, and
that frame's function name identify a failure; messages, line numbers,
absolute paths, and stderr text never take part.
"""
import json
import runpy
import sys
from pathlib import Path


def _innermost_project_frame(traceback, prefix):
    innermost = None
    while traceback is not None:
        frame = traceback.tb_frame
        if frame.f_code.co_filename.startswith(prefix):
            innermost = frame
        traceback = traceback.tb_next
    return innermost


def run(root, check, output):
    root = Path(root).resolve()
    sys.path.insert(0, str(root))
    outcome = {'kind': 'pass', 'signature': None}
    try:
        runpy.run_path(str(root / check), run_name='__main__')
    except SystemExit as exit_:
        if exit_.code not in (None, 0):
            outcome = {'kind': 'exit', 'signature': None}
    except BaseException as exc:  # classify any ordinary check failure
        frame = _innermost_project_frame(exc.__traceback__, str(root) + '/')
        if frame is None:
            outcome = {'kind': 'worker_error', 'signature': None}
        else:
            outcome = {
                'kind': 'exception',
                'signature': [
                    type(exc).__qualname__,
                    Path(frame.f_code.co_filename).relative_to(root).as_posix(),
                    frame.f_code.co_name,
                ],
            }
    Path(output).write_text(json.dumps(outcome))


if __name__ == '__main__':
    run(*sys.argv[1:])
