"""Run one trusted Python check and record its executed module paths."""
import json
import runpy
import sys
from pathlib import Path


def run(root, test, output):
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
        # A nonzero SystemExit or an exception leaves no successful observation.
        try:
            runpy.run_path(str(root / test), run_name='__main__')
        except SystemExit as exit_:
            if exit_.code not in (None, 0):
                raise
    finally:
        sys.settrace(None)
    Path(output).write_text(json.dumps(sorted(seen)))


if __name__ == '__main__':
    run(*sys.argv[1:])
