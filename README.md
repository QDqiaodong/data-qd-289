# Runtime-based check selection

`Checks.run(changed)` takes normalized, project-relative changed paths and selects Python check scripts using file paths observed during their last passing execution. Each selected check runs in a fresh Python process. An unknown path or suite change selects the full suite. If a check fails, the attempt reports which selected checks failed, and the prior coverage catalog remains in place. A successful attempt refreshes those selected checks' observations atomically.

Use trusted scripts and one runner per catalog on a stable checkout. The check manifest and changed paths are supplied by the caller. The tracer observes executed Python lines in the check's main thread, so projects using subprocesses, dynamic imports selected by inputs, or native code need to account for those dependencies separately. Each check has a five-second timeout. The synthetic demo creates two small modules and two checks in a temporary directory.

Python 3.9+ and the standard library.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

```text
initial=('check_decode.py', 'check_encode.py') failed=('check_encode.py',) fallback=('check_decode.py', 'check_encode.py')
```
