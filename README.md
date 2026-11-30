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

## Artifact pipelines

Some checks emit data that later checks consume (for example a generator
publishing an interface description). The `artifact_checks` module adds a
quality-gate entry point for those pipelines while keeping the subprocess
isolation, five-second timeout, and path-coverage selection described above.

```python
from artifact_checks import ArtifactChecks

# checks/gen.py
#   import artifact_checks
#   with artifact_checks.open_output("bundle") as out:
#       out.write(b"...")
# checks/consumer.py
#   import artifact_checks
#   with artifact_checks.open_input("bundle") as src:
#       bundle = src.read(65536)
#   with artifact_checks.open_output("report") as out:
#       out.write(b"ok")

jobs = {
    "checks/gen.py":      {"inputs": [],                 "outputs": ["bundle"]},
    "checks/consumer.py": {"inputs": ["bundle"],         "outputs": ["report"]},
}
gate = ArtifactChecks(project, store, jobs, byte_budget=32 * 1024 * 1024)
result = gate.run(changed={"src/generator.py"})
```

Keys are canonical project-relative script paths; each value lists the
artifact names read and written. A consumer reruns only when it is directly
affected by a changed path or when a declared input's bytes actually change,
not merely because a producer ran. Results come back as
`Run(selected, failed, blocked, published)`:

- `selected` scripts actually started, `failed` scripts errored or timed out,
  and `blocked` scripts never started because an upstream producer failed;
- when nothing needs to run, all three tuples are empty and `published` is
  `False`;
- a batch publishes only if every required check passes. Publication switches
  artifacts and path coverage in one step, so `read_published(name, offset,
  size)` keeps serving the previous generation while a batch is running and
  after any failure:

```python
while True:
    result = gate.run(changed=collect_changed_paths())
    if result.published or not result.failed:
        break
    # Fix the failing scripts and retry against the still-valid publication.
    # Candidate bytes from the failed batch are already released.
```

Byte accounting keeps two generations on disk: the whole previous
publication is charged first, then each new candidate. Identical same-name
bytes reuse the published inode for free while their prefixes still match;
the first divergent write charges the full candidate, and a candidate that is
only a prefix of an old artifact is still charged in full. A write or close
that would exceed `byte_budget` fails the responsible script — the old
publication is never discarded to make room. All payload bytes, including
candidate copies, live as ordinary files under `store/payload/`; their
inode-deduped `st_size` sum never exceeds the budget, so operators can verify
usage straight from the filesystem. Metadata stays outside that directory.

