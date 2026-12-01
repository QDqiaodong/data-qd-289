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

## Reproducing a failure with change groups

`check_repro.Reproducer` hands a change author a set of change groups that
replays a failing check in a clean directory. `base` is the stable passing
checkout (only ever read); `scratch` is an empty directory reserved for
this one instance and is empty again when each public call returns.
`check` is the normalized project-relative path of the check script.
`groups` maps group ids to `{"requires": [...], "files": {...}}`, where
`files` maps normalized project-relative paths to full replacement bytes,
or `None` to delete a baseline file. Dropping a group also drops every
group that transitively requires it, and a probe set must list all
transitive prerequisites of its groups.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from check_repro import Reproducer

with TemporaryDirectory() as base, TemporaryDirectory() as scratch:
    root = Path(base)
    (root / "check_api.py").write_text("import api\napi.handle()\n")
    (root / "api.py").write_text("def handle():\n    print('ok')\n")
    groups = {
        "feature": {
            "requires": [],
            "files": {"api.py": b"def handle():\n    raise ValueError('broken')\n"},
        },
    }
    repro = Reproducer(root, scratch, "check_api.py", groups,
                       workspace_limit=1024 * 1024)
    result = repro.reduce()
    print(result.status, result.groups, result.signature, result.probes)
    # minimal ('feature',) ('ValueError', 'api.py', 'handle') 2

    # Replay the delivered groups in a clean directory:
    replay = repro.probe(result.groups)
    assert replay.kind == "exception" and replay.signature == result.signature
```

`probe(group_ids)` materializes one candidate inside `scratch` (never
exceeding `workspace_limit` bytes of prepared input) and runs the check in
a fresh Python process with the usual five-second timeout, returning
`Probe(kind, signature)`. Kinds: `pass`; `exception`, whose signature is
the actual exception's class `__qualname__`, the innermost project frame's
relative path, and that frame's `co_name` (messages, line numbers, absolute
paths, and stderr never take part); `exit` for a nonzero `SystemExit`;
`timeout`; and `worker_error` when no project frame or no valid worker
result was obtained. Non-`exception` kinds carry `signature=None`.

`reduce(max_probes=64)` (budget 2–128) first probes the empty set, which
must pass, then the full set, which must raise a signed exception. It then
drops groups while the full fingerprint still replays and reports
`Reduction(status, groups, signature, probes)`, where `probes` counts the
check processes actually started (empty and full included; re-observing an
already-seen set is free):

- `"minimal"`: `groups` replays the full fingerprint, and removing any one
  group plus its dependents was observed not to. Hand `groups` to the
  change author and replay it with `probe` as above.
- `"budget_exhausted"`: the proof did not finish in time; `groups` still
  replays the full fingerprint but may shrink with a larger `max_probes`.
- `"unreproducible"`: the baseline did not pass or the full set did not
  fail with a project exception, so there is nothing to reduce — `groups`
  is empty and `signature` is `None`. Fix the baseline or the group set
  before retrying.


