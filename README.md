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

## Managed check trees with delegation

Pass `managed=True` to supervise a whole process tree per root check. Root
scripts stay listed in `suite` (at most 64), and any managed script may call
`delegate` from its main thread to schedule another project `.py` file. The
runner — never the script — starts the delegated process, so an ancestor can
return before its grandchildren and they are still collected.

```python
from impact import Checks, delegate

# a_tree.py:     from impact import delegate
#                delegate("middle.py")
# middle.py:     from impact import delegate
#                delegate("leaf.py")
# leaf.py:       import leaf_dep          # runs after both ancestors exited
#                leaf_dep.value()
# z_other.py:    import other_dep
#                other_dep.value()

checks = Checks(project, project / "coverage.json",
                ("a_tree.py", "z_other.py"), managed=True)
print(checks.run(set()))
# Run(selected=('a_tree.py', 'z_other.py'), failed=())
```

Delegation rules: `delegate(path)` accepts a canonical project-relative
POSIX path of at most 240 UTF-8 bytes that resolves inside the project,
returns `None` without waiting, and runs the two calls separately even when
the same path is delegated twice. Each root accepts at most 32 delegations
and a tree depth of 8 (the root is depth 0). Invalid or over-limit calls
raise `ValueError` and fail the associated root even when the script catches
the exception; calling `delegate` outside a managed process raises
`RuntimeError`. One five-second deadline shared by the whole tree starts
when the root process starts, and no managed script may launch after it.
A nonzero `SystemExit`, an uncaught exception, an abnormal process exit, a
missing completion result, or a managed call that is still running at the
deadline fails the root; the runner then kills every still-running
descendant before `run` returns, while the other selected roots keep
running in suite order.

Coverage records every project Python path executed on a managed process's
main thread, across the root and all of its descendants (at most 4096
distinct paths per root). When a script triggers Python's
`subprocess.Popen` audit event — including `subprocess.run` and including
attempts the script catches — the root is recorded as coverage-incomplete.
The paths actually seen are still recorded. Managed delegation itself does
not go through `subprocess.Popen`, so it never marks coverage incomplete.

### When selection falls back to the full suite

The first managed run, a mode switch, a changed root set, an unknown
changed path, or a catalog without managed coverage information selects
every root and rebuilds the evidence in one successful full run. With a
usable catalog, a complete root reruns only when a change intersects its
saved paths. An incomplete root is selected alone on every non-empty
change, even when the changed paths are known and disjoint from its last
observation; incomplete coverage never forces the other, complete roots to
rerun. Once that root later completes a full tree, precise selection is
restored. A run with no changes and a matching catalog starts nothing.

```python
# After the successful run above:
checks.run({"leaf_dep.py"})   # Run(selected=('a_tree.py',), failed=())
checks.run({"other_dep.py"})  # Run(selected=('z_other.py',), failed=())

# If leaf.py starts an external program with subprocess.run, the next
# successful run stores a_tree.py as coverage-incomplete; any later
# non-empty change then selects it alongside the roots whose paths match.
checks.run({"other_dep.py"})  # Run(selected=('a_tree.py', 'z_other.py'), failed=())
```

### Retrying after a root failure

A failed batch never replaces the catalog: the entire last successful
coverage, including observations from sibling roots in the same batch,
stays in force. Fix the failing script and call `run` again — selection
still follows the previous successful evidence, and a fully successful
batch publishes the new observations atomically.

```python
while True:
    result = checks.run(changed=collect_changed_paths())
    if not result.failed:
        break
    # Fix the scripts named in result.failed, then retry against the
    # still-valid catalog from the last fully successful batch.
```

### Sharing one worker pool across a batch

By default the managed runner executes one selected tree at a time. Pass
`worker_limit` together with `root_process_limits` (both require
`managed=True`) to let the selected trees of one batch overlap under a
single live-process ceiling:

```python
from impact import Checks

# a_tree.py:  from impact import delegate
#             delegate("a_middle.py")     # a_middle.py delegates a_leaf.py
# b_tree.py:  from impact import delegate
#             delegate("b_one.py")
#             delegate("b_two.py")
# z_peer.py:  import z_dep
#             z_dep.value()

checks = Checks(project, project / "coverage.json",
                ("a_tree.py", "b_tree.py", "z_peer.py"), managed=True,
                worker_limit=4,
                root_process_limits={"a_tree.py": 3, "b_tree.py": 3,
                                     "z_peer.py": 1})
result = checks.run(changed)
print(checks.peak_workers)   # most processes actually alive at once, last batch
```

`worker_limit` (an integer 1–16) caps how many managed processes of the
whole batch are alive at the same moment; a process holds its seat from
spawn until the runner has confirmed it really exited. `root_process_limits`
must name exactly the suite roots and gives each root a *cumulative*
acceptance budget (1 up to `worker_limit`) for the run: the root itself
plus every accepted `delegate` call of its tree counts once, and the count
is never refunded when a process exits — delegating past it raises
`ValueError` and fails the root even when the script catches it. Seats
therefore measure *concurrency at one instant*, while the per-root limit
measures *how much work a tree may start in total*; ordinary `subprocess`
children of the scripts follow the usual managed rules and take no pool
seats. Both parameters must be passed together, and invalid values raise
`ValueError` before anything starts.

Selection is unchanged: the same `managed-1` catalog drives it, so a pool
run reuses evidence from a plain managed run and vice versa. A root queued
behind others burns none of its five seconds — the deadline still starts
with its root process. Roots are scheduled in suite order: a root is
guaranteed seats only while its whole remaining declared need (its limit
minus its already-exited processes) fits next to the other guaranteed
roots, so a root that cannot be honored yet waits without blocking later,
lighter roots, and every started tree always finds seats for its accepted
descendants. One tree's failure cancels only that tree — its unstarted
requests are dropped and its live processes are killed and reaped — while
the other roots keep running on the returned seats.

`peak_workers` reports the actual live-process peak of the most recently
returned batch (0 before the first run or after a batch that started
nothing), so the operator on duty can check real ceiling usage instead of
guessing. A failed batch still leaves the catalog untouched: fix the
failing script and call `run` again, and selection keeps following the
last successful coverage.

```python
result = checks.run({"a_tree.py"})
if result.failed:
    # Repair the roots named in result.failed, then retry; the previous
    # successful coverage still drives selection for every root.
    result = checks.run({"a_tree.py"})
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

## Retrying one approved release with `artifact_release`

`read_published` always serves the newest successful publication, so if CI
publishes twice while a deployer is retrying a transfer, the deployment can
lose the exact approved set — or switch after the sender gave up on a lost
answer. `artifact_release` binds the newest successful CI publication at
`begin` time into one idempotent, retryable delivery and copies all of its
bytes into the sender's private `work/payload/`; the target verifies the
complete set (per-artifact size and full-byte SHA-256) before its single
atomic switch and keeps a receipt per activated id.

```python
from pathlib import Path
from artifact_release import ReleaseSender, ReleaseTarget

LIMIT = 2 * 1024 * 1024          # release_limit: 1 byte .. 4 MiB
# Create the ArtifactChecks gate with byte_budget >= 3 * LIMIT and keep each
# CI generation's total artifact size at or below LIMIT.
sender = ReleaseSender(gate, Path("deploy/sender-work"), release_limit=LIMIT)
target = ReleaseTarget(Path("deploy/target-root"), release_limit=LIMIT)

# Bind the latest successful CI publication.  Its bytes are copied and
# hash-checked into deploy/sender-work/payload now; later CI publications and
# the gate's own blob garbage collection cannot change this delivery.
sender.begin("release-2026-12-01", expected_active="base")

while True:
    try:
        status = sender.advance(target)   # ReleaseTarget or any proxy with install()
    except OSError as exc:
        # Link failure - including the case where the target committed and the
        # acknowledgement was lost.  The todo and its bytes stay in work/;
        # retry from block zero, also after reopening both dirs in a new process.
        print("transport failed, retrying:", exc)
        continue
    except ValueError as exc:
        # The received bytes violated size/hash/block rules.  The todo is kept
        # as well; repair the transport or the candidate and call advance again.
        print("invalid delivery:", exc)
        raise
    if status == "idle":
        break
    if status == "conflict":
        # expected_active is no longer the target's current id.  Bind a fresh
        # release with begin(new_id, expected_active=target.active()).
        print("stale predecessor; current active:", target.active())
        break
    # "activated"         -> switched and the receipt is durable
    # "already_activated" -> same id + same predecessor + same manifest as a
    #                        stored receipt; the block stream is not read and
    #                        the current deployment is not rolled back
    print(status, "active =", target.active())
    break
```

The target side can also be driven directly by a custom transport:

```python
# manifest: {artifact_name: (size, sha256_of_full_bytes)}
# blocks:   an iterable of (name, bytes); names may interleave, same-name
#           chunks concatenate in order, each chunk is 1..65536 bytes, and a
#           zero-byte artifact is declared in the manifest with no blocks.
status = target.install(release_id, expected_active, manifest, blocks)
# -> "activated" | "already_activated" | "conflict"; ValueError on bad identity,
#    manifest or content; exceptions while reading blocks (e.g. OSError) propagate.
```

Contract details:

- `release_limit` is 1 byte–4 MiB; a delivery lists at most four artifacts,
  each at most the CI per-artifact limit of 1 MiB, with valid
  `artifact_checks` names (`^[A-Za-z0-9_-]{1,32}$`), and total size at most
  `release_limit`. Zero-byte artifacts are supported. Release ids use the
  same alphabet and length.
- The caller reserves `byte_budget >= 3 * release_limit` for the gate and
  keeps every CI run's old and new generations within `release_limit`; the
  sender's `work` and target's `root` are private directories never inside the
  CI `store`. Sender artifact bytes exist only under `store/payload/` (the
  gate's) or `work/payload/`, including temp copies; each tree's ordinary
  files are summed by `st_size` and deduped by `(device, inode)`, staying
  within `byte_budget` and `release_limit` respectively.
- Each `work` has at most one pending delivery and is used by serialized
  calls; `begin` is serialized with CI runs on the same store, while an
  `advance` transfer reads only `work/payload` and never takes the CI batch
  lock, so a started transfer does not block the CI entry point.
- A target has at most one writer (an `fcntl` lock around `install`);
  `active()` returns the current release id or `None` on an empty target, and
  `read_active(name, offset=0, size=65536)` follows `read_published`
  offset/chunk/`KeyError` semantics. Before the final pointer switch and
  after any failure, the previous deployment keeps serving reads; failed
  candidate bytes under `root/staging` are discarded. At most sixteen
  successful release receipts are kept per target within the caller's usage
  range; replays of a receipt return `already_activated` without reading
  blocks.
- After `activated`, `already_activated`, or `conflict`, `advance` ends the
  pending delivery and deletes only the sender's copies in `work/payload`;
  `OSError`/`ValueError` keep the todo for retry. State and receipts survive
  closing and reopening the directories in a new process.

A self-contained runnable demo (tiny CI generator publishing `bundle` and
`schema`, base deployment, a failing first transport, retry, lost-duplicate
replay and stale-predecessor conflict) is in `release_demo.py`:

```sh
python3 -B release_demo.py
```

The acceptance scenario — two full-`release_limit` CI generations published
while a transfer is parked after one real target block, both byte-usage
accounts checked during the runs and after the interrupt, a new-process
reopen, a same-length replaced-byte rejection, a committed release with a
lost answer followed by a `hotfix` deployment and `already_activated` replay,
and a stale-predecessor `conflict` — runs via
`python3 -B -m unittest test_artifact_release`.

## Connection-aware rolling rollouts with `traffic_rollout`

`artifact_release` moves one approved delivery onto one target.  A fleet of
several replicas needs one more layer: old connections keep using the current
version while new customers land on the candidate, each replica has a fixed
number of connection seats, and a new version may drop a protocol or make two
protocols contend for the same spare seat.  `traffic_rollout.TrafficRollout`
owns the in-memory admission state of the fleet (at most eight replicas, four
protocols) and drives the real `ReleaseTarget.install` for one candidate at a
time.

Every participating version declares the protocols it supports in a
`protocols` artifact: one ASCII protocol name per line, lexicographically
sorted and duplicate-free.  Replicas are given as
`{name: (ReleaseTarget, seats)}`, candidates as
`{replica: (release_id, protocols, manifest, blocks_factory)}`, and `minima`
maps each protocol to the guaranteed number of simultaneously connectable
sessions.  Already-established connections are registered through
`sessions={id: (replica, protocol)}`; the same registration is used when the
object is rebuilt in a new process, since session state stays in memory while
the activated data lives in the target directories.

```python
from pathlib import Path
from traffic_rollout import TrafficRollout

# Each target already has an active version whose `protocols` artifact lists
# the protocols it supports; candidate manifests must contain a `protocols`
# artifact whose size and SHA-256 match the declared candidate protocols.
rollout = TrafficRollout(
    replicas={
        "amber": (amber_target, 3),
        "blue":  (blue_target, 3),
        "green": (green_target, 1),
    },
    candidates={
        "amber": ("amber-new", ["v1", "v2"], amber_manifest, amber_blocks),
        "blue":  ("blue-new", ["v2"],       blue_manifest,  blue_blocks),
    },
    minima={"v1": 2, "v2": 2},
    sessions={"long-conn": ("amber", "v1")},   # sticky: stays on amber until release
)
```

Sessions are sticky and every routing decision keeps the minima *jointly*
feasible: the still-missing guaranteed connections of all protocols must be
plannable onto free seats at the same time, where one free seat backs at most
one connection.  The check is a max-flow over the protocol-to-replica graph,
so two protocols that individually look placeable but both need one replica's
last seat are treated as conflicting.

```python
replica = rollout.acquire("session-7", "v2")   # books one real seat, or None
rollout.acquire("session-7", "v2")             # repeat -> the same replica
rollout.acquire("session-7", "v1")             # ValueError: id cannot switch protocol
rollout.release("session-7")                   # unknown ids are no-ops
```

`advance()` installs one candidate per call and returns
`("installed", replica)`, `("blocked", None)` or `("complete", None)`.  A
replica is only selected when the minima stay feasible both while its intake
narrows to the protocols shared with the candidate (removed protocols stop
taking new sessions immediately) and after the switch, and when every session
already pinned to it remains supported.  A conservative `blocked` never calls
the block factory and never touches the active version.  The block stream
runs outside the routing lock, so `acquire`/`release` - including calls made
from inside the block factory or its iterator - keep completing while bytes
are flowing.  A mid-stream `OSError` or a content `ValueError` propagates, the
replica returns to normal admission on its still-active version, and the same
candidate retries from block zero.

```python
while True:
    try:
        verdict = rollout.advance()
    except OSError as exc:
        # Slow or interrupted download: nothing switched; retry later while
        # the other replicas keep accepting and leaving connections.
        log.warning("transfer interrupted, will retry: %s", exc)
        continue
    if verdict == ("complete", None):
        break
    if verdict == ("blocked", None):
        # No safe move right now (for example a pinned session uses a protocol
        # the candidate removes).  Wait for sessions to leave, then retry.
        time.sleep(backoff())
        continue
    # ("installed", replica): the target's active id really switched.
```

Invalid configuration, over-capacity or protocol-mismatched session
registration, and an initial state that cannot meet the minima raise
`ValueError` before any transfer starts or any active version changes.
Boolean values are rejected wherever an integer is required.  A candidate id
that is already active with the same version is treated as installed without
invoking its block factory.

A self-contained runnable example (sticky session registration, a
`blocked` answer that takes no blocks, a mid-delivery `OSError` followed by a
fresh retry, and the final minima refill) is in `rollout_demo.py`:

```sh
python3 -B rollout_demo.py
```

The acceptance scenarios - the full amber/blue/green narrative with a real
interrupted transfer, concurrent routing from another thread while the block
stream is parked, both conservative `blocked` decisions (a pinned removed
protocol and two protocols contending for one seat), and rejected content
that retries successfully - run via
`python3 -B -m unittest test_traffic_rollout`.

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


