"""Connection-aware rolling rollouts on top of :class:`ReleaseTarget`.

A :class:`TrafficRollout` owns the in-memory admission state of a small fleet
of replicas (at most eight).  Each replica pairs a persistent
:class:`~artifact_release.ReleaseTarget` with a fixed number of connection
seats; every participating version declares the protocols it supports in its
``protocols`` artifact (one ASCII protocol name per line, lexicographically
sorted, no duplicates).

Sessions are sticky: :meth:`TrafficRollout.acquire` books a real seat on one
replica and the same session stays on that replica until ``release``.  Every
routing decision keeps the configured per-protocol minima feasible: the still
missing guaranteed connections of *all* protocols must be simultaneously
plannable onto the free seats of replicas currently admitting those
protocols, where one free seat backs at most one connection.  The check is a
max-flow on the protocol-to-replica bipartite graph, so two protocols that
both only fit on one remaining seat are correctly treated as conflicting.

:meth:`TrafficRollout.advance` installs one candidate per call through the
real ``ReleaseTarget.install``.  A replica is only selected when installation
stays safe while its intake narrows to the protocols shared by the old and
new versions for the transfer (a candidate sharing no protocol pauses all
intake); when that narrower view cannot keep the minima feasible, the
conservative ``blocked`` answer is allowed and no block is ever taken.  While
a transfer is in flight the updating replica may keep admitting those shared
protocols; protocols the candidate removes stop receiving new sessions
immediately.  The block stream runs outside the routing lock, so
``acquire``/``release`` calls - including ones made from inside the block
factory or its iterator - still complete during transfer.

Only the standard library plus the sibling :mod:`artifact_release` /
:mod:`artifact_checks` modules are used.
"""
from __future__ import annotations

import hashlib
import threading
from collections.abc import Mapping

try:  # Same directory as artifact_release in the supported checkout layout.
    from artifact_checks import NAME_RE
    from artifact_release import (
        ACTIVATED,
        ALREADY_ACTIVATED,
        ReleaseTarget,
        _normalize_manifest,
    )
except ImportError:  # pragma: no cover - unusual import path bootstrap
    import os
    import sys

    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from artifact_checks import NAME_RE
    from artifact_release import (
        ACTIVATED,
        ALREADY_ACTIVATED,
        ReleaseTarget,
        _normalize_manifest,
    )

MAX_REPLICAS = 8
MAX_PROTOCOLS = 4
MIN_SEATS = 1
MAX_SEATS = 32
MIN_GUARANTEE = 0
MAX_GUARANTEE = 32
PROTOCOLS_ARTIFACT = 'protocols'

INSTALLED = 'installed'
BLOCKED = 'blocked'
COMPLETE = 'complete'

__all__ = ['TrafficRollout', 'INSTALLED', 'BLOCKED', 'COMPLETE']


def _check_name(value, label):
    if not isinstance(value, str) or NAME_RE.fullmatch(value) is None:
        raise ValueError(
            f'invalid {label}: {value!r}; expected 1-32 ASCII letters, digits, '
            'underscores or hyphens')
    return value


def _check_int(value, label, lower, upper):
    if isinstance(value, bool) or not isinstance(value, int) or not lower <= value <= upper:
        raise ValueError(f'{label} must be an integer between {lower} and {upper}')
    return value


def canonical_protocols_bytes(protocols):
    """Return the canonical ``protocols`` artifact bytes for a name sequence."""
    ordered = sorted(protocols)
    return b''.join(f'{name}\n'.encode('ascii') for name in ordered)


def read_version_protocols(target):
    """Parse the active ``protocols`` artifact of ``target``.

    Returns a ``frozenset`` of protocol names.  The artifact must be non-empty
    ASCII text holding one name per line, lexicographically sorted and without
    duplicates.
    """
    chunks = []
    offset = 0
    while True:
        chunk = target.read_active(PROTOCOLS_ARTIFACT, offset, 65536)
        if not chunk:
            break
        chunks.append(chunk)
        offset += len(chunk)
    data = b''.join(chunks)
    if not data or not data.endswith(b'\n'):
        raise ValueError(
            f"active {PROTOCOLS_ARTIFACT!r} artifact must list one protocol name per line")
    names = []
    for raw in data[:-1].split(b'\n'):
        if not raw:
            raise ValueError(f"empty protocol name in active {PROTOCOLS_ARTIFACT!r} artifact")
        try:
            name = raw.decode('ascii')
        except UnicodeDecodeError as exc:
            raise ValueError(f'protocol names must be ASCII text: {raw!r}') from exc
        if NAME_RE.fullmatch(name) is None:
            raise ValueError(f'invalid active protocol name: {name!r}')
        names.append(name)
    if names != sorted(names) or len(set(names)) != len(names):
        raise ValueError(
            f"active {PROTOCOLS_ARTIFACT!r} artifact must be sorted and duplicate-free")
    return frozenset(names)


def _demands_feasible(demands, free_seats, admittance):
    """Max-flow test for simultaneously placing all protocol demands.

    ``demands`` maps a protocol to the still-missing guaranteed connections,
    ``free_seats`` maps a replica to its currently unoccupied seats, and
    ``admittance`` maps a replica to the protocols it currently accepts.  A
    seat can back at most one connection, so shared-capacity conflicts (two
    protocols competing for one last seat) fail here even when each protocol
    alone looks placeable.
    """
    total_demand = sum(demands.values())
    if total_demand == 0:
        return True
    protos = [name for name, amount in demands.items() if amount > 0]
    reps = [name for name, seats in free_seats.items() if seats > 0]
    if not reps:
        return False

    source = 0
    sink = 1 + len(protos) + len(reps)
    size = sink + 1
    capacity = [[0] * size for _ in range(size)]
    proto_node = {name: 1 + i for i, name in enumerate(protos)}
    replica_node = {name: 1 + len(protos) + i for i, name in enumerate(reps)}

    for name in protos:
        capacity[source][proto_node[name]] = demands[name]
    for name in reps:
        capacity[replica_node[name]][sink] = free_seats[name]
        for proto in admittance[name]:
            node = proto_node.get(proto)
            if node is not None:
                capacity[node][replica_node[name]] = total_demand

    flow = 0
    while True:
        parent = [-1] * size
        parent[source] = source
        queue = [source]
        for current in queue:
            for nxt in range(size):
                if parent[nxt] < 0 and capacity[current][nxt] > 0:
                    parent[nxt] = current
                    queue.append(nxt)
        if parent[sink] < 0:
            break
        augment = total_demand
        node = sink
        while node != source:
            prev = parent[node]
            augment = min(augment, capacity[prev][node])
            node = prev
        node = sink
        while node != source:
            prev = parent[node]
            capacity[prev][node] -= augment
            capacity[node][prev] += augment
            node = prev
        flow += augment
    return flow == total_demand


class TrafficRollout:
    """Route sticky connections while rolling candidate versions across replicas.
    """

    def __init__(self, replicas, candidates, minima, *, sessions=None):
        self._lock = threading.RLock()
        self._minima = self._validate_minima(minima)
        self._replicas = self._validate_replicas(replicas)
        self._sessions = {}
        self._candidates = self._validate_candidates(candidates)
        self._updating = None
        self._validate_sessions(sessions)
        # The starting fleet must already be able to honor every minimum;
        # nothing may be constructed in a state that cannot serve its guarantees.
        if not self._feasible_locked():
            raise ValueError('initial sessions and seats cannot satisfy the protocol minima')

    # ------------------------------------------------------------------
    # Construction validation
    # ------------------------------------------------------------------
    @staticmethod
    def _validate_minima(minima):
        if not isinstance(minima, Mapping) or not minima:
            raise ValueError('minima must be a non-empty mapping of protocol name to count')
        if len(minima) > MAX_PROTOCOLS:
            raise ValueError(f'at most {MAX_PROTOCOLS} protocols are supported')
        normalized = {}
        for name, amount in minima.items():
            _check_name(name, 'protocol name')
            _check_int(amount, f'minima[{name!r}]', MIN_GUARANTEE, MAX_GUARANTEE)
            normalized[name] = amount
        return normalized

    def _validate_replicas(self, replicas):
        if not isinstance(replicas, Mapping) or not replicas:
            raise ValueError('replicas must be a non-empty mapping of name to (target, seats)')
        if len(replicas) > MAX_REPLICAS:
            raise ValueError(f'at most {MAX_REPLICAS} replicas are supported')
        normalized = {}
        seen_roots = set()
        for name, entry in replicas.items():
            _check_name(name, 'replica name')
            if not isinstance(entry, (tuple, list)) or len(entry) != 2:
                raise ValueError(
                    f'replica {name!r} must map to a (ReleaseTarget, seats) pair')
            target, seats = entry
            if not isinstance(target, ReleaseTarget):
                raise ValueError(f'replica {name!r} target must be a ReleaseTarget instance')
            _check_int(seats, f'replica {name!r} seats', MIN_SEATS, MAX_SEATS)
            root = str(target.root)
            if root in seen_roots:
                raise ValueError(f'replica {name!r} reuses target directory {root}')
            seen_roots.add(root)
            if target.active() is None:
                raise ValueError(f'replica {name!r} has no active version to roll from')
            protocols = read_version_protocols(target)
            unknown = protocols.difference(self._minima)
            if unknown:
                raise ValueError(
                    f'replica {name!r} active version supports protocols outside minima: '
                    f'{sorted(unknown)}')
            normalized[name] = {
                'target': target,
                'seats': seats,
                'protocols': protocols,
            }
        return normalized

    def _validate_candidates(self, candidates):
        if not isinstance(candidates, Mapping):
            raise ValueError('candidates must be a mapping of replica name to candidate tuple')
        normalized = {}
        for name, entry in candidates.items():
            _check_name(name, 'candidate replica name')
            if name not in self._replicas:
                raise ValueError(f'candidate for unknown replica {name!r}')
            if not isinstance(entry, (tuple, list)) or len(entry) != 4:
                raise ValueError(
                    f'candidate for {name!r} must be a '
                    '(release_id, protocols, manifest, blocks_factory) tuple')
            release_id, protocols, manifest, blocks_factory = entry
            _check_name(release_id, 'candidate release id')
            if not isinstance(protocols, (list, tuple)) or isinstance(protocols, str):
                raise ValueError(f'candidate {name!r} protocols must be a sequence of names')
            if not protocols:
                raise ValueError(f'candidate {name!r} must support at least one protocol')
            if len(protocols) > MAX_PROTOCOLS or len(set(protocols)) != len(protocols):
                raise ValueError(
                    f'candidate {name!r} protocols must be unique and at most {MAX_PROTOCOLS}')
            candidate_set = set()
            for proto in protocols:
                _check_name(proto, 'candidate protocol name')
                if proto not in self._minima:
                    raise ValueError(
                        f'candidate {name!r} protocol {proto!r} is not covered by minima')
                candidate_set.add(proto)
            if not callable(blocks_factory):
                raise ValueError(f'candidate {name!r} blocks_factory must be callable')

            target = self._replicas[name]['target']
            bound = _normalize_manifest(manifest, target.release_limit)
            if PROTOCOLS_ARTIFACT not in bound:
                raise ValueError(
                    f'candidate {name!r} manifest must declare the {PROTOCOLS_ARTIFACT!r} '
                    'artifact')
            canonical = canonical_protocols_bytes(candidate_set)
            expected = (len(canonical), hashlib.sha256(canonical).hexdigest())
            if bound[PROTOCOLS_ARTIFACT] != expected:
                raise ValueError(
                    f'candidate {name!r} protocols do not match the size and SHA-256 of its '
                    f'{PROTOCOLS_ARTIFACT!r} manifest entry')

            already = target.active() == release_id
            if already:
                # The caller guarantees the version is identical; verify the
                # active artifact really matches this candidate and treat the
                # candidate as installed without touching the block factory.
                if read_version_protocols(target) != candidate_set:
                    raise ValueError(
                        f'candidate {name!r} id {release_id!r} is active but its protocols '
                        'disagree with the candidate declaration')
            normalized[name] = {
                'release_id': release_id,
                'protocols': frozenset(candidate_set),
                'manifest': bound,
                'blocks_factory': blocks_factory,
                'state': 'done' if already else 'pending',
            }
        return normalized

    def _validate_sessions(self, sessions):
        if sessions is None:
            return
        if not isinstance(sessions, Mapping):
            raise ValueError('sessions must be a mapping of session id to (replica, protocol)')
        per_replica = {name: 0 for name in self._replicas}
        total_seats = sum(rep['seats'] for rep in self._replicas.values())
        if len(sessions) > total_seats:
            raise ValueError('registered sessions exceed the sum of replica seats')
        for session_id, entry in sessions.items():
            _check_name(session_id, 'session id')
            if not isinstance(entry, (tuple, list)) or len(entry) != 2:
                raise ValueError(
                    f'session {session_id!r} must map to a (replica name, protocol name) pair')
            replica_name, protocol = entry
            _check_name(replica_name, 'session replica name')
            _check_name(protocol, 'session protocol name')
            if replica_name not in self._replicas:
                raise ValueError(
                    f'session {session_id!r} references unknown replica '
                    f'{replica_name!r}')
            if protocol not in self._minima:
                raise ValueError(
                    f'session {session_id!r} uses protocol {protocol!r} '
                    'outside minima')
            if protocol not in self._replicas[replica_name]['protocols']:
                raise ValueError(
                    f'session {session_id!r} protocol {protocol!r} is not supported by the '
                    f'active version of replica {replica_name!r}')
            per_replica[replica_name] += 1
            if per_replica[replica_name] > self._replicas[replica_name]['seats']:
                raise ValueError(
                    f'replica {replica_name!r} has more registered sessions than seats')
            self._sessions[session_id] = (replica_name, protocol)

    # ------------------------------------------------------------------
    # Routing state
    # ------------------------------------------------------------------
    def _admittance_locked(self):
        """Protocols each replica currently accepts new sessions for."""
        admittance = {}
        for name, replica in self._replicas.items():
            if self._updating == name:
                # The transfer keeps the old deployment alive until the atomic
                # switch, so shared protocols may keep taking sessions; removed
                # protocols stop immediately and brand-new ones wait for switch.
                admittance[name] = replica['protocols'] & self._candidates[name]['protocols']
            else:
                admittance[name] = replica['protocols']
        return admittance

    def _feasible_locked(self, extra=None):
        """Return whether all minima remain simultaneously satisfiable.

        ``extra`` is an optional ``(replica, protocol)`` session treated as
        already booked on top of the registered sessions.
        """
        admittance = self._admittance_locked()
        session_count = {name: 0 for name in self._replicas}
        supported = {proto: 0 for proto in self._minima}
        for replica_name, session_protocol in self._sessions.values():
            session_count[replica_name] += 1
            if session_protocol in admittance[replica_name]:
                supported[session_protocol] += 1
        if extra is not None:
            replica_name, extra_protocol = extra
            session_count[replica_name] += 1
            if extra_protocol in admittance[replica_name]:
                supported[extra_protocol] += 1

        demands = {
            proto: max(0, amount - supported[proto])
            for proto, amount in self._minima.items()
        }
        free_seats = {
            name: replica['seats'] - session_count[name]
            for name, replica in self._replicas.items()
        }
        if any(free < 0 for free in free_seats.values()):
            return False
        return _demands_feasible(demands, free_seats, admittance)

    # ------------------------------------------------------------------
    # Public session API
    # ------------------------------------------------------------------
    def acquire(self, session_id, protocol):
        """Book one seat for ``session_id`` and return the chosen replica.

        A repeated request for an active session returns its original replica
        when the protocol matches and raises :class:`ValueError` otherwise.
        When no seat can be assigned without breaking the protocol minima the
        call returns ``None``; if any safe choice exists it always succeeds.
        """
        _check_name(session_id, 'session id')
        _check_name(protocol, 'protocol name')
        if protocol not in self._minima:
            raise ValueError(f'unknown protocol {protocol!r}; it is not declared in minima')
        with self._lock:
            existing = self._sessions.get(session_id)
            if existing is not None:
                replica_name, existing_protocol = existing
                if existing_protocol != protocol:
                    raise ValueError(
                        f'session {session_id!r} already runs {existing_protocol!r} and cannot '
                        f'switch to {protocol!r}')
                return replica_name

            admittance = self._admittance_locked()
            for name, replica in self._replicas.items():
                if protocol not in admittance[name]:
                    continue
                used = sum(1 for owner, _ in self._sessions.values() if owner == name)
                if used >= replica['seats']:
                    continue
                if not self._feasible_locked(extra=(name, protocol)):
                    continue
                self._sessions[session_id] = (name, protocol)
                return name
            return None

    def release(self, session_id):
        """Release a previously acquired session; unknown ids are no-ops."""
        _check_name(session_id, 'session id')
        with self._lock:
            self._sessions.pop(session_id, None)
            return None

    # ------------------------------------------------------------------
    # Rolling installation
    # ------------------------------------------------------------------
    def advance(self):
        """Attempt one rolling step.

        Returns ``('installed', replica_name)``, ``('blocked', None)`` or
        ``('complete', None)``.  A replica is only chosen when installation
        stays safe under the transfer-time admission view (only protocols
        shared with the candidate keep taking sessions); the conservative
        ``blocked`` result never calls the block factory or touches the active
        version.  Transport failures (``OSError``) and rejected content
        (``ValueError``) propagate after the replica returns to normal
        admission on its still-active version, keeping every session issued
        during the attempt.
        """
        with self._lock:
            if self._updating is not None:
                raise RuntimeError('another advance() transfer is still in progress')
            pending = [name for name, candidate in self._candidates.items()
                       if candidate['state'] == 'pending']
            if not pending:
                return (COMPLETE, None)

            safe = self._safe_pending_locked()
            if not safe:
                # Conservative stop: no block factory call, no active-version
                # touch, and the fleet keeps serving on the current versions.
                return (BLOCKED, None)
            chosen = safe[0]

            candidate = self._candidates[chosen]
            target = self._replicas[chosen]['target']
            expected_active = target.active()
            # Switch the routing view before releasing the lock so concurrent
            # acquisitions observe the transfer-time admission rules.
            self._updating = chosen
            factory = candidate['blocks_factory']
            manifest = candidate['manifest']
            release_id = candidate['release_id']

        # The transfer itself runs without the routing lock: the block stream
        # may synchronously drive acquire()/release() on this same object.
        try:
            blocks = factory()
            status = target.install(release_id, expected_active, manifest, blocks)
        except BaseException:
            with self._lock:
                self._updating = None
            raise

        with self._lock:
            self._updating = None
            success_statuses = (ACTIVATED, ALREADY_ACTIVATED)
            if status not in success_statuses or target.active() != release_id:
                # Under the documented single-writer contract this cannot
                # happen; an unexpected external write is out of scope.
                raise RuntimeError(
                    f'replica {chosen!r} install returned {status!r} without activating '
                    f'{release_id!r}')
            active_protocols = read_version_protocols(target)
            if active_protocols != candidate['protocols']:
                raise RuntimeError(
                    f'replica {chosen!r} activated protocols do not match its candidate')
            # Every session still on the replica must remain supported; the
            # pre-install safety gate plus transfer-time admission guarantee
            # this, re-check it as an invariant before publishing the view.
            for session_id, (owner, protocol) in self._sessions.items():
                if owner == chosen and protocol not in active_protocols:
                    raise RuntimeError(
                        f'session {session_id!r} lost protocol {protocol!r} on replica {chosen!r}')
            self._replicas[chosen]['protocols'] = active_protocols
            candidate['state'] = 'done'
        return (INSTALLED, chosen)

    def _safe_pending_locked(self):
        """Return the pending replicas safe to install, in selection order."""
        return [name for name, candidate in self._candidates.items()
                if candidate['state'] == 'pending' and self._install_safe_locked(name)]

    def _install_safe_locked(self, name):
        """Safety gate for updating replica ``name``.

        The transfer keeps the old deployment serving existing sessions while
        the replica only accepts protocols shared by both versions (removed
        protocols stop receiving new sessions automatically because they leave
        the intersection); a candidate sharing no protocol with the active
        version therefore pauses all intake here.  Both the transfer-time view
        and the post-switch view must keep every minimum feasible.
        """
        candidate = self._candidates[name]
        candidate_protocols = candidate['protocols']
        # Sessions already pinned to this replica must survive the switch.
        for owner, protocol in self._sessions.values():
            if owner == name and protocol not in candidate_protocols:
                return False

        current_admittance = self._admittance_locked()
        shared = self._replicas[name]['protocols'] & candidate_protocols
        during = dict(current_admittance)
        during[name] = shared
        if not self._feasible_with_admittance_locked(during):
            return False

        # After the switch the replica admits the candidate protocols; its
        # sessions do not move, so re-check the post-install view as well.
        after = dict(current_admittance)
        after[name] = candidate_protocols
        return self._feasible_with_admittance_locked(after)

    def _feasible_with_admittance_locked(self, admittance):
        session_count = {name: 0 for name in self._replicas}
        supported = {proto: 0 for proto in self._minima}
        for replica_name, protocol in self._sessions.values():
            session_count[replica_name] += 1
            if protocol in admittance[replica_name]:
                supported[protocol] += 1
        demands = {
            proto: max(0, amount - supported[proto])
            for proto, amount in self._minima.items()
        }
        free_seats = {
            name: replica['seats'] - session_count[name]
            for name, replica in self._replicas.items()
        }
        return _demands_feasible(demands, free_seats, admittance)
