"""In-process side of managed :mod:`impact` runs.

A managed check process binds a :class:`ManagedContext` at startup and calls
:func:`delegate` from its main thread to ask the runner process (its
ancestor) to start another managed script.  The runner stays the only
process that spawns managed scripts, so delegation never goes through the
``subprocess.Popen`` audit event and a script that exits early still leaves
its accepted descendants supervised by the runner.
"""
import json
import socket
import threading
import time
from pathlib import Path, PurePosixPath

MAX_DELEGATES = 32
MAX_DEPTH = 8
MAX_PATH_BYTES = 240

_CONTEXT = None


class ManagedContext:
    """Process-local binding for one managed script invocation."""

    def __init__(self, project, sock_name, deadline, depth, result_path, script):
        self.project = Path(project)
        self.sock_name = sock_name
        self.deadline = float(deadline)
        self.depth = int(depth)
        self.result_path = result_path
        self.script = script
        self.accepted = 0
        self.incomplete = False
        self.poisoned = False


def bind(project, sock_name, deadline, depth, result_path, script):
    global _CONTEXT
    _CONTEXT = ManagedContext(project, sock_name, deadline, depth, result_path, script)
    return _CONTEXT


def validate_path(project, path):
    """Validate a canonical project-relative ``.py`` delegation path."""
    if not isinstance(path, str):
        raise ValueError('delegation path must be a string')
    if len(path.encode('utf-8')) > MAX_PATH_BYTES:
        raise ValueError(f'delegation path exceeds {MAX_PATH_BYTES} UTF-8 bytes: {path}')
    parsed = PurePosixPath(path)
    if (parsed.is_absolute() or not parsed.parts or '..' in parsed.parts
            or parsed.as_posix() != path or not path.endswith('.py')):
        raise ValueError(f'delegation path must be a normalized project-relative .py path: {path}')
    resolved = (Path(project) / path).resolve()
    if not resolved.is_relative_to(Path(project)) or not resolved.is_file():
        raise ValueError(f'delegation path does not name a file inside the project: {path}')
    return path


def delegate(path):
    """Ask the managed runner to execute ``path`` after this script returns.

    Returns ``None`` once the request is accepted; it never waits for the
    delegated script to finish.  Invalid or over-limit requests raise
    :class:`ValueError` and poison the associated root even when the calling
    script catches the exception.  Calling this outside a managed process
    raises :class:`RuntimeError`.
    """
    ctx = _CONTEXT
    if ctx is None:
        raise RuntimeError('delegate is only available inside a managed check process')
    if threading.current_thread() is not threading.main_thread():
        ctx.poisoned = True
        raise ValueError('delegate may only be called from the main thread')
    try:
        validate_path(ctx.project, path)
    except ValueError:
        ctx.poisoned = True
        raise
    if ctx.depth >= MAX_DEPTH:
        ctx.poisoned = True
        raise ValueError(f'delegation depth may not exceed {MAX_DEPTH} (root is depth 0)')
    if ctx.accepted >= MAX_DELEGATES:
        ctx.poisoned = True
        raise ValueError(f'at most {MAX_DELEGATES} delegations are accepted per root')
    if time.monotonic() >= ctx.deadline:
        ctx.poisoned = True
        raise ValueError('the five-second tree deadline has passed; no new managed script can start')
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
            conn.connect(b'\x00' + ctx.sock_name.encode('ascii'))
            conn.sendall((json.dumps({'op': 'delegate', 'path': path}) + '\n').encode('utf-8'))
            conn.shutdown(socket.SHUT_WR)
            chunks = []
            while True:
                chunk = conn.recv(65536)
                if not chunk:
                    break
                chunks.append(chunk)
            reply = json.loads(b''.join(chunks).decode('utf-8'))
    except (OSError, ValueError) as exc:
        # Losing the runner tears the whole tree down anyway; poison this
        # process as well so a caught failure still fails the root.
        ctx.poisoned = True
        raise RuntimeError('managed runner is unavailable') from exc
    if reply.get('status') != 'ok':
        ctx.poisoned = True
        raise ValueError(reply.get('reason', 'delegation rejected'))
    ctx.accepted += 1
    return None
