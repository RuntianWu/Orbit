"""Talking to `orbit-runner` on a host: transports (ssh, local) and a typed wrapper of every CLI command.

docs/UNATTENDED.md section 5.4.2 (the contract), 4.3 (the CLI it wraps) and 10.4 (nothing sensitive in argv).

Two layers:

* `Transport` moves bytes. `SshTransport` sends ONE bash script on ssh's stdin per call (the payload is base64 inside the
  script, so neither a task nor a secret is ever in argv or `ps`); `LocalTransport` runs the runner as a subprocess (tests and
  host kind "local"). Both return a `Reply(rc, out, err)` and never interpret it.
* `RunnerClient` knows the CLI: it builds the argument list of every command, sends free text on stdin, parses the envelope
  of 4.3.1 and turns an error envelope into `RunnerError` and a dead or unusable transport into `TransportError`.

Conventions other modules rely on:

* `RunnerClient.tail` returns the event lines VERBATIM, each with its terminating newline, so `b"".join(lines)` is exactly the
  stream between the cursor's `from` and `to` (when `gap` is false) and can be handed to `runs_history.activity_lines`.
* A ctl call that the supervisor did not acknowledge within `--wait` (runner exit 9, code `pending`) is NOT an error: `ctl`
  returns `{"ctl_id": <op id>, "applied": False, "queued": True, "pending": True}`.
* `Transport.reset(host)` drops a shared ssh connection that went stale (no-op for `LocalTransport`).
"""
from __future__ import annotations

import base64
import collections
import hashlib
import json
import logging
import os
import re
import subprocess
import sys
import tempfile
import threading
import time
from typing import Callable, Deque, Dict, List, NamedTuple, Optional, Tuple, Union

import ssh_remote  # only base_opts, reset_master and valid_host are used (section 5.1)

log = logging.getLogger("orbit.runs.client")

# The oldest runner protocol Orbit speaks; `ensure` redeploys a runner whose `proto` is below this.
MIN_PROTO = 1
# One argument on the runner's command line: only these characters (free text always travels on stdin).
ARG_RE = re.compile(r"^[A-Za-z0-9._:/=,+-]+$")
# `Transport.put` target, relative to $ORBIT_HOME: no leading slash, no `..` segment.
REL_PATH_RE = re.compile(r"^[A-Za-z0-9._/-]{1,120}$")
# ctl kinds and the CLI verb each one uses (5.4.2 `ctl`).
CTL_VERBS = {"interrupt": "interrupt", "stop": "stop", "extend": "extend", "pause": "pause", "resume": "resume", "set": "set",
             "set_permission_mode": "set-mode", "compact": "compact", "wake": "wake", "retry_approval": "retry-approval"}
# `RunnerClient.stop(how=...)` is a `Runs` argument; `ctl("stop", how=...)` takes "graceful" | "finish" | "now".

RUN_ID_RE = re.compile(r"^r_[0-9a-f]{8}$")
_MODES = ("plan", "default", "dontAsk", "acceptEdits", "auto", "bypassPermissions")   # run_text.MODES (not imported: this module stays standalone)
_ORBIT_HOME_RE = re.compile(r"^[A-Za-z0-9._/-]*$")
_PYTHON_RE = re.compile(r"^[A-Za-z0-9._/+-]{1,120}$")
_MAX_NEW_CONNECTIONS = 4          # per host per minute (5.4.2)
_BUDGET_WINDOW_S = 60.0
_ERR_CLIP = 4000


class TransportError(Exception):
    """The call did not reach the runner or came back unusable (rc 255/124, unparsable output)."""
    kind: str          # "unreachable" | "timeout" | "mux" | "local"
    retryable: bool
    detail: str        # the raw tail of ssh's stderr: for a local debug log only. `str(e)` is a fixed phrase (10.13): the ssh alias, the account
                       # name, host names and paths in that tail must never be pushed, put in a chat, a timeline or an API reply.

    def __init__(self, message: str = "", kind: str = "unreachable", retryable: bool = True, detail: str = ""):
        super().__init__(message)
        self.kind = kind
        self.retryable = retryable
        self.detail = detail


class RunnerError(Exception):
    """An error envelope of the runner (4.3.1): `{"ok": false, "error": {code, message, retryable, hint}}`, plus the exit code."""
    code: str
    message: str
    exit: int
    retryable: bool
    hint: str

    def __init__(self, code: str = "internal", message: str = "", exit: int = 1, retryable: bool = False, hint: str = "",
                 data: Optional[dict] = None, detail: str = ""):
        super().__init__("%s: %s" % (code, message))
        self.detail = detail        # stderr of a failed install and the like: a local debug log only, never in `message`
        self.code = code
        self.message = message
        self.exit = exit
        self.retryable = retryable
        self.hint = hint
        self.data = data or {}      # the envelope's "data" when it carried one (e.g. a `pending` ctl reply)


class Reply(NamedTuple):
    rc: int
    out: bytes
    err: str


# ---- shared helpers --------------------------------------------------------------------------------------------

def _check_args(args) -> List[str]:
    """Every argument must be a token of [A-Za-z0-9._:/=,+-]; anything else never reaches a shell (TransportError "local")."""
    out = []
    for a in args:
        s = a if isinstance(a, str) else str(a)
        if not ARG_RE.match(s):
            raise TransportError("an argument contains characters that may not travel on the command line (free text goes on stdin)",
                                 kind="local", retryable=False)
        out.append(s)
    return out


def _check_rel_path(rel_path) -> str:
    if (not isinstance(rel_path, str) or not REL_PATH_RE.match(rel_path) or rel_path.startswith("/") or rel_path.endswith("/")
            or any(seg in ("", ".", "..") for seg in rel_path.split("/"))):
        raise TransportError("not a valid path inside the Orbit home", kind="local", retryable=False)
    return rel_path


def _check_mode(mode) -> int:
    if not isinstance(mode, int) or isinstance(mode, bool) or mode < 0 or mode > 0o777:
        raise TransportError("not a valid file mode", kind="local", retryable=False)
    return mode


def _alias(host: dict) -> str:
    alias = (host or {}).get("ssh")
    if not ssh_remote.valid_host(alias) or str(alias).startswith("-"):
        raise TransportError("this host has no usable ssh alias", kind="local", retryable=False)
    return alias


def _home_expr(host: dict) -> str:
    """The shell text (inside double quotes) that sets ORBIT_HOME: `$HOME/.orbit` by default, `~/x` turned into `$HOME/x`."""
    raw = (host or {}).get("orbit_home") or "~/.orbit"
    if not isinstance(raw, str) or len(raw) > 300:
        raise TransportError("not a valid orbit_home", kind="local", retryable=False)
    if raw == "~":
        return "$HOME"
    if raw.startswith("~/"):
        rest = raw[2:]
        base = "$HOME/"
    elif raw.startswith("/"):
        rest = raw
        base = ""
    else:
        raise TransportError("orbit_home must be absolute or start with ~/", kind="local", retryable=False)
    if not _ORBIT_HOME_RE.match(rest) or any(seg == ".." for seg in rest.split("/")):
        raise TransportError("not a valid orbit_home", kind="local", retryable=False)
    return base + rest


def _python_word(host: dict) -> str:
    py = (host or {}).get("python") or "python3"
    if not isinstance(py, str) or not _PYTHON_RE.match(py) or py.startswith("-"):
        raise TransportError("not a valid python command", kind="local", retryable=False)
    return py


def _guard_envelope(code: str, message: str, hint: str) -> str:
    """A shell-safe (single-quoted) error envelope the call script prints itself when it cannot reach the runner."""
    env = {"ok": False, "v": 1, "now": 0, "host": "",
           "error": {"code": code, "message": message, "retryable": False, "hint": hint}}
    text = json.dumps(env, separators=(",", ":"))
    assert "'" not in text
    return "'" + text + "'"


_GUARD_ENV_PY = _guard_envelope("env", "python is not available on this host", "Set the python path in the host profile.")
_GUARD_ENV_B64 = _guard_envelope("env", "base64 is not available on this host", "Install coreutils or set up the host by hand.")
_GUARD_MISSING = _guard_envelope("runner_missing", "orbit-runner is not installed on this host", "Orbit installs it when you set the host up.")


def _clip_err(b) -> str:
    if isinstance(b, bytes):
        b = b.decode("utf-8", "replace")
    return (b or "")[-_ERR_CLIP:]


# ---- transports ------------------------------------------------------------------------------------------------

class Transport:
    """Interface: how bytes reach a host. `host` is a host profile dict (5.2.1)."""

    def call(self, host: dict, args: list, stdin: bytes = b"", timeout: float = 30, retry: bool = False) -> Reply:
        """Run `orbit-runner <args>` on the host with `stdin`. Args match ARG_RE. See 5.4.2 for the ssh script contract."""
        raise TransportError("this transport cannot make calls", kind="local", retryable=False)

    def put(self, host: dict, rel_path: str, data: bytes, mode: int = 0o700, timeout: float = 60) -> Reply:
        """Atomically create `$ORBIT_HOME/<rel_path>` with `mode`; the only way a file reaches a host. Never retried."""
        raise TransportError("this transport cannot put files", kind="local", retryable=False)

    def reset(self, host: dict) -> None:
        """Drop a stale shared connection to the host (nothing to do for a transport without one)."""
        return None


class SshTransport(Transport):
    """One bash script on ssh's stdin per call (5.4.2): base64 stdin, guards for a missing python (`env`, exit 6) and a
    missing runner (`runner_missing`, exit 127); at most one in-flight call per host and four new connections a minute.

    `runner(argv, input_bytes, timeout) -> (rc, out_bytes, err_text)` and `master_alive(alias) -> bool` and `reset(alias)` are
    injectable so tests never start ssh."""

    def __init__(self, now: Callable = time.time, sleep: Callable = time.sleep, runner: Optional[Callable] = None,
                 master_alive: Optional[Callable] = None, reset: Optional[Callable] = None):
        self._now = now
        self._sleep = sleep
        self._runner = runner or self._subprocess
        self._master_alive = master_alive or self._ssh_master_alive
        self._reset = reset or ssh_remote.reset_master
        self._locks: Dict[str, threading.Lock] = {}
        self._starts: Dict[str, Deque[float]] = {}
        self._mu = threading.Lock()

    # -- script builders -------------------------------------------------------------------------------------------
    def build_call_script(self, host: dict, args: list, stdin: bytes = b"") -> str:
        """The bash script `call` sends (RC-01 tests it through `bash -c` and `tcsh -c`)."""
        argv = _check_args(args)
        home = _home_expr(host)
        py = _python_word(host)
        stdin = stdin or b""
        lines = ["umask 077",
                 'export ORBIT_HOME="%s"' % home,
                 'PY="%s"' % py,
                 'R="$ORBIT_HOME/bin/orbit-runner"',
                 'if ! command -v "$PY" >/dev/null 2>&1; then printf \'%%s\\n\' %s; exit 6; fi' % _GUARD_ENV_PY]
        if stdin:
            lines.append("if ! command -v base64 >/dev/null 2>&1; then printf '%%s\\n' %s; exit 6; fi" % _GUARD_ENV_B64)
        lines.append('if [ ! -f "$R" ]; then printf \'%%s\\n\' %s; exit 127; fi' % _GUARD_MISSING)
        cmd = '"$PY" "$R"' + "".join(" " + a for a in argv)
        if stdin:
            b64 = base64.b64encode(stdin).decode("ascii")
            lines.append("printf %%s '%s' | base64 -d | %s" % (b64, cmd))
        else:
            # an explicit stdin: without it the runner would read the rest of THIS script from ssh's stdin
            lines.append("%s </dev/null" % cmd)
        lines.append("rc=$?")
        lines.append("exit $rc")
        return "\n".join(lines) + "\n"

    def build_put_script(self, host: dict, rel_path: str, data: bytes, mode: int = 0o700) -> str:
        """The bash script `put` sends (RC-09); raises TransportError("local") for a bad `rel_path` before building anything."""
        rel = _check_rel_path(rel_path)
        mode = _check_mode(mode)
        home = _home_expr(host)
        data = data or b""
        d = rel.rsplit("/", 1)[0] if "/" in rel else ""
        b64 = base64.b64encode(data).decode("ascii")
        body = "\n".join(b64[i:i + 76] for i in range(0, len(b64), 76))
        lines = ["set -e",
                 "umask 077",
                 'export ORBIT_HOME="%s"' % home,
                 'mkdir -p "$ORBIT_HOME%s"' % (("/" + d) if d else ""),
                 'chmod 700 "$ORBIT_HOME"',
                 't="$ORBIT_HOME/%s.tmp.$$"' % rel,
                 "trap 'rm -f \"$t\"' EXIT HUP INT TERM",
                 "base64 -d > \"$t\" <<'ORBIT_PUT_EOF'"]
        if body:
            lines.append(body)
        lines.append("ORBIT_PUT_EOF")
        lines.append('test "$(wc -c < "$t" | tr -d \' \')" = "%d"' % len(data))
        lines.append('chmod %o "$t"' % mode)
        lines.append('mv -f "$t" "$ORBIT_HOME/%s"' % rel)
        lines.append("exit 0")
        return "\n".join(lines) + "\n"

    # -- running ---------------------------------------------------------------------------------------------------
    @staticmethod
    def _subprocess(argv, input_bytes, timeout):
        try:
            r = subprocess.run(argv, input=input_bytes, capture_output=True, timeout=timeout)
        except subprocess.TimeoutExpired:
            return 124, b"", "no answer within %ss" % int(timeout)
        except OSError as e:
            return 255, b"", "could not start ssh: %s" % e
        return r.returncode, r.stdout, r.stderr.decode("utf-8", "replace")

    @staticmethod
    def _ssh_master_alive(alias: str) -> bool:
        opts = ssh_remote.base_opts(shared=True)
        cp = next((o for o in opts if o.startswith("ControlPath=")), None)
        if cp is None:
            return False
        try:
            r = subprocess.run(["ssh", "-O", "check", "-o", cp, alias], capture_output=True, timeout=8)
            return r.returncode == 0
        except (OSError, subprocess.SubprocessError):
            return False

    def _argv(self, alias: str) -> List[str]:
        return (["ssh"] + ssh_remote.base_opts(shared=True)
                + ["-o", "ForwardAgent=no", "-o", "ClearAllForwardings=yes", alias, "bash -s"])

    def _lock_for(self, alias: str) -> threading.Lock:
        with self._mu:
            lk = self._locks.get(alias)
            if lk is None:
                lk = self._locks[alias] = threading.Lock()
            return lk

    def _take_connection_slot(self, alias: str, timeout: float) -> None:
        """A call that has to open a NEW ssh connection (no live shared master) costs one of four slots a minute."""
        if self._master_alive(alias):
            return
        q = self._starts.setdefault(alias, collections.deque())
        waited = 0.0
        while True:
            t = self._now()
            while q and t - q[0] >= _BUDGET_WINDOW_S:
                q.popleft()
            if len(q) < _MAX_NEW_CONNECTIONS:
                q.append(t)
                return
            wait = max(0.05, q[0] + _BUDGET_WINDOW_S - t)
            if waited + wait > max(timeout, 1.0):
                raise TransportError("too many new connections to the host in the last minute; waiting would exceed the call's timeout",
                                     kind="unreachable", retryable=True)
            self._sleep(wait)
            waited += wait

    def _send(self, host: dict, script: str, timeout: float, retry: bool) -> Reply:
        alias = _alias(host)
        lock = self._lock_for(alias)
        if not lock.acquire(timeout=max(1.0, float(timeout))):
            raise TransportError("another call to the host is still running", kind="timeout", retryable=True)
        try:
            data = script.encode("utf-8")
            argv = self._argv(alias)
            reply = None
            for attempt in (0, 1):
                self._take_connection_slot(alias, timeout)
                rc, out, err = self._runner(argv, data, timeout)
                reply = Reply(rc, out or b"", _clip_err(err))
                broken = (rc == 255 and "mux" in reply.err.lower()) or rc == 124
                if broken and retry and attempt == 0:
                    try:
                        self._reset(alias)
                    except Exception:
                        pass
                    continue
                break
            return reply
        finally:
            lock.release()

    def call(self, host: dict, args: list, stdin: bytes = b"", timeout: float = 30, retry: bool = False) -> Reply:
        return self._send(host, self.build_call_script(host, args, stdin), timeout, retry)

    def put(self, host: dict, rel_path: str, data: bytes, mode: int = 0o700, timeout: float = 60) -> Reply:
        # never retried: a half-sent put leaves nothing behind (temp file + rename), and the caller decides what to do next
        return self._send(host, self.build_put_script(host, rel_path, data, mode), timeout, False)

    def reset(self, host: dict) -> None:
        try:
            self._reset(_alias(host))
        except Exception:
            pass


class LocalTransport(Transport):
    """Runs `python runner_path <args>` as a subprocess with ORBIT_HOME=homes[host["id"]] (tests and host kind "local")."""

    def __init__(self, homes: Union[dict, Callable], runner_path: str, python: str = sys.executable, env: Optional[dict] = None):
        self.homes = homes
        self.runner_path = runner_path
        self.python = python
        self.env = env

    def home_of(self, host: dict) -> str:
        hid = (host or {}).get("id")
        h = self.homes(hid) if callable(self.homes) else (self.homes or {}).get(hid)
        if not h:
            raise TransportError("no home folder for host %r" % (hid,), kind="local", retryable=False)
        return os.path.expanduser(str(h))

    def _environ(self, home: str) -> dict:
        env = dict(os.environ)
        if not (self.env and "ORBIT_RUN_ID" in self.env):
            env.pop("ORBIT_RUN_ID", None)       # a run's own variable must not leak into Orbit's calls
        env.update(self.env or {})
        env["ORBIT_HOME"] = home
        return env

    def call(self, host: dict, args: list, stdin: bytes = b"", timeout: float = 30, retry: bool = False) -> Reply:
        argv = _check_args(args)
        home = self.home_of(host)
        os.makedirs(home, mode=0o700, exist_ok=True)
        try:
            r = subprocess.run([self.python, self.runner_path] + argv, input=stdin or b"", capture_output=True, timeout=timeout,
                               env=self._environ(home))
        except subprocess.TimeoutExpired:
            return Reply(124, b"", "no answer within %ss" % int(timeout))
        except OSError as e:
            return Reply(127, b"", "could not start the runner: %s" % e)
        return Reply(r.returncode, r.stdout, _clip_err(r.stderr))

    def put(self, host: dict, rel_path: str, data: bytes, mode: int = 0o700, timeout: float = 60) -> Reply:
        rel = _check_rel_path(rel_path)
        mode = _check_mode(mode)
        home = self.home_of(host)
        target = os.path.join(home, rel)
        tmp = None
        try:
            os.makedirs(os.path.dirname(target), mode=0o700, exist_ok=True)
            os.chmod(home, 0o700)
            fd, tmp = tempfile.mkstemp(prefix=os.path.basename(target) + ".tmp.", dir=os.path.dirname(target))
            with os.fdopen(fd, "wb") as fh:
                fh.write(data or b"")
                fh.flush()
                os.fsync(fh.fileno())
            os.chmod(tmp, mode)
            os.replace(tmp, target)
            tmp = None
            return Reply(0, b"", "")
        except OSError as e:
            return Reply(1, b"", str(e))
        finally:
            if tmp:
                try:
                    os.unlink(tmp)
                except OSError:
                    pass


# ---- the typed client ------------------------------------------------------------------------------------------

def canonical_json(obj) -> bytes:
    """The bytes Orbit hashes and sends for a JSON document: sorted keys, compact separators, ASCII."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":")).encode("ascii")


def _sha256(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def _bare_sha(s) -> str:
    s = str(s or "").strip().lower()
    return s[7:] if s.startswith("sha256:") else s


def _dur(v, name: str) -> str:
    """A duration for the CLI: seconds (int/float) become `<n>s`; a string such as `15m` passes through."""
    if isinstance(v, bool):
        raise RunnerError("usage", "%s must be a duration" % name, exit=2)
    if isinstance(v, (int, float)):
        if v < 0:
            raise RunnerError("usage", "%s must not be negative" % name, exit=2)
        return "%ds" % int(v)
    s = str(v)
    if not re.match(r"^[0-9]+[smhd]?$", s):
        raise RunnerError("usage", "%s must look like 90, 90s, 15m, 6h or 2d" % name, exit=2)
    return s


def _rid(run_id) -> str:
    if not isinstance(run_id, str) or not RUN_ID_RE.match(run_id):
        raise RunnerError("usage", "not a run id", exit=2)
    return run_id


class RunnerClient:
    """Typed wrapper of every CLI command (4.3.2). Every method returns the envelope's `data` dict (or the shapes noted)."""

    def __init__(self, transport: Transport, runner_path: str, now=time.time):
        self.transport = transport
        self.runner_path = runner_path
        self._now = now
        self._runner_cache: Tuple[float, int, bytes, str] = (0.0, -1, b"", "")
        self._cfg_seen: Dict[str, Tuple[str, str]] = {}      # host id -> (our canonical sha, the sha the runner reported)

    # -- low level -------------------------------------------------------------------------------------------------
    @staticmethod
    def _as_stdin(stdin) -> bytes:
        if stdin is None:
            return b""
        if isinstance(stdin, (bytes, bytearray)):
            return bytes(stdin)
        if isinstance(stdin, str):
            return stdin.encode("utf-8")
        return canonical_json(stdin)

    @staticmethod
    def _parse_json_object(out: bytes) -> Optional[dict]:
        """The envelope in `out`: the whole output, else the last line that is a JSON object (a login banner may come first)."""
        text = out.decode("utf-8", "replace").strip()
        if not text:
            return None
        try:
            d = json.loads(text)
            if isinstance(d, dict):
                return d
        except ValueError:
            pass
        for ln in reversed(text.splitlines()):
            ln = ln.strip()
            if ln.startswith("{") and ln.endswith("}"):
                try:
                    d = json.loads(ln)
                except ValueError:
                    continue
                if isinstance(d, dict) and ("ok" in d or "type" in d):
                    return d
        return None

    @staticmethod
    def _transport_failure(reply: Reply) -> Optional[TransportError]:
        err = (reply.err or "").strip()
        tail = err.splitlines()[-1][:300] if err else ""
        if reply.rc == 124:
            log.debug("ssh call timed out: %s", tail)
            return TransportError("the host did not answer in time", kind="timeout", retryable=True, detail=tail)
        if reply.rc == 255:
            kind = "mux" if "mux" in err.lower() else "unreachable"
            log.debug("ssh call failed: %s", tail)
            return TransportError("could not reach the host", kind=kind, retryable=True, detail=tail)
        return None

    def _error_from(self, reply: Reply, env: Optional[dict]) -> Exception:
        """What a failed reply means: a RunnerError for an error envelope, else a TransportError."""
        tf = self._transport_failure(reply)
        if tf is not None:
            return tf
        if env is not None and (env.get("ok") is False or isinstance(env.get("error"), dict)):
            e = env.get("error") if isinstance(env.get("error"), dict) else {}
            return RunnerError(str(e.get("code") or "internal"), str(e.get("message") or ""), exit=reply.rc,
                               retryable=bool(e.get("retryable")), hint=str(e.get("hint") or ""),
                               data=env.get("data") if isinstance(env.get("data"), dict) else None)
        err = (reply.err or "").strip()
        tail = err.splitlines()[-1][:300] if err else ""
        return TransportError("the runner's answer could not be read (exit %s)" % reply.rc, kind="local", retryable=False, detail=tail)

    def _envelope(self, reply: Reply) -> dict:
        tf = self._transport_failure(reply)
        if tf is not None:
            raise tf
        env = self._parse_json_object(reply.out)
        if env is None or "ok" not in env:
            raise self._error_from(reply, None)
        if env.get("ok") is not True or reply.rc != 0:
            if env.get("ok") is True:
                # a non-zero exit with an ok envelope is not something the runner does; treat the exit code as the truth
                raise RunnerError("internal", "the runner exited %d" % reply.rc, exit=reply.rc)
            raise self._error_from(reply, env)
        return env

    def call(self, host, *args, stdin=None, timeout=30, retry=False) -> dict:
        """The envelope's "data"; raises RunnerError (an error envelope, including the `env` and `runner_missing` guards)
        or TransportError (rc 255/124 or unparsable output)."""
        reply = self.transport.call(host, [str(a) for a in args], self._as_stdin(stdin), timeout, retry)
        env = self._envelope(reply)
        data = env.get("data")
        return data if isinstance(data, dict) else ({} if data is None else {"value": data})

    # -- deploy ----------------------------------------------------------------------------------------------------
    def _local_runner(self) -> Tuple[bytes, str]:
        """(bytes, sha256 hex) of the local runner file; re-read only when its size or mtime changed."""
        st = os.stat(self.runner_path)
        mt, sz, data, sha = self._runner_cache
        if (mt, sz) != (st.st_mtime, st.st_size) or not data:
            with open(self.runner_path, "rb") as fh:
                data = fh.read()
            sha = _sha256(data)
            self._runner_cache = (st.st_mtime, st.st_size, data, sha)
        return data, sha

    def ensure(self, host, cluster_json: dict) -> dict:
        """Deploy the runner when missing, of another sha256 or of an old proto, push `cluster.json` when its sha changed.
        Returns {"deployed": bool, "sha256": str, "config_pushed": bool}. 5.4.2 lists the three steps."""
        data, sha = self._local_runner()
        need = False
        try:
            v = self.version(host)
            if _bare_sha(v.get("sha256")) != sha or int(v.get("proto") or 0) < MIN_PROTO:
                need = True
        except RunnerError as e:
            if e.code != "runner_missing":
                raise
            need = True
        deployed = False
        if need:
            for rel in ("bin/orbit-runner." + sha[:8], "bin/orbit-runner"):
                r = self.transport.put(host, rel, data, 0o700, 60)
                if r.rc != 0:
                    tf = self._transport_failure(r)
                    if tf is not None:
                        raise tf
                    raise RunnerError("env", "could not install the runner on the host", exit=6, detail=_clip_err(r.err).strip()[-200:])
            v = self.version(host)
            if _bare_sha(v.get("sha256")) != sha:
                raise RunnerError("env", "the runner on the host is not the one Orbit installed", exit=6,
                                  hint="Check that the host's Orbit folder is writable and that the python there can run it.")
            deployed = True
        pushed = self._ensure_config(host, cluster_json)
        return {"deployed": deployed, "sha256": sha, "config_pushed": pushed}

    def _ensure_config(self, host, cluster_json: dict) -> bool:
        body = canonical_json(cluster_json)
        ours = _sha256(body)
        hid = str((host or {}).get("id") or (host or {}).get("ssh") or "")
        try:
            got = _bare_sha(self.call(host, "config", "get", timeout=30, retry=True).get("sha256"))
        except RunnerError as e:
            if e.code not in ("not_found",):
                raise
            got = ""
        remembered = self._cfg_seen.get(hid)
        if got and (got == ours or (remembered is not None and remembered[0] == ours and remembered[1] == got)):
            return False
        data = self.call(host, "config", "set", stdin=body, timeout=30)
        self._cfg_seen[hid] = (ours, _bare_sha(data.get("sha256")))
        return True

    # -- commands --------------------------------------------------------------------------------------------------
    def version(self, host) -> dict:
        return self.call(host, "version", timeout=30, retry=True)

    def doctor(self, host, node=False, probe_network=False, test_only=False) -> dict:
        args = ["doctor"]
        if node:
            args.append("--node")
        if probe_network:
            args.append("--probe-network")
        if test_only:
            args.append("--test-only")
        return self.call(host, *args, timeout=120 if (node or probe_network or test_only) else 60, retry=True)

    def create(self, host, run_id, spec: dict, launch=True) -> dict:
        args = ["create", "--run-id", _rid(run_id)]
        if launch:
            args.append("--launch")
        # never retried here (5.5.2): the caller sends the SAME stored spec again when it decides to
        return self.call(host, *args, stdin=canonical_json(spec), timeout=90, retry=False)

    def list(self, host, cursors: dict, active=True, all_=False) -> dict:
        """cursors = {run_id: last notice n}; {"runs": [...], "notices": {id: {"items", "next_n", "more", "gap"}}, "host": {...}}"""
        body = {}
        for rid, n in (cursors or {}).items():
            body[_rid(rid)] = {"notices": int(n or 0)}
        args = ["list", "--all" if all_ else "--active", "--cursors", "-"] if (all_ or active) else ["list", "--cursors", "-"]
        return self.call(host, *args, stdin=canonical_json(body), timeout=45, retry=True)

    def status(self, host, run_id, since_rev=None) -> dict:
        args = ["status", _rid(run_id)]
        if since_rev is not None:
            args += ["--since-rev", int(since_rev)]
        return self.call(host, *args, timeout=30, retry=True)

    def tail(self, host, run_id, from_off=None, wait=0, max_bytes=4194304) -> tuple[list[bytes], dict]:
        """(event lines as raw bytes, the `orbit_cursor` object of 4.3.4). Each line keeps its newline; a partial last line is
        never returned."""
        args = ["tail", _rid(run_id)]
        if from_off is not None:
            args += ["--from", int(from_off)]
        if max_bytes:
            args += ["--max-bytes", int(max_bytes)]
        if wait:
            args += ["--wait", int(wait)]
        reply = self.transport.call(host, [str(a) for a in args], b"", float(wait or 0) + 40.0, True)
        tf = self._transport_failure(reply)
        if tf is not None:
            raise tf
        out = reply.out
        if reply.rc != 0:
            raise self._error_from(reply, self._parse_json_object(out))
        # the last line is the cursor; everything before it is verbatim event lines (each ends with a newline)
        end = len(out.rstrip(b"\r\n"))
        idx = out.rfind(b"\n", 0, end)
        last = out[idx + 1:end]
        try:
            cursor = json.loads(last.decode("utf-8", "replace"))
        except ValueError:
            cursor = None
        if not isinstance(cursor, dict) or cursor.get("type") != "orbit_cursor":
            env = self._parse_json_object(out)
            if env is not None and env.get("ok") is False:
                raise self._error_from(reply, env)
            raise TransportError("the tail answer has no cursor line", kind="local", retryable=False)
        body = out[:idx + 1] if idx >= 0 else b""
        lines = body.split(b"\n")
        lines.pop()                                 # the piece after the final newline is empty by construction
        return [ln + b"\n" for ln in lines], cursor

    def transcript(self, host, run_id, session, from_, limit=8388608, check_hash="") -> tuple[dict, bytes]:
        """(the JSON header of 4.3.4, the bytes)."""
        args = ["transcript", _rid(run_id), "--session", session, "--from", int(from_), "--limit", int(limit)]
        if check_hash:
            args += ["--check-hash", check_hash]
        reply = self.transport.call(host, [str(a) for a in args], b"", 60.0, True)
        tf = self._transport_failure(reply)
        if tf is not None:
            raise tf
        out = reply.out
        header, nl = None, -1
        pos = 0
        for _ in range(20):                              # a login banner may precede the header line
            end = out.find(b"\n", pos)
            head_raw = out[pos:] if end < 0 else out[pos:end]
            try:
                cand = json.loads(head_raw.decode("utf-8", "replace"))
            except ValueError:
                cand = None
            if isinstance(cand, dict) and "ok" in cand:
                header, nl = cand, end
                break
            if end < 0:
                break
            pos = end + 1
        if header is None:
            raise TransportError("the transcript answer has no header", kind="local", retryable=False)
        if reply.rc != 0 or header.get("ok") is False:
            raise self._error_from(reply, header if "ok" in header else self._parse_json_object(out))
        n = int(header.get("len") or 0)
        body = out[nl + 1:] if nl >= 0 else b""
        if len(body) < n:
            raise TransportError("the transcript answer was cut short (%d of %d bytes)" % (len(body), n), kind="local", retryable=True)
        return header, body[:n]

    def locate(self, host, run_id) -> list[dict]:
        """[{session, path, size, mtime}] from `transcript --locate`."""
        data = self.call(host, "transcript", _rid(run_id), "--locate", timeout=30, retry=True)
        files = data.get("files")
        return files if isinstance(files, list) else []

    def send(self, host, run_id, text, msg_id, kind="user", priority="later", from_="orbit:chat", attachments=(), meta=None) -> dict:
        """from_ token: orbit:chat|you|app:<client id>|run:<id>; meta {"app_name"} travels on stdin. -> {"seq", "msg_id", "dup"}"""
        if kind not in ("user", "note", "answer"):
            raise RunnerError("usage", "kind must be user, note or answer", exit=2)
        if priority not in ("now", "next", "later"):
            raise RunnerError("usage", "priority must be now, next or later", exit=2)
        args = ["send", _rid(run_id), "--msg-id", msg_id, "--from", from_, "--kind", kind, "--priority", priority]
        body = {"text": text if isinstance(text, str) else str(text), "attachments": list(attachments or ()), "meta": dict(meta or {})}
        return self.call(host, *args, stdin=canonical_json(body), timeout=60, retry=True)

    def ctl(self, host, run_id, kind, op_id, wait=0, **args) -> dict:
        """kind: interrupt|stop|extend|pause|resume|set|set_permission_mode|compact|wake|retry_approval (CTL_VERBS maps it to the
        CLI verb). args: stop(how="graceful"|"finish"|"now", release, children), extend(by_s | to_in_s), set(patch, if_rev),
        set_permission_mode(mode), retry_approval(req)."""
        verb = CTL_VERBS.get(kind)
        if verb is None:
            raise RunnerError("usage", "unknown control kind %r" % (kind,), exit=2)
        argv = [verb, _rid(run_id)]
        stdin = None
        if kind == "stop":
            how = args.get("how", "graceful")
            if how not in ("graceful", "finish", "now"):
                raise RunnerError("usage", "how must be graceful, finish or now", exit=2)
            if how == "finish":
                argv.append("--finish")
            elif how == "now":
                argv.append("--now")
            if args.get("release"):
                argv.append("--release")
            if args.get("children") is False:
                argv.append("--no-children")
        elif kind == "extend":
            by_s, to_in = args.get("by_s"), args.get("to_in_s")
            if (by_s is None) == (to_in is None):
                raise RunnerError("usage", "extend needs exactly one of by_s and to_in_s", exit=2)
            argv += ["--by", _dur(by_s, "by_s")] if by_s is not None else ["--to-in", _dur(to_in, "to_in_s")]
        elif kind == "set":
            patch = args.get("patch")
            if not isinstance(patch, dict):
                raise RunnerError("usage", "set needs a patch object", exit=2)
            if args.get("if_rev") is not None:
                argv += ["--if-rev", int(args["if_rev"])]
            stdin = canonical_json(patch)
        elif kind == "set_permission_mode":
            if args.get("mode") not in _MODES:
                raise RunnerError("usage", "mode must be one of %s" % ", ".join(_MODES), exit=2)
            argv += ["--mode", args["mode"]]
        elif kind == "retry_approval":
            if not args.get("req"):
                raise RunnerError("usage", "retry_approval needs a request id", exit=2)
            argv.append(str(args["req"]))
        argv += ["--op-id", op_id]
        if wait:
            argv += ["--wait", int(wait)]
        try:
            # every ctl op is idempotent on its op id, so a retry after a dead connection is safe
            return self.call(host, *argv, stdin=stdin, timeout=float(wait or 0) + 40.0, retry=True)
        except RunnerError as e:
            if e.code == "pending":
                d = dict(e.data)
                d.update({"ctl_id": op_id, "applied": False, "queued": True, "pending": True})
                return d
            raise

    def answer(self, host, run_id, req, allow, op_id, always=None, message=None, updated_input=None) -> dict:
        """Free text (the `always` pattern, the message) and the updated input travel on stdin as one JSON object
        {"updated_input", "always", "message"}; argv carries only the run, the request, the verdict and the op id."""
        argv = ["answer", _rid(run_id), str(req), "--allow" if allow else "--deny", "--op-id", op_id]
        extra = {}
        if updated_input is not None:
            extra["updated_input"] = updated_input
        if always:
            extra["always"] = str(always)
        if message:
            extra["message"] = str(message)
        return self.call(host, *argv, stdin=canonical_json(extra) if extra else None, timeout=40, retry=False)

    def retry_approval(self, host, run_id, req, op_id) -> dict:
        """ctl kind retry_approval"""
        return self.ctl(host, run_id, "retry_approval", op_id, req=req)

    def report(self, host, run_id, max_bytes=262144) -> dict:
        return self.call(host, "report", _rid(run_id), "--max-bytes", int(max_bytes), timeout=45, retry=True)

    def ack(self, host, run_id, events=None, notices=None, transcript=None, final=False) -> dict:
        """Orbit passes notices (the cursor n), transcript and final only; events is accepted but unused (4.2.5).
        `transcript` is {session: offset} (or one (session, offset) pair or "S:N"); the CLI takes one `--transcript S:N` per
        call, so several sessions are acknowledged by several calls, the notice cursor with the first and `--final` with the last."""
        rid = _rid(run_id)
        pairs: List[str] = []
        if isinstance(transcript, dict):
            pairs = ["%s:%d" % (s, int(n)) for s, n in transcript.items()]
        elif isinstance(transcript, (tuple, list)) and len(transcript) == 2 and isinstance(transcript[0], str):
            pairs = ["%s:%d" % (transcript[0], int(transcript[1]))]
        elif isinstance(transcript, str) and transcript:
            pairs = [transcript]
        data: dict = {}
        chunks = pairs or [None]
        for i, pair in enumerate(chunks):
            argv = ["ack", rid]
            if i == 0 and notices is not None:
                argv += ["--notices", int(notices)]
            if pair:
                argv += ["--transcript", pair]
            if final and i == len(chunks) - 1:
                argv.append("--final")
            data = self.call(host, *argv, timeout=30, retry=True)
        return data

    def reap(self, host, run_id=None, apply=False, resubmit=False) -> dict:
        argv = ["reap", _rid(run_id) if run_id else "--all"]
        if apply:
            argv.append("--apply")
        if resubmit:
            argv.append("--resubmit")
        return self.call(host, *argv, timeout=90, retry=not apply)

    def stop_all(self, host, now=False) -> dict:
        """`stop --all --finish` (default) or `stop --all --now`."""
        return self.call(host, "stop", "--all", "--now" if now else "--finish", timeout=90, retry=True)

    def logs(self, host, run_id, which="supervisor", tail=200) -> dict:
        if which not in ("supervisor", "claude", "slurm"):
            raise RunnerError("usage", "which must be supervisor, claude or slurm", exit=2)
        return self.call(host, "logs", _rid(run_id), "--which", which, "--tail", int(tail), timeout=30, retry=True)

    def gc(self, host, run_id=None, older_than_days=None, dry_run=False, force=False) -> dict:
        """{"freed_mb", "removed": [ids]}; with run_id removes that one terminal run's directory."""
        argv = ["gc"]
        if run_id:
            argv.append(_rid(run_id))
        if older_than_days is not None:
            argv += ["--older-than-days", int(older_than_days)]
        if dry_run:
            argv.append("--dry-run")
        if force:
            argv.append("--force")
        return self.call(host, *argv, timeout=120, retry=False)

    def approvals(self, host, run_id, pending_only=False) -> dict:
        """{"approvals": [{req, kind, tool, input, ts, status, answered_by, answered_ts}]}"""
        return self.call(host, "approvals", _rid(run_id), "--pending" if pending_only else "--all", timeout=30, retry=True)

    def notify_test(self, host) -> dict:
        """{"sent", "http_status", "error"}"""
        return self.call(host, "notify-test", timeout=30, retry=False)

    def secret_set(self, host, name, value) -> dict:
        return self.call(host, "secret", "set", name, stdin=str(value), timeout=30, retry=False)

    def children(self, host, run_id) -> dict:
        return self.call(host, "children", _rid(run_id), timeout=30, retry=True)

    def continue_(self, host, run_id, duration=None, launch=True) -> dict:
        argv = ["continue", _rid(run_id)]
        if duration is not None:
            argv += ["--duration", _dur(duration, "duration")]
        if launch:
            argv.append("--launch")
        return self.call(host, *argv, timeout=90, retry=False)
