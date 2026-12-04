"""Server runs, the Orbit side: host profiles, the ledger, the start pipeline, the op journal, the sync loop, the digest,
events and the `/api/runs` dispatcher.

docs/UNATTENDED.md section 5 (5.4.3 is the API contract), section 6 (HTTP) and section 9 (settings).
`ChatStore` and `EngineHooks` are injected by orbit-ui (and faked in tests); this module never imports the engine, the
policy module, the backend or the bridge: it exposes listeners and callables instead (5.1).

How it is organised:

* pure helpers first (host profiles, StartSpec validation, `build_runner_spec`, display states, cards);
* `Runs`: the ledger (`config/runs.json`, atomic, `.bak`), the start pipeline (journal first, then ssh), the op journal
  (every control action is written down before it is sent and acknowledged later), the sync loop (one `list` call per host per
  poll, notices applied idempotently, events fanned out exactly once), history import as a normal chat, the digest, and the
  dispatcher `api` generated from the table `OPS`.

Locking: one RLock guards the ledger and is never held across an ssh call. The ledger is written at most once per second
(always at once for intents that must survive a crash, and at shutdown).
"""
from __future__ import annotations

import copy
import glob
import hashlib
import inspect
import json
import logging
import os
import random
import re
import secrets
import shutil
import tempfile
import threading
import time
import uuid
from typing import Callable, Dict, Optional, Tuple

import run_text
import runs_client  # noqa: F401
import runs_history
from runs_client import RunnerClient, RunnerError, TransportError

log = logging.getLogger("orbit.runs")


def _data_root() -> str:
    """Orbit's data folder, resolved the way qqcore.ROOT is (qqcore is not imported: it loads the person's settings)."""
    here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    env = os.environ.get("ORBIT_HOME")
    if not env and os.path.exists(os.path.join(here, "VERSION")):
        env = "~/Library/Application Support/Orbit"
    return os.path.abspath(os.path.expanduser(env or here))


# Module variables; tests/conftest.py (`_runs_files_redirected`) redirects every one of them to a tmp dir for every test.
RUNS_FILE = os.path.join(_data_root(), "config", "runs.json")                       # 5.3.3: the ledger
HOSTS_FILE = os.path.join(_data_root(), "config", "run_hosts.json")                 # 5.2: private host profiles (never read by tests)
TEMPLATES_FILE = os.path.join(_data_root(), "config", "run-templates.json")         # 5.3.3
RUNS_MIRROR_DIR = os.path.join(_data_root(), "run-transcripts")                     # 5.7: <run>/<session>.jsonl mirrors

# ---- states -----------------------------------------------------------------------------------------------------------
# The server's closed set of fourteen states (4.5); Orbit adds the local state "launching" (section 2).
SERVER_STATES = ("queued", "starting", "running", "idle", "waiting_limit", "waiting_approval", "needs_login", "paused",
                 "finishing", "completed", "failed", "stopped", "expired", "lost")
LEDGER_STATES = ("launching",) + SERVER_STATES
# Terminal means NOT counted for caps (5.2.3). `lost` is terminal (soft: recoverable).
TERMINAL_STATES = ("completed", "failed", "stopped", "expired", "lost")
NON_TERMINAL_STATES = tuple(s for s in LEDGER_STATES if s not in TERMINAL_STATES)
# Display keys (5.8) and tones.
DISPLAY_KEYS = ("launching", "offline", "silent", "queued", "starting", "running", "idle", "needs_you", "waiting_limit",
                "needs_login", "paused", "finishing", "finished", "failed", "stopped", "expired", "lost")
TONES = ("gray", "accent", "ok", "warn", "err")
# Event kinds `emit`/listeners receive (5.6.4).
EVENT_KINDS = ("started", "running", "needs_you", "resumed", "finished", "failed", "stopped", "expired", "lost", "needs_login",
               "limit", "restart", "ending_soon", "spend_alert", "unreachable", "reachable", "flag", "child", "extended",
               "mode_changed", "note_delivered", "report")
# Control op kinds journaled in rec.ops (the Runs method name; 5.6.3).
OP_KINDS = ("note", "stop", "extend", "pause", "resume", "set", "set_permission_mode", "interrupt", "answer", "retry_approval",
            "wake", "compact", "continue")
HOST_KINDS = ("slurm", "ssh", "local")
FILTERS = ("active", "needs_you", "finished", "problems", "archived", "all")
LAUNCH_STEPS = ("check", "setup", "start", "slot", "reply")        # 5.5.2
LAUNCH_STEP_STATES = ("todo", "doing", "done", "failed")
PROMPT_KINDS = ("wait_then_no", "wait_forever", "never_ask")
HOST_ID_RE = r"^[a-z][a-z0-9_-]{0,23}$"
RUN_ID_RE = r"^r_[0-9a-f]{8}$"
OP_ID_RE = r"^o_[0-9a-f]{10}$"
_HOST_ID = re.compile(HOST_ID_RE)
_RUN_ID = re.compile(RUN_ID_RE)
_OP_ID = re.compile(OP_ID_RE)
_SSH_ALIAS = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._@:-]{0,79}$")
_CLIENT_ID = re.compile(r"^c_[0-9a-f]{8}$")
_REQ_ID = re.compile(r"^req_[0-9a-f]{8}$")

HEARTBEAT_INTERVAL_S = 15            # the supervisor replaces `heartbeat` every 15 s (4.1); "silent" is 3 of these (5.8)
AWAY_GAP_S = 180                     # Orbit counts as "away" after this long without `last_active_at` (5.6.4)
WAKE_GAP_S = 120                     # wall clock ahead of the monotonic clock by more than this = the Mac slept (5.6.1)
DOCTOR_TTL_S = 300                   # cached doctor result (5.2.5)
LOGIN_FRESH_S = 600                  # a doctor this young can refuse a start with `login_missing` (5.5.1)
ALERT_GATE_S = 600                   # one Mac/phone alert per kind per run per 10 minutes (5.6.4)
UNREACHABLE_EVENT_S = 1200           # `unreachable` after 20 minutes without contact (5.6.4)
TRASH_DAYS = 7
OPS_KEEP_S = 7 * 86400
SEEN_RING = 200
MAX_TIMELINE = 500
LAUNCH_GIVE_UP_S = 900               # a launch that cannot reach the host this long is given up (when `create` never left the Mac)
LAUNCH_UNCONFIRMED_MAX_S = 6 * 3600  # a launch whose `create` may have got through but the host stays silent this long ends as failed (still reconciled)
LEASE_TTL_S = 120.0                  # the runner's lease (4.8): a heartbeat older than this means the supervisor is gone (E2E scales it)
REAP_GAP_S = 600                     # one `reap` per run per 10 minutes
QUEUED_PROBE_S = 1800                # a run that has sat `queued` this long is looked at once in a while (T05: its job may have vanished)
MAX_RECOVER_TRIES = 6                # automatic attempts that did not resubmit anything, per lost run
DEAD_SUPERVISOR_REASONS = ("supervisor_bug", "supervisor_died")   # a `failed` run with one of these exit reasons whose supervisor died (S5)
GONE_MISSES = 2                      # polls in a row in which a live run is missing from `list` before `status` is asked
HARD_TOTAL_RUNS = 16
HARD_PER_HOST_RUNS = 6
HARD_HOURS = 336
COST_NOTE = "estimated at list price"
DEFAULT_NOTIFY_ON = ["approval", "question", "needs_login", "completed", "failed", "expired", "attention"]
DEFAULT_PRESETS = {"light": {"cpus": 1, "mem": "4G"}, "normal": {"cpus": 2, "mem": "8G"}, "heavy": {"cpus": 4, "mem": "16G"}}
DEFAULT_CLAUDE_SEARCH = ["~/.claude/remote/ccd-cli/*", "~/.local/bin/claude"]
RUNNER_MODE = {"finish": "oneshot", "goal": "goal", "standby": "interactive", "repeat": "scheduled"}
EFFORTS = ("", "low", "medium", "high", "xhigh", "max")
STOP_HOWS = ("graceful", "finish", "now")

# ---- errors (6.3) -----------------------------------------------------------------------------------------------------
ERROR_STATUS: Dict[str, int] = {}
for _code in ("bad_request", "bad_host", "bad_folder", "bad_mode", "bad_duration", "not_claude", "bypass_not_confirmed",
              "gpu_needs_confirm", "secret_in_task", "bad_start_in"):
    ERROR_STATUS[_code] = 400
for _code in ("conflict", "run_live", "host_not_ready", "login_missing", "bad_state", "bypass_forbidden", "host_disabled"):
    ERROR_STATUS[_code] = 409
ERROR_STATUS.update({"not_found": 404, "paused": 423, "cap_total": 429, "cap_host": 429, "cap_app": 429, "host_unreachable": 502,
                     "launch_failed": 502, "forbidden": 403, "internal": 500})


class RunError(Exception):
    """A refusal with a plain sentence, a code and the HTTP status of 6.3. `field` names the offending request key."""
    code: str
    message: str
    status: int
    field: str

    def __init__(self, code: str, message: str = "", status: Optional[int] = None, field: str = ""):
        super().__init__(message or code)
        self.code = code
        self.message = message or code
        self.status = status if status is not None else ERROR_STATUS.get(code, 400)
        self.field = field


# ---- settings (section 9): defaults; ranges are enforced by Runs.settings_validate -----------------------------------------
SETTINGS_DEFAULTS: Dict[str, object] = {
    "server_runs_enabled": True,
    "server_runs_max_total": 3,
    "server_runs_max_per_host": 2,
    "server_runs_default_host": "",
    "server_runs_default_hours": 8,
    "server_runs_default_permission": "acceptEdits",
    "server_runs_prompt_kind": "wait_then_no",
    "server_runs_prompt_minutes": 20,
    "server_runs_alert_mac": True,
    "server_runs_alert_phone": True,
    "server_runs_alert_server": False,
    "server_runs_notify_limit": False,
    "server_runs_quiet": {"on": False, "from": "22:00", "to": "07:00"},
    "server_runs_keep_days": 30,
    "server_runs_ledger_days": 180,
    "server_runs_autoarchive_days": 14,
    "server_runs_mac_availability": "sometimes_off",
    "server_runs_auto_recover": True,
    "server_runs_import_max_mb": 50,
    "server_runs_poll_visible_s": 15,
    "server_runs_poll_active_s": 60,
    "server_runs_poll_idle_s": 300,
    "server_runs_daily_hours": 0,
    "server_runs_daily_cost_usd": 0,
}
# (min, max) for the integer settings; None = open on that side.
SETTINGS_RANGES: Dict[str, Tuple[Optional[int], Optional[int]]] = {
    "server_runs_max_total": (1, 16), "server_runs_max_per_host": (1, 6), "server_runs_default_hours": (1, 336),
    "server_runs_prompt_minutes": (1, 720), "server_runs_keep_days": (1, 365), "server_runs_ledger_days": (30, 3650),
    "server_runs_autoarchive_days": (0, 365), "server_runs_import_max_mb": (5, 500), "server_runs_poll_visible_s": (5, 120),
    "server_runs_poll_active_s": (15, 600), "server_runs_poll_idle_s": (60, 3600), "server_runs_daily_hours": (0, None),
    "server_runs_daily_cost_usd": (0, None),
}
SETTINGS_CHOICES: Dict[str, tuple] = {
    "server_runs_default_permission": ("plan", "default", "dontAsk", "acceptEdits", "auto"),     # never bypassPermissions
    "server_runs_prompt_kind": PROMPT_KINDS,
    "server_runs_mac_availability": ("usually_on", "sometimes_off", "often_off"),
}

# ---- the dispatch table (6.1.1) --------------------------------------------------------------------------------------------
# op -> (method name on Runs, {request key: argument name}). `api(d, ctx)` takes every key of the request except "op",
# renames those listed in the row, and calls getattr(self, method)(**kwargs). A key that is neither renamed here nor a
# parameter of the method is RunError(bad_request, field=<key>). Keys "by", "via" and "origin" come from ctx only;
# `from_`, `kind` and `app_name` of `note` are never accepted from HTTP.
# The special request key "*" means "every remaining key of the request (minus op) is collected into this ONE argument":
#   start     -> the whole body is the `spec` argument (origin comes from ctx)
#   from_chat -> `sid` stays, every other key (hours, permission, prompts, alerts, seed, title, interrupt, op_id) goes to `opts`
_ID = {"id": "run_id"}
_HOST = {"host": "host_id"}
OPS: Dict[str, Tuple[str, Dict[str, str]]] = {
    "list": ("list", {}),                                  # filter, host, q, since_rev (client is never accepted from HTTP)
    "get": ("get", dict(_ID)),
    "start": ("start", {"*": "spec"}),
    "from_chat": ("from_chat", {"sid": "sid", "*": "opts"}),
    "stop": ("stop", dict(_ID)),
    "extend": ("extend", dict(_ID)),
    "pause": ("pause", dict(_ID)),
    "resume": ("resume", dict(_ID)),
    "set_mode": ("set_mode", dict(_ID)),
    "interrupt": ("interrupt", dict(_ID)),
    "wake": ("wake", dict(_ID)),
    "answer": ("answer", dict(_ID)),
    "retry_approval": ("retry_approval", dict(_ID)),
    "continue": ("continue_", dict(_ID)),
    "continue_here": ("continue_here", dict(_ID)),         # not in the frozen table: the web button calls it (docs/UNATTENDED.md 15)
    "rerun": ("rerun", dict(_ID)),
    "set": ("set_policy", dict(_ID)),
    "note": ("note", dict(_ID)),
    "tail": ("tail", {"id": "run_id", "from": "from_off"}),
    "timeline": ("timeline", dict(_ID)),
    "files": ("files", dict(_ID)),
    "report": ("report", dict(_ID)),
    "approvals": ("approvals", dict(_ID)),
    "duplicate": ("duplicate", dict(_ID)),
    "export": ("export", dict(_ID)),
    "trash": ("trash", dict(_ID)),
    "restore": ("restore", dict(_ID)),
    "cleanup": ("cleanup", dict(_ID)),
    "archive": ("archive", dict(_ID)),
    "pin": ("pin", dict(_ID)),
    "rename": ("rename", dict(_ID)),
    "delete": ("delete", dict(_ID)),
    "templates": ("templates", {}),
    "hosts": ("hosts", {}),
    "digest": ("digest", {}),
    "settings": ("settings", {}),
    "resume_all": ("resume_all", {}),
    "template_save": ("template_save", {"template": "t"}),
    "template_delete": ("template_delete", {"id": "tid"}),
    "host_get": ("host_get", {"id": "host_id"}),
    "host_delete": ("host_delete", {"id": "host_id"}),
    "host_save": ("host_save", {}),                        # profile
    "doctor": ("doctor", dict(_HOST)),
    "setup_host": ("setup_host", dict(_HOST)),
    "login_help": ("login_help", dict(_HOST)),
    "found": ("found", dict(_HOST)),
    "recover": ("recover", dict(_HOST)),
    "test_alert": ("test_alert", dict(_HOST)),
    "adopt": ("adopt", dict(_HOST)),                       # ids
    "digest_seen": ("digest_seen", {}),                    # ids
    "settings_set": ("settings_set", {}),                  # patch
    "stop_all": ("stop_all", {}),                          # why, now
    "check_now": ("check_now", {"id": "run_id", "host": "host_id"}),
}
# Request keys that no HTTP caller may ever set (they come from `ctx` or belong to the in-process door).
_HTTP_FORBIDDEN = ("by", "via", "origin", "from_", "kind", "app_name", "client", "attachments")
# A list result is wrapped in an object under this key (the dispatcher returns (status, dict)).
_WRAP_LIST = {"timeline": "items", "files": "files", "hosts": "hosts", "templates": "templates", "found": "items", "adopt": "items"}


# ---- injected collaborators (5.4.3): interfaces only; orbit-ui implements them, tests fake them ---------------------------------
class ChatStore:
    """A thin adapter over qqcore session files (implemented by W3 in orbit-ui)."""

    def create(self, title: str, cwd: str, host_ssh: str, run_id: str, first_user_text: str = "") -> str:
        """New chat with extras {"run": run_id, "host": host_ssh, "cwd": cwd}; returns sid."""
        raise NotImplementedError("interface")

    def exists(self, sid) -> bool:
        raise NotImplementedError("interface")

    def load(self, sid) -> list[dict]:
        """The messages."""
        raise NotImplementedError("interface")

    def save(self, sid, messages: list[dict]) -> None:
        """Keeps title/extras, never sets running_since."""
        raise NotImplementedError("interface")

    def set_extra(self, sid, **kw) -> None:
        raise NotImplementedError("interface")

    def title(self, sid) -> str:
        raise NotImplementedError("interface")

    def model(self, sid) -> str:
        """The Orbit model id saved with the chat ("" when none)."""
        raise NotImplementedError("interface")


class EngineHooks:
    """Built by orbit-ui over claude_engine and ssh_remote; a fake in tests. runs.py never imports the engine."""

    def convert(self, transcript_path: str) -> list:
        """claude_engine.convert"""
        raise NotImplementedError("interface")

    def close_live(self, sid: str) -> None:
        """claude_engine.close_live (the chat's live remote Claude, if any)"""
        raise NotImplementedError("interface")

    def handoff_text(self, sid: str) -> str:
        """claude_engine.handoff_text for Claude chats, else the last 6 messages"""
        raise NotImplementedError("interface")

    def session_holders(self, host_ssh: str, session_id: str) -> list:
        """ssh_remote.session_holders: processes holding that session on the host"""
        raise NotImplementedError("interface")

    def remote_transcript(self, sid: str) -> dict:
        """{"session_id", "host_path", "host_ssh", "cwd"} of a remote chat; {} when the chat is not remote"""
        raise NotImplementedError("interface")

    def is_busy(self, sid: str) -> bool:
        """The chat has an answer in flight."""
        raise NotImplementedError("interface")

    def interrupt(self, sid: str) -> None:
        raise NotImplementedError("interface")


# ---- small helpers ------------------------------------------------------------------------------------------------------------
def _canon(obj) -> bytes:
    return runs_client.canonical_json(obj)


def _clip(s, n: int) -> str:
    s = "" if s is None else str(s)
    return s if len(s) <= n else s[:n]


def _is_num(v) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _f(v, default: float = 0.0) -> float:
    """A number the server reported: a real number or `default` (a string, even "12", a list or a flag from a run that tampered with its own
    supervisor files must not reach float()/int() calls, an f-string or a comparison)."""
    return float(v) if _is_num(v) and v == v and abs(v) != float("inf") else default


def _i(v, default: int = 0) -> int:
    return int(_f(v, float(default)))


_SUMMARY_INTS = ("turns", "tools", "files_changed", "segment")
_SUMMARY_FLOATS = ("cost_usd",)
_SUMMARY_OPTIONAL = ("hb_age_s", "deadline_in_s", "queue_wait_left_s")


def clean_summary(s: dict) -> dict:
    """A deep copy of a runner summary whose numeric fields are numbers (or None where "unknown" is meaningful)."""
    out = copy.deepcopy(s)
    for k in _SUMMARY_INTS:
        if k in out:
            out[k] = _i(out[k])
    for k in _SUMMARY_FLOATS:
        if k in out:
            out[k] = _f(out[k])
    for k in _SUMMARY_OPTIONAL:
        if k in out and out[k] is not None and not _is_num(out[k]):
            out[k] = None
    return out


def _hex(n: int) -> str:
    return secrets.token_hex((n + 1) // 2)[:n]


def _read_json(path: str):
    with open(path, "r", encoding="utf-8") as fh:
        return json.load(fh)


class WriteRefusedInTest(RuntimeError):
    """A test run tried to write one of the person's real runs files (ledger, host profiles, templates, transcript mirrors)."""


def _test_write_roots() -> list:
    """Where a test run may write: the system temp dir (pytest's tmp_path lives there) and the folders named in
    ORBIT_TEST_WRITE_ROOTS (a path-separator list, for a --basetemp elsewhere)."""
    roots = [tempfile.gettempdir(), "/tmp", "/var/tmp"] + [r for r in os.environ.get("ORBIT_TEST_WRITE_ROOTS", "").split(os.pathsep) if r]
    return [os.path.realpath(r) for r in roots if r]


def _guard_test_write(path: str) -> None:
    """Test-pollution guard: twice a test run overwrote the person's real config/run_hosts.json. While pytest is running (it sets
    PYTEST_CURRENT_TEST, and a child process inherits it) nothing in this module writes or deletes a file outside the temp dirs, whatever
    module variable pointed there (a missed monkeypatch, a subprocess that imports `runs` with the real data root)."""
    if "PYTEST_CURRENT_TEST" not in os.environ:
        return
    real = os.path.realpath(os.path.abspath(path))
    for root in _test_write_roots():
        if real == root or real.startswith(root.rstrip(os.sep) + os.sep):
            return
    raise WriteRefusedInTest("refusing to write %s from a test run: it is not under the temp dir" % os.path.basename(real))


def _atomic_write(path: str, data: bytes, mode: int = 0o600) -> None:
    """Write `data` next to `path`, fsync, then rename over it: a reader sees the old file or the new one, never half."""
    _guard_test_write(path)
    d = os.path.dirname(path) or "."
    os.makedirs(d, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".tmp-", dir=d)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.chmod(tmp, mode)
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def _dump(obj) -> bytes:
    return json.dumps(obj, indent=1, sort_keys=True, ensure_ascii=False).encode("utf-8")


def _safe(s, limit: int = 200) -> str:
    """One line of text that a run (or an agent) may have influenced: hidden characters out, secrets redacted, one line."""
    t = run_text.sanitise_run_text("" if s is None else str(s), max(limit * 4, 400), redact=run_text.redact)
    return re.sub(r"\s*\n\s*", " ", t).strip()[:limit]


_USER_AT = re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)*")
_FQDN = re.compile(r"\b(?:[A-Za-z0-9-]+\.){2,}[A-Za-z]{2,}\b")
_ABS_PATH = re.compile(r"(?<![\w:/.~@+%-])(?:/[\w.@+~%-]+){2,}/?")
_TILDE_PATH = re.compile(r"(?<![\w])~(?:/[\w.@+~%-]*)+")


def scrub_host_text(text, host: Optional[dict] = None, limit: int = 200) -> str:
    """Text that came from a server or from ssh, made fit for the chat, the timeline, a push and an API reply: the host's ssh alias,
    `user@host`, host names, its orbit_home, its account/qos/partition names and absolute paths are replaced by placeholders
    (10.13: nothing about the real cluster leaves the Mac), then `_safe` (hidden characters, secrets, one line) and the cut."""
    t = "" if text is None else str(text)
    host = host if isinstance(host, dict) else {}
    private = []
    for v in (host.get("ssh"), host.get("orbit_home")):
        if isinstance(v, str) and len(v) >= 3:
            private.append(v)
    for pr in ((host.get("slurm") or {}).get("profiles") or []) if isinstance(host.get("slurm"), dict) else []:
        for k in ("account", "qos", "partition"):
            v = pr.get(k) if isinstance(pr, dict) else None
            if isinstance(v, str) and len(v) >= 3:
                private.append(v)
    for v in sorted(set(private), key=len, reverse=True):
        t = t.replace(v, "<server>")
    t = _USER_AT.sub("<server>", t)
    t = _FQDN.sub("<server>", t)
    t = _TILDE_PATH.sub("<path>", t)
    t = _ABS_PATH.sub("<path>", t)
    return _safe(t, limit)


def _hhmm_ok(s) -> bool:
    return isinstance(s, str) and re.match(r"^([01][0-9]|2[0-3]):[0-5][0-9]$", s) is not None


def _auto_title(task: str) -> str:
    for line in str(task or "").splitlines():
        line = re.sub(r"\s+", " ", line).strip()
        if line:
            return line[:60]
    return "Server run"


def _bad(code: str, message: str, field: str = "") -> RunError:
    return RunError(code, message, field=field)


def _int_in(v, lo: int, hi: Optional[int], field: str, what: str, code: str = "bad_request") -> int:
    if isinstance(v, bool) or not isinstance(v, (int, float)) or (isinstance(v, float) and v != int(v)):
        raise _bad(code, "%s must be a whole number." % what, field)
    v = int(v)
    if v < lo or (hi is not None and v > hi):
        raise _bad(code, "%s must be between %d and %s." % (what, lo, hi if hi is not None else "a very large number"), field)
    return v


_MODEL_ALIAS = re.compile(r"^(default|best|opusplan|sonnet|opus|haiku)(-[0-9][0-9.]*)?(\[1m\])?$", re.I)
_MODEL_OK = re.compile(r"^[A-Za-z0-9._\[\]-]{1,80}$")


def is_claude_model(m) -> bool:
    """True for "" (the host's default), a Claude alias (`sonnet`, `opus`, `haiku`, ...) or a `claude-...` model id."""
    if m in (None, ""):
        return True
    m = str(m).strip()
    if not _MODEL_OK.match(m):
        return False
    return bool(_MODEL_ALIAS.match(m)) or m.lower().startswith("claude-")


# Orbit model ids that are Claude itself: your subscription, Anthropic's API (through Claude Code or not) and the `claude` CLI.
_CLAUDE_ID_PREFIXES = ("harness:claude/", "harness:anthropic/", "harness-direct:claude/", "harness-direct:anthropic/", "anthropic:",
                       "claude-cli:")
_ENGINE_LABEL = "Claude Code \u00b7 "          # how claude_engine labels an answer, whichever provider's model gave it


def claude_model_of_id(mid) -> Optional[str]:
    """The Claude model a run takes for an Orbit model id ("" = Claude, the host's default), or None when the id is not Claude."""
    mid = str(mid or "").strip()
    if not mid:
        return None
    for p in _CLAUDE_ID_PREFIXES:
        if mid.startswith(p):
            name = mid[len(p):]
            return name if name != "default" and is_claude_model(name) else ""
    return mid if is_claude_model(mid) else None


def claude_model_of_chat(messages, chat_model: str = "") -> Optional[str]:
    """The model for "Keep running on server", from what the chat file really holds: "" when it is Claude but nothing says which model
    (or nothing has answered yet), None when the last answer came from a model that is not Claude.

    An answer's `model` is a display label. For Claude Code answers ("Claude Code <dot> ...", on ANY provider) the Orbit model id is in
    the `claude` marker of the message that asked; a session brought in from a transcript (`claude_engine.convert`) carries the model's
    own name after the prefix instead. `chat_model` is the id saved with the chat: what is picked now, not necessarily who answered."""
    msgs = [m for m in messages or [] if isinstance(m, dict)]
    picked = claude_model_of_id(chat_model)
    for i in range(len(msgs) - 1, -1, -1):
        label = msgs[i].get("model")
        if msgs[i].get("role") != "assistant" or not isinstance(label, str) or label in ("", "Claude Code"):
            continue                                    # "Claude Code" alone is the CLI's own synthetic line: no model wrote it
        if label.startswith(_ENGINE_LABEL):
            rest = label[len(_ENGINE_LABEL):]
            if not rest.strip():
                continue
            if not re.search(r"\s", rest):               # a transcript's own model name: what really answered
                return rest if rest.lower().startswith("claude-") and is_claude_model(rest) else None
            for m in reversed(msgs[:i]):
                mark = m.get("claude")
                if isinstance(mark, dict):
                    if mark.get("model"):
                        return claude_model_of_id(mark["model"])
                    break
            return "" if rest.startswith("Claude ") else None
        if is_claude_model(label):
            return label
        if label.startswith("Claude "):                 # a catalogue name; the chat's id says which model when the two agree
            same = picked and any(f in picked and f in label.lower() for f in ("opus", "sonnet", "haiku"))
            return picked if same else ""
        return None
    return picked or ""


# ---- host profiles (5.2) ------------------------------------------------------------------------------------------------------
def _max_wall_s(h: dict) -> int:
    best = 0
    for p in (h.get("slurm") or {}).get("profiles") or []:
        if isinstance(p, dict) and _is_num(p.get("max_wall_s")):
            best = max(best, int(p["max_wall_s"]))
    return best


def normalise_host(raw: dict) -> dict:
    """A profile with every default of 5.2.2 applied (unknown fields kept). Pure; never raises on a missing field."""
    h = copy.deepcopy(raw) if isinstance(raw, dict) else {}
    kind = h.get("kind") if h.get("kind") in HOST_KINDS else "ssh"
    h["kind"] = kind
    hid = str(h.get("id") or "")
    h["id"] = hid
    h["label"] = _clip(h.get("label") or hid, 80)
    h["ssh"] = h.get("ssh") or hid
    h["enabled"] = h.get("enabled") is not False
    h["default"] = bool(h.get("default"))
    h["orbit_home"] = h.get("orbit_home") or "~/.orbit"
    h.setdefault("python", None)
    h["claude_search"] = list(h.get("claude_search") or DEFAULT_CLAUDE_SEARCH)
    h["claude_auth"] = h.get("claude_auth") if h.get("claude_auth") in ("login", "token") else "login"
    shared = bool(h.get("shared_account"))
    h["shared_account"] = shared
    h["write_roots"] = [r for r in (h.get("write_roots") or []) if isinstance(r, str)]
    if kind == "slurm":
        cap = HARD_HOURS
        wall = _max_wall_s(h)
        if wall:
            cap = min(cap, max(1, int(wall * 3 // 3600)))
        dflt_max = cap
    elif kind == "ssh":
        dflt_max = 2160
    else:
        dflt_max = 24
    h["max_hours"] = h["max_hours"] if _is_num(h.get("max_hours")) else dflt_max
    h["max_active"] = h["max_active"] if _is_num(h.get("max_active")) else 2
    modes = [m for m in (h.get("modes_allowed") or []) if m in run_text.MODES]
    h["modes_allowed"] = modes or list(run_text.MODES)
    h["bypass_ok"] = bool(h["bypass_ok"]) if isinstance(h.get("bypass_ok"), bool) else (not shared)
    h["gpu"] = h.get("gpu") if h.get("gpu") in ("never", "ask_person", "ok") else "never"
    h["grant_ok"] = bool(h["grant_ok"]) if isinstance(h.get("grant_ok"), bool) else (not shared)
    h["confirm_every_run"] = bool(h["confirm_every_run"]) if isinstance(h.get("confirm_every_run"), bool) else shared
    h["rules_text"] = str(h.get("rules_text") or "")
    h["notes"] = str(h.get("notes") or "")
    d = dict(h.get("defaults") or {})
    d.setdefault("folder", "")
    d["hours"] = d["hours"] if _is_num(d.get("hours")) else (1 if kind == "local" else 8)
    d.setdefault("permission", "acceptEdits")
    d.setdefault("model", "")
    d.setdefault("effort", "")
    pr = dict(d.get("prompts") or {})
    pr.setdefault("kind", "wait_then_no")
    pr.setdefault("minutes", 20)
    d["prompts"] = pr
    al = dict(d.get("alerts") or {})
    for k, v in (("mac", True), ("phone", True), ("server", False)):
        al.setdefault(k, v)
    d["alerts"] = al
    h["defaults"] = d
    s = dict(h.get("slurm") or {})
    if kind == "slurm" or s:
        s.setdefault("submit_cmd", "sbatch")
        s.setdefault("submit_host", None)
        s["profiles"] = [p for p in (s.get("profiles") or []) if isinstance(p, dict)]
        presets = s.get("presets")
        s["presets"] = copy.deepcopy(presets) if isinstance(presets, dict) and presets else copy.deepcopy(DEFAULT_PRESETS)
        s.setdefault("name_prefix", "orbit_")
        s.setdefault("max_job_entries", None)
        s.setdefault("extra_sbatch", [])
        s.setdefault("max_active_runs", 6)
        s.setdefault("confirm_over_hours", None)
        s.setdefault("login_node_runs_claude", False)
    h["slurm"] = s
    g = dict(h.get("guard") or {})
    g.setdefault("enabled", True)
    g.setdefault("extra_deny", [])
    h["guard"] = g
    return h


def validate_host(raw) -> dict:
    """Validate a profile as the person submits it (5.2.1); returns it normalised. RunError(bad_request, field) otherwise."""
    if not isinstance(raw, dict):
        raise _bad("bad_request", "A server profile is an object.", "profile")
    hid = raw.get("id")
    if not isinstance(hid, str) or not _HOST_ID.match(hid):
        raise _bad("bad_request", "The server's name is lowercase letters, digits, - and _ (up to 24, starting with a letter).", "id")
    kind = raw.get("kind") or "ssh"
    if kind not in HOST_KINDS:
        raise _bad("bad_request", "The kind of server is slurm, ssh or local.", "kind")
    if "label" in raw and (not isinstance(raw["label"], str) or len(raw["label"]) > 80):
        raise _bad("bad_request", "The label is text of at most 80 characters.", "label")
    ssh = raw.get("ssh", hid)
    if not isinstance(ssh, str) or not _SSH_ALIAS.match(ssh):
        raise _bad("bad_request", "The ssh name is the plain login alias you type after ssh.", "ssh")
    home = raw.get("orbit_home")
    if home is not None and (not isinstance(home, str) or not re.match(r"^(~/)?[A-Za-z0-9._/-]{1,200}$", home) or ".." in home.split("/")):
        raise _bad("bad_request", "The Orbit folder on the server is a plain path.", "orbit_home")
    py = raw.get("python")
    if py is not None and (not isinstance(py, str) or not re.match(r"^[A-Za-z0-9._/+-]{1,120}$", py)):
        raise _bad("bad_request", "The python path is a plain path.", "python")
    for k in ("enabled", "default", "shared_account", "bypass_ok", "grant_ok", "confirm_every_run"):
        if k in raw and not isinstance(raw[k], bool):
            raise _bad("bad_request", "%s is true or false." % k, k)
    for k in ("max_hours", "max_active"):
        if k in raw:
            _int_in(raw[k], 1, 8760 if k == "max_hours" else 64, k, k)
    if "modes_allowed" in raw:
        ma = raw["modes_allowed"]
        if not isinstance(ma, list) or not ma or any(m not in run_text.MODES for m in ma):
            raise _bad("bad_request", "modes_allowed lists Claude's permission modes.", "modes_allowed")
    if "gpu" in raw and raw["gpu"] not in ("never", "ask_person", "ok"):
        raise _bad("bad_request", "gpu is never, ask_person or ok.", "gpu")
    if "claude_auth" in raw and raw["claude_auth"] not in ("login", "token"):
        raise _bad("bad_request", "claude_auth is login or token.", "claude_auth")
    wr = raw.get("write_roots")
    if wr is not None:
        if not isinstance(wr, list):
            raise _bad("bad_request", "write_roots is a list of folders.", "write_roots")
        for r in wr:
            try:
                run_text.canon_folder(r)
            except ValueError as e:
                raise _bad("bad_folder", "write_roots: %s" % e, "write_roots")
    cs = raw.get("claude_search")
    if cs is not None and (not isinstance(cs, list) or any(not isinstance(x, str) or len(x) > 300 or "\n" in x for x in cs)):
        raise _bad("bad_request", "claude_search is a list of paths.", "claude_search")
    for k in ("rules_text", "notes"):
        if k in raw and (not isinstance(raw[k], str) or len(raw[k]) > 4000):
            raise _bad("bad_request", "%s is text of at most 4000 characters." % k, k)
    d = raw.get("defaults")
    if d is not None:
        if not isinstance(d, dict):
            raise _bad("bad_request", "defaults is an object.", "defaults")
        if "hours" in d:
            _int_in(d["hours"], 1, HARD_HOURS, "defaults.hours", "The default hours")
        if d.get("permission") is not None and d.get("permission") not in run_text.MODES:
            raise _bad("bad_request", "The default permission is one of Claude's modes.", "defaults.permission")
        if d.get("model") and not is_claude_model(d.get("model")):
            raise _bad("not_claude", "The default model must be a Claude model.", "defaults.model")
        pr = d.get("prompts")
        if pr is not None and (not isinstance(pr, dict) or pr.get("kind", "wait_then_no") not in PROMPT_KINDS):
            raise _bad("bad_request", "defaults.prompts.kind is wait_then_no, wait_forever or never_ask.", "defaults.prompts")
    s = raw.get("slurm")
    if s is not None:
        if not isinstance(s, dict):
            raise _bad("bad_request", "slurm is an object.", "slurm")
        for k in ("profiles", "extra_sbatch"):
            if k in s and not isinstance(s[k], list):
                raise _bad("bad_request", "slurm.%s is a list." % k, "slurm." + k)
        for p in s.get("profiles") or []:
            if not isinstance(p, dict) or not isinstance(p.get("name"), str) or not p.get("name"):
                raise _bad("bad_request", "Every slurm profile has a name.", "slurm.profiles")
            if "max_wall_s" in p:
                _int_in(p["max_wall_s"], 60, 10 * 365 * 86400, "slurm.profiles", "max_wall_s")
        pre = s.get("presets")
        if pre is not None:
            if not isinstance(pre, dict):
                raise _bad("bad_request", "slurm.presets is an object.", "slurm.presets")
            for name, v in pre.items():
                if not isinstance(v, dict) or not _is_num(v.get("cpus")) or not re.match(r"^[0-9]{1,4}[MG]$", str(v.get("mem") or "")):
                    raise _bad("bad_request", "Preset %s needs cpus and mem such as 4G." % name, "slurm.presets")
        for k in ("max_active_runs", "max_job_entries"):
            if s.get(k) is not None:
                _int_in(s[k], 1, 1000, "slurm." + k, k)
        if s.get("submit_cmd") is not None and (not isinstance(s["submit_cmd"], str) or not re.match(r"^[A-Za-z0-9._/+-]{1,200}$", s["submit_cmd"])):
            raise _bad("bad_request", "slurm.submit_cmd is a plain command or path.", "slurm.submit_cmd")
        np_ = s.get("name_prefix")
        if np_ is not None and (not isinstance(np_, str) or not re.match(r"^[A-Za-z0-9_.-]{0,30}$", np_)):
            raise _bad("bad_request", "slurm.name_prefix is a short plain word.", "slurm.name_prefix")
    if raw.get("guard") is not None and not isinstance(raw["guard"], dict):
        raise _bad("bad_request", "guard is an object.", "guard")
    return normalise_host(raw)


def host_limit(host: dict, cfg: dict) -> int:
    """Effective concurrent runs on one host: min(setting, host.max_active, hard 6, slurm.max_active_runs[, job entries / 2])."""
    lim = min(int(cfg.get("server_runs_max_per_host") or 2), int(host.get("max_active") or 2), HARD_PER_HOST_RUNS)
    if host.get("kind") == "slurm":
        s = host.get("slurm") or {}
        sma = int(s.get("max_active_runs") or 6)
        if s.get("max_job_entries"):
            sma = min(sma, int(s["max_job_entries"]) // 2)
        lim = min(lim, max(sma, 0))
    return max(lim, 0)


def host_max_hours(host: dict) -> int:
    return int(max(1, min(int(host.get("max_hours") or HARD_HOURS), HARD_HOURS)))


def cluster_json(host: dict) -> dict:
    """5.2.4: the profile subset the runner receives with `config set`."""
    h = normalise_host(host)
    s = h.get("slurm") or {}
    if h["kind"] == "slurm":
        max_runs = int(s.get("max_active_runs") or 6)
        if s.get("max_job_entries"):
            max_runs = min(max_runs, int(s["max_job_entries"]) // 2)
    else:
        max_runs = int(h.get("max_active") or 2) * 3
    return {
        "v": 1, "id": h["id"], "kind": h["kind"],
        "submit": {"cmd": s.get("submit_cmd") or "sbatch", "extra": [], "host": s.get("submit_host")},
        "python": h.get("python"), "claude_search": h["claude_search"], "write_roots": h["write_roots"],
        "profiles": copy.deepcopy(s.get("profiles") or []), "name_prefix": s.get("name_prefix") or "orbit_",
        "max_job_entries": s.get("max_job_entries"), "extra_sbatch": list(s.get("extra_sbatch") or []),
        "max_active_runs": max_runs, "prompt_rules": h["rules_text"],
        "gpu": {"allowed": h["gpu"] == "ok", "approval_env": None},
        "guard": copy.deepcopy(h["guard"]), "notes": h["notes"], "claude_auth": h["claude_auth"],
    }


def host_warnings(host: dict) -> list:
    """Plain-language warnings about a stored profile (S-site1), shown by `host_save` and by `doctor`. A slurm profile with no account
    and a plain `sbatch` as the submit command (no site wrapper) renders no `-A` and no log paths, which clusters that insist on an
    account refuse at submit time. A wrapper command (anything but `sbatch`) is the site's own way to choose them, so that is fine."""
    if not isinstance(host, dict) or host.get("kind") != "slurm":
        return []
    s = host.get("slurm") if isinstance(host.get("slurm"), dict) else {}
    cmd = str(s.get("submit_cmd") or "sbatch").strip()
    if os.path.basename(cmd) not in ("sbatch", ""):
        return []
    profiles = [p for p in (s.get("profiles") or []) if isinstance(p, dict)] or [{"name": "default"}]
    bare = [str(p.get("name") or "default") for p in profiles if not (isinstance(p.get("account"), str) and p["account"].strip())]
    if not bare:
        return []
    return ["No Slurm account is set for %s and no submit wrapper is configured, so jobs are sent without -A. Many clusters refuse such "
            "jobs. Set an account on the profile, or set slurm.submit_cmd to the site's submit wrapper." % (
                "profile " + ", ".join(repr(n) for n in bare[:3]) if len(bare) == 1 else "profiles " + ", ".join(repr(n) for n in bare[:3]))]


def host_view(host: dict, *, state: str, active: int, limit: int, last_ok_at: float, doctor, ntfy_pushed: bool) -> dict:
    """The part of a profile the UI and agents may see: never the ssh alias, the Orbit folder, the python, accounts or QOS."""
    s = host.get("slurm") or {}
    return {
        "id": host["id"], "label": host["label"], "kind": host["kind"], "state": state, "defaults": copy.deepcopy(host["defaults"]),
        "limits": {"max_hours": host_max_hours(host), "max_active": int(host.get("max_active") or 2)},
        "notes": host["notes"], "rules_text": host["rules_text"], "shared_account": host["shared_account"],
        "write_roots": list(host["write_roots"]), "bypass_ok": host["bypass_ok"], "modes_allowed": list(host["modes_allowed"]),
        "grant_ok": host["grant_ok"], "confirm_every_run": host["confirm_every_run"], "confirm_over_hours": s.get("confirm_over_hours"),
        "gpu": host["gpu"],
        "presets": {k: {"cpus": v.get("cpus"), "mem": v.get("mem")} for k, v in (s.get("presets") or {}).items() if isinstance(v, dict)},
        "active": active, "limit": limit, "last_ok_at": last_ok_at, "doctor": copy.deepcopy(doctor), "ntfy_pushed": bool(ntfy_pushed),
        "warnings": host_warnings(host),
    }


# ---- StartSpec (5.3.1) --------------------------------------------------------------------------------------------------------
START_DEFAULTS: Dict[str, object] = {
    "op_id": "", "title": "", "tags": [], "host": "", "cwd": "", "create_cwd": False, "task": "", "goal_line": "", "mode": "finish",
    "duration_s": 28800, "start_in_s": 0, "permission": "acceptEdits", "bypass_confirmed": False,
    "prompts": {"kind": "wait_then_no", "minutes": 20}, "plan_first": False, "model": "", "effort": "",
    "limits": {"max_turns": 200, "max_cost_usd": None, "spend_alert_usd": 0, "never_allow": [], "spawn_budget": 0, "on_usage_limit": "wait"},
    "alerts": {"mac": True, "phone": True, "server": False},
    "resources": {"preset": "normal", "cpus": None, "mem_gb": None, "gpu": 0, "gpu_confirmed": False},
    "schedule": {"every_s": None, "prompt": "", "max_fires": None, "catch_up": "skip"},
    "extra_instructions": "", "add_dirs": [], "resume": {"session_id": "", "import_from": "", "from_chat": ""},
    "follow_up_of": "", "parent_run": "", "template": "", "run_id": "",
}
_NESTED = ("prompts", "limits", "alerts", "resources", "schedule", "resume")


def fill_start(spec: dict, host: Optional[dict] = None, cfg: Optional[dict] = None) -> dict:
    """The StartSpec with every key present. A key the caller left out takes the host's default, then the setting, then the
    built-in default; keys outside the StartSpec are dropped. Pure."""
    host = host or {}
    cfg = cfg or {}
    hd = host.get("defaults") or {}
    base = copy.deepcopy(START_DEFAULTS)
    if hd:
        base["duration_s"] = int(hd.get("hours") or cfg.get("server_runs_default_hours") or 8) * 3600
        base["permission"] = hd.get("permission") or cfg.get("server_runs_default_permission") or "acceptEdits"
        base["model"] = hd.get("model") or ""
        base["effort"] = hd.get("effort") or ""
        base["prompts"] = dict(hd.get("prompts") or base["prompts"])
        base["alerts"] = dict(hd.get("alerts") or base["alerts"])
        if hd.get("folder"):
            base["cwd"] = hd["folder"]
    else:
        if cfg.get("server_runs_default_hours"):
            base["duration_s"] = int(cfg["server_runs_default_hours"]) * 3600
        if cfg.get("server_runs_default_permission"):
            base["permission"] = cfg["server_runs_default_permission"]
        if cfg.get("server_runs_prompt_kind"):
            base["prompts"] = {"kind": cfg["server_runs_prompt_kind"], "minutes": int(cfg.get("server_runs_prompt_minutes") or 20)}
        base["alerts"] = {"mac": bool(cfg.get("server_runs_alert_mac", True)), "phone": bool(cfg.get("server_runs_alert_phone", True)),
                          "server": bool(cfg.get("server_runs_alert_server", False))}
    out = base
    for k, v in (spec or {}).items():
        if k not in START_DEFAULTS:
            continue
        if k in _NESTED and isinstance(v, dict):
            merged = dict(out[k])
            merged.update(copy.deepcopy(v))
            out[k] = merged
        else:
            out[k] = copy.deepcopy(v)
    return out


def normalise_start(spec: dict, host: dict, cfg: dict, secret_ok: bool = False) -> dict:
    """Validate a filled StartSpec against its host (5.3.1) and return it normalised. Raises RunError with the codes of 5.5.1
    (the cap, pause and login checks belong to `Runs.start`, which knows the ledger)."""
    s = spec
    cap_h = host_max_hours(host)
    for k in ("title", "task", "goal_line", "extra_instructions", "template"):
        if not isinstance(s.get(k), str):
            raise _bad("bad_request", "%s must be text." % k, k)
    if not isinstance(s.get("tags"), list) or any(not isinstance(t, str) for t in s["tags"]) or len(s["tags"]) > 10:
        raise _bad("bad_request", "tags is a short list of words.", "tags")
    s["tags"] = [_safe(t, 40) for t in s["tags"] if _safe(t, 40)]
    # folder
    try:
        s["cwd"] = run_text.canon_folder(s.get("cwd"))
    except ValueError as e:
        raise _bad("bad_folder", "The folder is not usable: %s." % e, "cwd")
    roots = host.get("write_roots") or []
    if roots and not run_text.inside(s["cwd"], roots):
        raise _bad("bad_folder", "%s only allows runs inside its allowed folders." % host.get("label", host.get("id")), "cwd")
    if not isinstance(s.get("create_cwd"), bool):
        raise _bad("bad_request", "create_cwd is true or false.", "create_cwd")
    if not isinstance(s.get("add_dirs"), list) or len(s["add_dirs"]) > 20:
        raise _bad("bad_folder", "add_dirs is a short list of folders.", "add_dirs")
    dirs = []
    for d in s["add_dirs"]:
        try:
            d = run_text.canon_folder(d)
        except ValueError as e:
            raise _bad("bad_folder", "An extra folder is not usable: %s." % e, "add_dirs")
        if roots and not run_text.inside(d, roots):
            raise _bad("bad_folder", "An extra folder is outside what %s allows." % host.get("label", host.get("id")), "add_dirs")
        dirs.append(d)
    s["add_dirs"] = dirs
    # mode
    if s.get("mode") not in RUNNER_MODE:
        raise _bad("bad_mode", "How the run works must be finish, goal, standby or repeat.", "mode")
    if s["mode"] == "goal" and not s["goal_line"].strip():
        raise _bad("bad_request", "A goal run needs one line saying how it will know it is done.", "goal_line")
    sch = s["schedule"]
    if s["mode"] == "repeat":
        if not _is_num(sch.get("every_s")) or sch["every_s"] < 300:
            raise _bad("bad_request", "A repeating run needs a gap of at least 5 minutes.", "schedule")
        sch["every_s"] = int(sch["every_s"])
    elif sch.get("every_s") is not None:
        sch["every_s"] = None
    if sch.get("max_fires") is not None:
        sch["max_fires"] = _int_in(sch["max_fires"], 1, 100000, "schedule", "Stop after")
    if sch.get("catch_up") not in ("skip", "one"):
        sch["catch_up"] = "skip"
    sch["prompt"] = str(sch.get("prompt") or "")[:4000]
    # permission
    perm = s.get("permission")
    if perm not in run_text.MODES:
        raise _bad("bad_mode", "The permission mode must be one of Claude's: %s." % ", ".join(run_text.MODES), "permission")
    if perm not in host.get("modes_allowed", list(run_text.MODES)):
        raise _bad("bad_mode", "%s does not allow the %s mode." % (host.get("label", host.get("id")), perm), "permission")
    if not isinstance(s.get("bypass_confirmed"), bool) or not isinstance(s.get("plan_first"), bool):
        raise _bad("bad_request", "bypass_confirmed and plan_first are true or false.", "bypass_confirmed")
    if perm == "bypassPermissions":
        if not host.get("bypass_ok", True):
            raise _bad("bypass_forbidden", "%s does not allow runs that bypass permissions." % host.get("label", host.get("id")), "permission")
        if not s["bypass_confirmed"]:
            raise _bad("bypass_not_confirmed", "A run that bypasses permissions needs your explicit confirmation.", "bypass_confirmed")
    # duration and start time
    dur = s.get("duration_s")
    if isinstance(dur, bool) or not _is_num(dur) or dur != int(dur) or int(dur) < 300 or int(dur) > cap_h * 3600:
        raise _bad("bad_duration", "A run lasts between 5 minutes and %d hours on %s." % (cap_h, host.get("label", host.get("id"))), "duration_s")
    s["duration_s"] = int(dur)
    sin = s.get("start_in_s")
    if isinstance(sin, bool) or not _is_num(sin) or sin != int(sin) or int(sin) < 0 or int(sin) > 14 * 86400:
        raise _bad("bad_start_in", "The start delay is between 0 and 14 days.", "start_in_s")
    s["start_in_s"] = int(sin)
    if s["start_in_s"] > 0 and host.get("kind") != "slurm":
        raise _bad("bad_start_in", "Only a Slurm server can start a run later.", "start_in_s")
    # model
    if not is_claude_model(s.get("model")):
        raise _bad("not_claude", "Server runs use Claude. Pick a Claude model.", "model")
    s["model"] = str(s.get("model") or "").strip()
    if s.get("effort") not in EFFORTS:
        raise _bad("bad_request", "Effort is low, medium, high, xhigh or max.", "effort")
    # resources
    res = s["resources"]
    gpu = res.get("gpu")
    if isinstance(gpu, bool) or not _is_num(gpu) or gpu != int(gpu) or int(gpu) < 0 or int(gpu) > 8:
        raise _bad("bad_request", "gpu is a small whole number.", "resources.gpu")
    res["gpu"] = int(gpu)
    if res["gpu"] > 0:
        rule = host.get("gpu", "never")
        if rule == "never":
            raise _bad("gpu_needs_confirm", "%s does not allow GPU jobs for runs." % host.get("label", host.get("id")), "resources.gpu")
        if rule == "ask_person" and res.get("gpu_confirmed") is not True:
            raise _bad("gpu_needs_confirm", "Using a GPU on %s needs your confirmation of the server's rule." % host.get("label", host.get("id")), "resources.gpu")
    presets = (host.get("slurm") or {}).get("presets") or DEFAULT_PRESETS
    if res.get("preset") and res["preset"] not in presets:
        raise _bad("bad_request", "Unknown job size %r on %s." % (res.get("preset"), host.get("label", host.get("id"))), "resources.preset")
    if res.get("cpus") is not None:
        res["cpus"] = _int_in(res["cpus"], 1, 128, "resources.cpus", "CPUs")
    if res.get("mem_gb") is not None:
        res["mem_gb"] = _int_in(res["mem_gb"], 1, 9999, "resources.mem_gb", "Memory")
    # prompts, limits, alerts
    pr = s["prompts"]
    if pr.get("kind") not in PROMPT_KINDS:
        raise _bad("bad_request", "prompts.kind is wait_then_no, wait_forever or never_ask.", "prompts")
    pr["minutes"] = _int_in(pr.get("minutes", 20) if pr.get("minutes") is not None else 20, 0, 720, "prompts", "Minutes to wait")
    if pr["kind"] == "wait_then_no" and pr["minutes"] < 1:
        raise _bad("bad_request", "Wait at least one minute before saying no.", "prompts")
    lim = s["limits"]
    if lim.get("max_turns") is not None:
        lim["max_turns"] = _int_in(lim["max_turns"], 1, 100000, "limits.max_turns", "Max turns")
    if lim.get("max_cost_usd") is not None:
        if not _is_num(lim["max_cost_usd"]) or lim["max_cost_usd"] <= 0:
            raise _bad("bad_request", "The cost cap is a positive number.", "limits.max_cost_usd")
        lim["max_cost_usd"] = float(lim["max_cost_usd"])
    if not _is_num(lim.get("spend_alert_usd") if lim.get("spend_alert_usd") is not None else 0) or (lim.get("spend_alert_usd") or 0) < 0:
        raise _bad("bad_request", "The spend alert is a number of dollars.", "limits.spend_alert_usd")
    lim["spend_alert_usd"] = lim.get("spend_alert_usd") or 0
    lim["spawn_budget"] = _int_in(lim.get("spawn_budget") if lim.get("spawn_budget") is not None else 0, 0, 8, "limits.spawn_budget", "Helper runs")
    if lim.get("on_usage_limit") not in ("wait", "stop"):
        raise _bad("bad_request", "on_usage_limit is wait or stop.", "limits.on_usage_limit")
    na = lim.get("never_allow") or []
    if not isinstance(na, list) or len(na) > 50 or any(not isinstance(p, str) or not p.strip() or len(p) > 200 or "\n" in p for p in na):
        raise _bad("bad_request", "never_allow is a list of short patterns, one per line.", "limits.never_allow")
    lim["never_allow"] = [p.strip() for p in na]
    al = s["alerts"]
    for k in ("mac", "phone", "server"):
        if not isinstance(al.get(k, False), bool):
            raise _bad("bad_request", "alerts.%s is true or false." % k, "alerts")
        al[k] = bool(al.get(k, False))
    # task
    task = s["task"]
    if not task.strip() or len(task) > 20000:
        raise _bad("bad_request", "Say what the run should do (up to 20,000 characters).", "task")
    kinds = run_text.find_secrets(task)
    if kinds and not secret_ok:
        raise _bad("secret_in_task", "The task looks like it contains a secret (%s). Remove it, or start the run from the form and confirm." % ", ".join(kinds), "task")
    if len(s["extra_instructions"]) > 8000 or len(s["goal_line"]) > 2000:
        raise _bad("bad_request", "The extra instructions or the goal are too long.", "extra_instructions")
    rs = s["resume"]
    for k in ("session_id", "import_from", "from_chat"):
        if not isinstance(rs.get(k, ""), str):
            raise _bad("bad_request", "resume.%s must be text." % k, "resume")
        rs[k] = rs.get(k) or ""
    if rs["session_id"] and not re.match(r"^[A-Za-z0-9._-]{1,80}$", rs["session_id"]):
        raise _bad("bad_request", "That session id is not valid.", "resume.session_id")
    if rs["import_from"] and (len(rs["import_from"]) > 400 or "\n" in rs["import_from"] or "\x00" in rs["import_from"]):
        raise _bad("bad_request", "That transcript path is not valid.", "resume.import_from")
    for k in ("follow_up_of", "parent_run"):
        if s[k] and not _RUN_ID.match(str(s[k])):
            raise _bad("bad_request", "%s is a run id." % k, k)
    if s["run_id"] and not _RUN_ID.match(str(s["run_id"])):
        raise _bad("bad_request", "run_id is a run id.", "run_id")
    if s["op_id"] and not _OP_ID.match(str(s["op_id"])):
        raise _bad("bad_request", "op_id is o_ and ten hex characters.", "op_id")
    s["title"] = _safe(s["title"], 60)
    return s


def prompts_policy(p: dict) -> dict:
    """5.3.2: the `prompts` field as the runner's `approval` keys."""
    kind = p.get("kind")
    if kind == "wait_forever":
        return {"policy": "park", "on_timeout": "keep_waiting"}
    if kind == "never_ask":
        return {"policy": "deny"}
    return {"policy": "park", "timeout_s": int(p.get("minutes") or 20) * 60, "on_timeout": "deny"}


def deny_rules(patterns) -> list:
    return [{"tool": "Bash", "pattern": p, "behavior": "deny"} for p in (patterns or [])]


def preset_numbers(host: dict, res: dict) -> Tuple[int, str]:
    presets = (host.get("slurm") or {}).get("presets") or DEFAULT_PRESETS
    p = presets.get(res.get("preset") or "normal") or presets.get("normal") or next(iter(presets.values()), DEFAULT_PRESETS["normal"])
    cpus = res.get("cpus") if res.get("cpus") is not None else p.get("cpus", 2)
    mem = ("%dG" % res["mem_gb"]) if res.get("mem_gb") is not None else str(p.get("mem") or "8G")
    return int(cpus), mem


_HASH_EXCLUDE = ("created", "id", "spec_hash", "runner_sha", "runner_version")


def spec_hash_of(spec: dict) -> str:
    """4.2.1: sha256 of the canonical JSON of everything except created, id, spec_hash, runner_sha, runner_version."""
    body = {k: v for k, v in spec.items() if k not in _HASH_EXCLUDE}
    return "sha256:" + hashlib.sha256(_canon(body)).hexdigest()


def build_runner_spec(start_spec: dict, host: dict, run_id: str, origin: dict, instance: str, created: float) -> dict:
    """5.3.2: StartSpec -> the exact runner spec. Pure and deterministic: no clock and no randomness (the session id is
    uuid5(NAMESPACE_OID, "orbit-run-session:" + run_id)); `created` is ignored by the spec hash; `instance` is the ledger's
    persisted `inst-...` id. Tested by table (RL-06, RL-27)."""
    host = normalise_host(host)
    follow = str((start_spec or {}).get("_follow_session") or "")      # set by Runs.start for follow_up_of (the old run's last session)
    s = fill_start(start_spec, host)
    origin = origin or {}
    lim, res, al = s["limits"], s["resources"], s["alerts"]
    cpus, mem = preset_numbers(host, res)
    if s["resume"]["session_id"]:
        session = {"id": s["resume"]["session_id"], "mode": "resume", "import_from": s["resume"]["import_from"]}
    elif follow:
        session = {"id": follow, "mode": "resume", "import_from": ""}
    else:
        session = {"id": str(uuid.uuid5(uuid.NAMESPACE_OID, "orbit-run-session:" + run_id)), "mode": "new", "import_from": ""}
    perm = s["permission"]
    policy: dict = {"mode": RUNNER_MODE[s["mode"]], "permission_mode": perm}
    if s["plan_first"] and perm != "plan":
        policy["permission_mode"] = "plan"
        policy["plan_first"] = {"then": perm}
    if s["model"]:
        policy["model"] = s["model"]
    if s["effort"]:
        policy["effort"] = s["effort"]
    approval = prompts_policy(s["prompts"])
    approval["rules_user"] = deny_rules(lim.get("never_allow"))
    policy["approval"] = approval
    drive: dict = {}
    if s["mode"] == "goal":
        drive["goal"] = s["goal_line"]
        drive["done_criteria"] = s["goal_line"]
    if s["mode"] == "repeat":
        sch = s["schedule"]
        drive["schedule"] = {"every_s": sch["every_s"], "prompt": sch.get("prompt") or "", "catch_up": sch.get("catch_up") or "skip",
                             "max_fires": sch.get("max_fires")}
    if drive:
        policy["drive"] = drive
    policy["budgets"] = {"max_cost_usd": lim.get("max_cost_usd"), "max_turns": lim.get("max_turns"), "spend_alert_usd": lim.get("spend_alert_usd") or 0}
    policy["limit_policy"] = {"on_limit": lim.get("on_usage_limit") or "wait"}
    notify = {"ntfy": bool(al.get("server")), "private": True, "on": list(DEFAULT_NOTIFY_ON)}
    policy["notify"] = copy.deepcopy(notify)
    prefix = (host.get("slurm") or {}).get("name_prefix") or "orbit_"
    name = prefix + run_id[2:]
    if not re.match(r"^[A-Za-z0-9_.-]{1,40}$", name):
        name = "orbit_" + run_id[2:]
    spec = {
        "v": 1, "id": run_id, "label": _clip(s["title"] or _auto_title(s["task"]), 60), "created": created,
        "origin": {"kind": "app" if origin.get("kind") == "app" else "you", "app": str(origin.get("app") or ""),
                   "client": str(origin.get("client") or ""), "chat_sid": str(origin.get("chat_sid") or ""),
                   "thread": str(origin.get("thread") or ""), "instance": instance},
        "parent": None, "cluster": host["id"], "backend": "sbatch" if host["kind"] == "slurm" else "detached",
        "cwd": s["cwd"], "create_cwd": bool(s["create_cwd"]), "session": session,
        "claude": {"path": None, "min_version": "2.1.0", "auth": host["claude_auth"]},
        "claude_extra": {"model": s["model"], "effort": s["effort"], "fallback_model": "", "add_dirs": list(s["add_dirs"])},
        "prompt": {"text": s["task"], "extra_instructions": s["extra_instructions"]},
        "mode": RUNNER_MODE[s["mode"]], "duration_s": int(s["duration_s"]), "start_in_s": int(s["start_in_s"]),
        "resources": {"preset": res.get("preset") or "", "cpus": cpus, "mem": mem, "gpu": int(res.get("gpu") or 0), "account": None},
        "launch": {"name": name}, "spawn": {"budget": int(lim.get("spawn_budget") or 0), "depth": 0, "root": run_id},
        "notify": notify, "policy": policy,
    }
    spec["spec_hash"] = spec_hash_of(spec)
    spec["runner_sha"] = ""
    spec["runner_version"] = ""
    return spec


# ---- display states and cards (5.8, 5.4.3) -----------------------------------------------------------------------------------
_DISPLAY = {
    "launching": ("Starting", "gray", "Orbit is setting this run up on the server."),
    "offline": ("Can't reach server", "warn", "Orbit can't reach the server. The run is probably still working."),
    "silent": ("Not responding", "warn", "The server is reachable, but the run has not reported for a while."),
    "queued": ("Waiting for a slot", "gray", "Waiting for a free slot on the server. It starts by itself."),
    "starting": ("Starting", "gray", "The server is starting Claude."),
    "running": ("Working", "accent", "Claude is working on the task."),
    "idle": ("Standing by", "gray", "Claude is waiting for your next message."),
    "needs_you": ("Needs you", "warn", "Claude is waiting for your answer."),
    "waiting_limit": ("Waiting for usage to reset", "warn", "Claude's usage limit was reached. The run carries on when it resets."),
    "needs_login": ("Needs sign-in", "err", "Claude is not signed in on the server. The run waits for you to sign in."),
    "paused": ("Paused", "gray", "The run is paused until you resume it."),
    "finishing": ("Finishing up", "accent", "The run is wrapping up and writing its report."),
    "finished": ("Finished", "ok", "The run finished."),
    "failed": ("Failed", "err", "The run could not finish."),
    "stopped": ("Stopped", "gray", "The run was stopped."),
    "expired": ("Time ran out", "gray", "The time you set ran out before the run finished."),
    "lost": ("Lost", "err", "The server has no record of this run."),
}
_STATE_KEY = {"queued": "queued", "starting": "starting", "running": "running", "idle": "idle", "waiting_approval": "needs_you",
              "waiting_limit": "waiting_limit", "needs_login": "needs_login", "paused": "paused", "finishing": "finishing",
              "completed": "finished", "failed": "failed", "stopped": "stopped", "expired": "expired", "lost": "lost",
              "launching": "launching"}
_NEEDS_FLAGS = ("question", "blocked")
_STUCK_TEXT = {"count": "it has already been restarted as often as Orbit allows", "off": "automatic restarts are switched off",
               "paused": "all runs are stopped or server runs are switched off", "skipped": "the server says it cannot be restarted",
               "released": "it was released to a chat", "trashed": "it is in the bin"}


def _display(key: str) -> dict:
    label, tone, tip = _DISPLAY[key]
    return {"key": key, "label": label, "tone": tone, "tip": tip}


def _attention_kinds(rec: dict) -> list:
    return [a.get("kind") for a in ((rec.get("last") or {}).get("attention") or []) if isinstance(a, dict)]


def display_state(rec: dict, now: Optional[float] = None) -> dict:
    """5.8: {"key", "label", "tone", "tip"} for a ledger record (terminal and launching first, then the offline and silent
    overlays, then the server state)."""
    now = time.time() if now is None else now
    state = rec.get("state") or "launching"
    if state == "launching":
        return _display("launching")
    if state in TERMINAL_STATES:
        d = _display(_STATE_KEY[state])
        if state == "failed" and rec.get("dead_supervisor"):       # S5: the run did not fail, its server job died
            d["tip"] = ("The server job died and Orbit could not restart it. It needs you: continue it from here." if rec.get("recover_stuck")
                        else "The server job died; Orbit is restarting it.")
        return d
    last = rec.get("last") or {}
    if rec.get("host_state") == "unreachable" and rec.get("unreachable_since_at") and now - rec["unreachable_since_at"] > 60:
        return _display("offline")
    hb = last.get("hb_age_s")
    if state in ("running", "idle") and rec.get("host_state") != "unreachable" and _is_num(hb) and hb > 3 * HEARTBEAT_INTERVAL_S:
        return _display("silent")
    if state in ("running", "idle", "finishing", "paused") and any(k in _NEEDS_FLAGS for k in _attention_kinds(rec)):
        return _display("needs_you")
    return _display(_STATE_KEY.get(state, "running"))


def _local(rec: dict, ts):
    """A server timestamp on the Mac's clock (the ledger never compares the two; it only shifts a number by the last skew)."""
    if not _is_num(ts):
        return None
    return float(ts) + float(rec.get("skew_s") or 0.0)


def _preview(v, limit: int = 300) -> str:
    if isinstance(v, (dict, list)):
        try:
            v = json.dumps(v, ensure_ascii=False, sort_keys=True)
        except (TypeError, ValueError):
            v = str(v)
    return _safe(v, limit)


_APPROVAL_KEYS = ("command", "file_path", "path", "pattern", "url", "query", "notebook_path")     # the runner's input_text order
APPROVAL_PREVIEW_CHARS = 600         # what the runner parks (clip(text, 600)): all of it is shown
APPROVAL_LIST_CHARS = 2000


def approval_view(v, limit: int = APPROVAL_PREVIEW_CHARS) -> Tuple[str, bool]:
    """What a person is asked to approve, as text: (text, truncated). Unlike `_preview` it keeps the line breaks and never cuts silently:
    the text is the whole input up to `limit` characters, then an explicit "... N more characters" marker; an input the server itself
    cut (the runner's `clip` ends in an ellipsis at 600 characters, a stored input larger than 8 KB is `{"_clipped": ...}`) is flagged
    `truncated` and says so. The card shows a "cut, deny if unsure" line when `truncated` is true."""
    clipped = False
    if isinstance(v, dict) and isinstance(v.get("_clipped"), str):
        v, clipped = v["_clipped"], True
    elif isinstance(v, dict):
        for k in _APPROVAL_KEYS:
            if isinstance(v.get(k), str):
                v = v[k]
                break
    if isinstance(v, (dict, list)):
        try:
            v = json.dumps(v, ensure_ascii=False, sort_keys=True)
        except (TypeError, ValueError):
            v = str(v)
    s = "" if v is None else str(v)
    if len(s) >= APPROVAL_PREVIEW_CHARS and s.endswith("\u2026"):
        clipped = True
    t = run_text.sanitise_run_text(s, max(limit * 4, 4000), redact=run_text.redact).strip()
    cut_by_sanitiser = "\n[... cut at " in t[-60:]
    truncated = clipped or cut_by_sanitiser
    if len(t) > limit:
        hidden = len(t) - limit
        t = t[:limit] + "\u2026 %d more characters" % hidden
        truncated = True
    elif clipped:
        t = t + " \u2026 (the rest is not shown)"
    return t, truncated


def needs_you_of(rec: dict) -> list:
    if rec.get("state") in TERMINAL_STATES or rec.get("state") == "launching":
        return []
    out = []
    for p in (rec.get("last") or {}).get("parked") or []:
        if not isinstance(p, dict) or not p.get("req"):
            continue
        text, truncated = approval_view(p.get("input"))
        out.append({"id": "run:%s:%s" % (rec["id"], p["req"]), "kind": p.get("kind") or "tool", "tool": _safe(p.get("tool"), 60),
                    "preview": text, "truncated": truncated, "asked_at": _local(rec, p.get("ts")),
                    "auto_deny_at": _local(rec, p.get("timeout_at")) if p.get("on_timeout") != "keep_waiting" else None})
    return out


def safe_info(rec: dict) -> dict:
    """5.5.3: which "safe to turn off your Mac" sentence applies: {"key": safe_off|slot_wait|starting_wait|"", "end_at", "queue_end_at"}."""
    state = rec.get("state")
    if state in TERMINAL_STATES:
        return {"key": "", "end_at": None, "queue_end_at": None}
    last = rec.get("last") or {}
    queue_end = None
    if _is_num(last.get("queue_wait_left_s")) and rec.get("last_seen_at"):
        queue_end = rec["last_seen_at"] + last["queue_wait_left_s"]
    if not (rec.get("launch") or {}).get("safe_to_close"):
        return {"key": "starting_wait", "end_at": None, "queue_end_at": None}
    if last.get("deadline_ts") is not None:
        return {"key": "safe_off", "end_at": rec.get("ends_at") or None, "queue_end_at": None}
    if state == "queued":
        return {"key": "slot_wait", "end_at": None, "queue_end_at": queue_end}
    return {"key": "safe_off", "end_at": rec.get("ends_at") or None, "queue_end_at": None}


def recovery_of(rec: dict) -> Optional[dict]:
    """S5: what the person is told about a run whose server job died: None when nothing like that happened, else
    {"died": bool (it is failed now because the job died), "restarted": n times Orbit restarted it, "needs_you": bool, "text": sentence}."""
    n = int(rec.get("recover_count") or 0)
    dead = rec.get("state") == "failed" and bool(rec.get("dead_supervisor"))
    if not dead and not n:
        return None
    stuck = dead and bool(rec.get("recover_stuck"))
    if stuck:
        text = "The server job died and Orbit could not restart it: %s." % _STUCK_TEXT.get(rec.get("recover_stuck"), "it needs you")
    elif dead:
        text = "The server job died; Orbit is restarting it."
    else:
        text = "The server job died; Orbit restarted it%s." % ("" if n == 1 else " (%d times)" % n)
    return {"died": dead, "restarted": n, "needs_you": stuck, "text": text}


def card_of(rec: dict, now: Optional[float] = None) -> dict:
    """5.4.3 `Card` for a ledger record."""
    now = time.time() if now is None else now
    last = rec.get("last") or {}
    result = rec.get("result") or {}
    state = rec.get("state") or "launching"
    terminal = state in TERMINAL_STATES
    ends_at = rec.get("ends_at") or None
    srv = rec.get("server") or {}
    steps = (rec.get("launch") or {}).get("steps") or []
    step = next((s.get("id") for s in steps if s.get("state") not in ("done",)), "")
    safe = safe_info(rec)
    org = rec.get("origin") or {}
    lim = last.get("limits") or {}
    spec = rec.get("spec") or {}
    perm = rec.get("permission_now") or last.get("permission_mode") or spec.get("permission") or ""
    return {
        "id": rec["id"], "title": rec.get("title") or "", "tags": list(rec.get("tags") or []),
        "host": {"id": rec.get("host_id") or "", "label": rec.get("host_label") or rec.get("host_id") or "", "kind": rec.get("host_kind") or ""},
        "cwd": rec.get("cwd") or "", "state": state, "substate": rec.get("substate"), "display": display_state(rec, now),
        "mode": spec.get("mode") or "", "permission": perm,
        "origin": {"kind": org.get("kind") or "you", "app": org.get("app") or "", "thread": org.get("thread") or ""},
        "local_sid": rec.get("local_sid") or "",
        "started_at": srv.get("first_running_at") or srv.get("launch_confirmed_at") or rec.get("created_at") or 0,
        "finished_at": (result.get("finished_at") or rec.get("state_since_at") or None) if terminal else None,
        "ends_at": ends_at, "left_s": (max(0, int(ends_at - now)) if (ends_at and not terminal) else None),
        "turns": _i(last.get("turns") if last.get("turns") is not None else result.get("turns", 0)),
        "cost_usd": _f(last.get("cost_usd") if last.get("cost_usd") is not None else result.get("cost_usd", 0)),
        "cost_note": COST_NOTE, "files_changed": _i(last.get("files_changed")) or len(result.get("files") or []),
        "last_text": _safe(last.get("last_text"), 300), "needs_you": needs_you_of(rec),
        "attention": [{"kind": a.get("kind"), "since_at": _local(rec, a.get("since")), "count": a.get("count", 1)}
                      for a in (last.get("attention") or []) if isinstance(a, dict)],
        "host_state": rec.get("host_state") or "ok", "last_seen_at": rec.get("last_seen_at") or 0, "unread": bool(rec.get("unread")),
        "pinned": bool(rec.get("pinned")), "archived": bool(rec.get("archived")),
        "safe_to_close": bool((rec.get("launch") or {}).get("safe_to_close")), "safe": safe, "queue_end_at": safe.get("queue_end_at"),
        "launch_step": step if state == "launching" or not (rec.get("launch") or {}).get("safe_to_close") else "",
        "usage": {"five_hour": lim.get("five_hour"), "seven_day": lim.get("seven_day"), "wait_until_at": _local(rec, lim.get("wait_until"))},
        "parent": rec.get("parent") or "", "children_n": len(rec.get("children") or []),
        "synced_final": bool(rec.get("synced_final")), "released": bool(rec.get("released")), "cleaned": bool(rec.get("cleaned")),
        "recovery": recovery_of(rec),
    }


_BLANK_HOSTREC = {"last_ok_at": 0, "last_fail_at": 0, "fails": 0, "backoff_s": 0, "skew_s": 0.0, "doctor": None, "doctor_auth": "",
                  "runner": {"sha256": "", "version": "", "cluster_sha": ""}, "ntfy_pushed": False, "catch_up": False, "gc_at": 0}


# The doctor (5.2.5): how bad a runner check is, and the id Orbit shows a failed runner check under when it is not its own.
_CHECK_RANK = {"fail": 3, "warn": 2, "ok": 1, "skip": 0}
_CHECK_SHOWN_AS = {"free": "disk", "ulimits": "limits", "logind": "persist", "submit": "slurm"}
_CHECK_FAILED = {                                       # fixed sentences: a runner's detail holds paths and account names
    "python": ("Python on %s can't be used by the run manager.", "setup"),
    "disk": ("The disk is almost full on %s.", None),
    "persist": ("%s may stop a run when you disconnect. See the server notes.", None),
    "slurm": ("Slurm can't be used from %s.", "setup"),
    "home": ("The run manager's folder on %s can't be written.", "setup"),
    "flock": ("The file system on %s can't lock files, so runs aren't safe there.", None),
    "nfs": ("The shared file system check failed on %s.", None),
}


def _worse(a: dict, b: Optional[dict]) -> bool:
    return b is None or _CHECK_RANK.get(a.get("status"), 1) > _CHECK_RANK.get(b.get("status"), 1)


def _profile_names(host: dict, checks: list) -> str:
    """Which slurm profiles these `submit` checks ("<profile>: <what sbatch said>") are about, as words for the UI; "" when none can
    be named. What sbatch said is never repeated, and a profile whose name gives away an account is not named."""
    profiles = [p for p in ((host.get("slurm") or {}).get("profiles") or []) if isinstance(p, dict)]
    accounts = [str(p["account"]).lower() for p in profiles if p.get("account")]
    qos = [str(p["qos"]).lower() for p in profiles if p.get("qos")]
    out: list = []
    for c in checks:
        d = c.get("detail") if isinstance(c.get("detail"), str) else ""
        name = max((str(p.get("name")) for p in profiles if p.get("name") and d.startswith("%s: " % p["name"])), key=len, default="")
        low = name.lower()
        if not name or low in qos or any(a == low or (len(a) >= 3 and a in low) for a in accounts):
            continue
        shown = repr(_safe(name, 40))
        if shown not in out:
            out.append(shown)
    if not out:
        return ""
    return "the profile%s %s" % ("" if len(out) == 1 else "s", ", ".join(out[:3]))


class Runs:
    """The Orbit side of server runs. Thread-safe: one RLock guards ledger mutation and is never held across an ssh call."""

    # `start` runs the launch worker in a thread of its own; a test sets this False and the worker then runs inline.
    ASYNC_LAUNCH = True

    def __init__(self, *, client: RunnerClient, settings: Callable, save_settings: Optional[Callable] = None, now=time.time,
                 mono=time.monotonic, chats: "ChatStore", engine: "EngineHooks", emit: Optional[Callable] = None,
                 rand: Optional[Callable] = None, sleep=time.sleep):
        # settings() -> dict of the server_runs_* keys (section 9) plus push_ntfy_url and push_private
        # emit(event: dict) is the notification sink supplied by orbit-ui; listeners (add_listener) are the in-process
        # consumers (RunBackend). Both get every event (5.6.4), emit first.
        # rand(n) -> hex string of n characters for ids (tests inject a counter).
        # save_settings(patch) persists validated server_runs_* keys.
        self.client = client
        self.settings_fn = settings
        self.save_settings_fn = save_settings
        self.now = now
        self.mono = mono
        self.chats = chats
        self.engine = engine
        self.emit = emit
        self.rand = rand or _hex
        self.sleep = sleep
        self._jitter = random.uniform                      # tests replace it; uniform(a, b)
        self._lock = threading.RLock()
        self._listeners: list = []
        self._dirty = False
        self._flushed_mono = mono() - 10.0
        self._last_written: Optional[bytes] = None
        self._next_poll: Dict[str, float] = {}
        self._launching: set = set()
        self._tailbuf: Dict[str, dict] = {}
        self._visible_until = 0.0
        self._watch: Dict[str, float] = {}
        self._import_q: list = []
        self._import_cv = threading.Condition()
        self._hosts_cache: tuple = (None, [])
        self._stop_ev = threading.Event()
        self._threads: list = []
        self._busy_hosts: set = set()
        self._importing: set = set()
        self._ctx = threading.local()
        self._housekeeping_at = 0.0
        self._last_wall = now()
        self._last_mono = mono()
        self.readonly = False                              # True when another Orbit holds the ledger (see _take_ledger_lock)
        self._lock_fh = None
        self._led = self._load_ledger()
        self._init_away()

    # ---- ledger (5.3.3) -----------------------------------------------------------------------------------------------------
    def _new_ledger(self) -> dict:
        return {"schema": 1, "rev": 0, "saved_at": 0, "instance": "inst-" + self.rand(8), "last_active_at": self.now(),
                "kill_switch": {"on": False, "since_at": 0, "why": ""}, "runs": {}, "digest": [], "hosts": {},
                "templates_file": "config/run-templates.json"}

    def _load_ledger(self) -> dict:
        data = None
        raw = None
        for path in (RUNS_FILE, RUNS_FILE + ".bak"):
            try:
                with open(path, "rb") as fh:
                    blob = fh.read()
                cand = json.loads(blob.decode("utf-8"))
                if isinstance(cand, dict) and isinstance(cand.get("runs"), dict):
                    data, raw = cand, blob
                    break
            except (OSError, ValueError):
                continue
        if data is None:
            led = self._new_ledger()
            self._dirty = True
            return led
        self._last_written = raw
        led = data
        led.setdefault("schema", 1)
        led.setdefault("rev", 0)
        led.setdefault("kill_switch", {"on": False, "since_at": 0, "why": ""})
        led.setdefault("digest", [])
        led.setdefault("hosts", {})
        led.setdefault("last_active_at", 0)
        if not led.get("instance"):
            led["instance"] = "inst-" + self.rand(8)
        for rec in led["runs"].values():
            if isinstance(rec, dict):
                self._rec_defaults(rec)
        return led

    @staticmethod
    def _rec_defaults(rec: dict) -> dict:
        rec.setdefault("tags", [])
        rec.setdefault("ops", [])
        rec.setdefault("timeline", [])
        rec.setdefault("audit", [])
        rec.setdefault("notified", {})
        rec.setdefault("notices_seen", [])
        rec.setdefault("notice_log", [])
        rec.setdefault("children", [])
        rec.setdefault("cursors", {"events": 0, "notices": 0, "transcripts": {}})
        rec["cursors"].setdefault("transcripts", {})
        rec.setdefault("server", {})
        rec.setdefault("launch", {"steps": [], "safe_to_close": False, "safe_since_at": 0})
        rec.setdefault("import", {"messages": 0, "mirror_bytes": 0, "remote_bytes": 0, "catching_up": False, "partial": False, "last_import_at": 0})
        rec.setdefault("result", {"state": "", "summary": "", "report_md": "", "report_source": "", "files": [], "cost_usd": 0, "turns": 0,
                                  "finished_at": 0, "imported": False})
        rec.setdefault("host_state", "ok")
        rec.setdefault("synced_final", False)
        rec.setdefault("recover_count", 0)
        rec.setdefault("parent", "")
        return rec

    def _commit(self, urgent: bool = False, bump: bool = True) -> None:
        """Mark the ledger changed. `bump` raises `rev` (what the UI's `since_rev` watches); `urgent` writes it now."""
        with self._lock:
            if bump:
                self._led["rev"] = int(self._led.get("rev") or 0) + 1
            self._dirty = True
            if urgent:
                self._flush(force=True)

    def _take_ledger_lock(self) -> bool:
        """An exclusive, non-blocking flock on `runs.json.lock` (local disk). True when this process now owns the ledger. When another
        Orbit on the same data folder holds it, this instance is read-only: it never writes the file, never syncs and refuses to start
        or steer runs (two writers would overwrite each other's runs, ops and cursors)."""
        with self._lock:
            if self._lock_fh is not None:
                return True
            try:
                import fcntl
            except ImportError:                              # not a POSIX system: no lock to take
                return True
            _guard_test_write(RUNS_FILE + ".lock")
            try:
                os.makedirs(os.path.dirname(RUNS_FILE) or ".", exist_ok=True)
                fh = open(RUNS_FILE + ".lock", "a+")
            except OSError as e:
                log.warning("server runs: could not open the ledger lock: %s", e)
                return True
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except (OSError, IOError):
                fh.close()
                self.readonly = True
                log.warning("server runs: another Orbit already owns %s; this one stays read-only", RUNS_FILE)
                return False
            self._lock_fh = fh
            self.readonly = False
            return True

    def _release_ledger_lock(self) -> None:
        with self._lock:
            fh, self._lock_fh = self._lock_fh, None
        if fh is not None:
            try:
                fh.close()                                   # closing the descriptor drops the flock
            except OSError:
                pass

    def _refuse_if_readonly(self) -> None:
        if self.readonly:
            raise RunError("conflict", "Another Orbit on this computer is already running server runs. Use that one.")

    def _flush(self, force: bool = False) -> None:
        """Write the ledger at most once per second (always when `force`)."""
        with self._lock:
            if self.readonly:
                return
            if not force and (not self._dirty or self.mono() - self._flushed_mono < 1.0):
                return
            self._led["saved_at"] = self.now()
            for attempt in range(4):
                try:
                    data = _dump(self._led)
                    break
                except RuntimeError:                                  # another thread added a key while it was written out: once more
                    if attempt == 3:
                        raise
            try:
                if self._last_written is not None:
                    _atomic_write(RUNS_FILE + ".bak", self._last_written)
                _atomic_write(RUNS_FILE, data)
            except OSError as e:
                log.warning("server runs: could not write the ledger: %s", e)
                return
            self._last_written = data
            self._dirty = False
            self._flushed_mono = self.mono()

    def flush(self) -> None:
        self._flush(force=True)

    def _init_away(self) -> None:
        """5.6.4: Orbit is "away" after a restart that follows a gap of more than 180 s; the first poll of every host is then a catch-up."""
        now = self.now()
        la = float(self._led.get("last_active_at") or 0)
        if la and now - la > AWAY_GAP_S:
            self._mark_away(la)
        self._led["last_active_at"] = now
        self._dirty = True
        order = [h["id"] for h in self._hosts_file()]
        for i, hid in enumerate(order):
            self._next_poll[hid] = 0.0 if i == 0 else self.mono() + 1.5 * i

    def _mark_away(self, since_at: float) -> None:
        with self._lock:
            self._led["away_since_at"] = since_at
            for h in self._hosts_file():
                self._hostrec(h["id"])["catch_up"] = True
            for hid in list(self._led.get("hosts", {})):
                self._led["hosts"][hid]["catch_up"] = True
            self._dirty = True

    @property
    def _mute(self) -> bool:
        """True while a record that was just adopted is applied for the first time: its past makes no notifications."""
        return bool(getattr(self._ctx, "mute", False))

    @_mute.setter
    def _mute(self, v: bool) -> None:
        self._ctx.mute = bool(v)

    @property
    def _catching_up(self) -> bool:
        """True while the first poll after Orbit was away is applied (5.6.4): its events also become digest items."""
        return bool(getattr(self._ctx, "catch", False))

    @_catching_up.setter
    def _catching_up(self, v: bool) -> None:
        self._ctx.catch = bool(v)

    def rev(self) -> int:
        return int(self._led.get("rev") or 0)

    def add_listener(self, fn) -> None:
        """fn(event) for every event; exceptions are swallowed and logged."""
        with self._lock:
            if fn not in self._listeners:
                self._listeners.append(fn)

    def _hostrec(self, host_id: str) -> dict:
        hosts = self._led.setdefault("hosts", {})
        hr = hosts.get(host_id)
        if hr is None:
            hr = copy.deepcopy(_BLANK_HOSTREC)
            hosts[host_id] = hr
        else:
            for k, v in _BLANK_HOSTREC.items():
                hr.setdefault(k, copy.deepcopy(v))
        return hr

    def _rec(self, run_id) -> dict:
        rec = self._led["runs"].get(run_id) if isinstance(run_id, str) else None
        if rec is None:
            raise RunError("not_found", "There is no such run.", field="id")
        return rec

    def _visible(self) -> list:
        return [r for r in self._led["runs"].values() if not r.get("trash_at")]

    def _tl(self, rec: dict, kind: str, text: str, who: str = "server", at: Optional[float] = None) -> None:
        rec["timeline"].append({"at": at if at is not None else self.now(), "kind": kind, "text": _clip(text, 300), "who": who})
        if len(rec["timeline"]) > MAX_TIMELINE:
            del rec["timeline"][:len(rec["timeline"]) - MAX_TIMELINE]

    def _audit(self, rec: dict, who: str, where: str, what: str) -> None:
        rec["audit"].append({"at": self.now(), "who": who, "where": where, "what": _clip(what, 200)})
        if len(rec["audit"]) > 200:
            del rec["audit"][:len(rec["audit"]) - 200]

    # ---- settings (section 9) -----------------------------------------------------------------------------------------------
    def _cfg(self) -> dict:
        """The effective settings: every server_runs_* key plus push_*. A stored value that is of the wrong type or outside the ranges and
        choices of `settings_validate` falls back to the default (the generic settings route can store anything, and a retention of 0
        days or a permission of bypassPermissions must not take effect because of that)."""
        try:
            raw = self.settings_fn() or {}
        except Exception:
            raw = {}
        out = copy.deepcopy(SETTINGS_DEFAULTS)
        for k, dv in SETTINGS_DEFAULTS.items():
            v = raw.get(k)
            if v is None:
                continue
            if isinstance(dv, bool):
                if isinstance(v, bool):
                    out[k] = v
            elif isinstance(dv, int):
                if _is_num(v) and v == v and abs(v) != float("inf") and v == int(v):
                    lo, hi = SETTINGS_RANGES.get(k, (None, None))
                    if (lo is None or int(v) >= lo) and (hi is None or int(v) <= hi):
                        out[k] = int(v)
            elif isinstance(dv, dict):
                if isinstance(v, dict):
                    q = dict(dv)
                    for a, b in v.items():
                        if a not in dv:
                            continue
                        if k == "server_runs_quiet":
                            if (a == "on" and not isinstance(b, bool)) or (a in ("from", "to") and not _hhmm_ok(b)):
                                continue
                        q[a] = b
                    out[k] = q
            elif isinstance(v, str):
                if k in SETTINGS_CHOICES:
                    if v in SETTINGS_CHOICES[k]:
                        out[k] = v
                elif k == "server_runs_default_host":
                    if v == "" or _HOST_ID.match(v):
                        out[k] = v
                else:
                    out[k] = v
        out["push_ntfy_url"] = str(raw.get("push_ntfy_url") or "").strip()
        out["push_private"] = bool(raw.get("push_private"))
        return out

    def settings(self) -> dict:
        """The server_runs_* keys with their current values (section 9)."""
        c = self._cfg()
        return {k: c[k] for k in SETTINGS_DEFAULTS}

    def settings_validate(self, patch: dict) -> dict:
        """RunError(bad_request, field=<key>) for an unknown key or invalid value; returns the normalised patch."""
        if not isinstance(patch, dict):
            raise _bad("bad_request", "The settings change must be an object.", "patch")
        out: dict = {}
        for k, v in patch.items():
            if k not in SETTINGS_DEFAULTS:
                raise _bad("bad_request", "%s is not a server-run setting." % k, k)
            dv = SETTINGS_DEFAULTS[k]
            if isinstance(dv, bool):
                if not isinstance(v, bool):
                    raise _bad("bad_request", "%s is true or false." % k, k)
                out[k] = v
            elif k in SETTINGS_RANGES:
                lo, hi = SETTINGS_RANGES[k]
                out[k] = _int_in(v, lo if lo is not None else 0, hi, k, k)
            elif k in SETTINGS_CHOICES:
                if v not in SETTINGS_CHOICES[k]:
                    raise _bad("bad_request", "%s must be one of %s." % (k, ", ".join(SETTINGS_CHOICES[k])), k)
                out[k] = v
            elif k == "server_runs_default_host":
                if not isinstance(v, str) or (v and not _HOST_ID.match(v)):
                    raise _bad("bad_request", "The default server is a server name or empty.", k)
                out[k] = v
            elif k == "server_runs_quiet":
                if not isinstance(v, dict) or not isinstance(v.get("on", False), bool) or not _hhmm_ok(v.get("from", "22:00")) or not _hhmm_ok(v.get("to", "07:00")):
                    raise _bad("bad_request", "Quiet hours are {on, from, to} with times like 22:00.", k)
                out[k] = {"on": bool(v.get("on", False)), "from": v.get("from", "22:00"), "to": v.get("to", "07:00")}
            else:
                out[k] = v
        return out

    def settings_set(self, patch: dict) -> dict:
        """Validate, persist through save_settings, return settings()."""
        norm = self.settings_validate(patch)
        if norm and self.save_settings_fn is not None:
            self.save_settings_fn(norm)
        self._commit()
        return self.settings()

    # ---- host profiles (5.2) ------------------------------------------------------------------------------------------------
    def _raw_hosts(self) -> list:
        try:
            raw = _read_json(HOSTS_FILE)
        except (OSError, ValueError):
            return []
        items = raw.get("hosts") if isinstance(raw, dict) else raw
        return [h for h in (items or []) if isinstance(h, dict)]

    def _hosts_file(self) -> list:
        try:
            st = os.stat(HOSTS_FILE)
        except OSError:
            self._hosts_cache = (None, [])
            return []
        key = (HOSTS_FILE, st.st_mtime_ns, st.st_size)
        if self._hosts_cache[0] == key:
            return self._hosts_cache[1]
        hosts, seen = [], set()
        for h in self._raw_hosts():
            hid = h.get("id")
            if isinstance(hid, str) and _HOST_ID.match(hid) and hid not in seen:
                seen.add(hid)
                hosts.append(normalise_host(h))
        self._hosts_cache = (key, hosts)
        return hosts

    def _host(self, host_id, *, enabled: bool = False) -> dict:
        """The normalised profile of a configured host. RunError(bad_host) when unknown; RunError(host_disabled) when `enabled`."""
        for h in self._hosts_file():
            if h["id"] == host_id:
                if enabled and not h["enabled"]:
                    raise RunError("host_disabled", "%s is turned off in Server runs settings." % h["label"], field="host")
                return h
        raise RunError("bad_host", "There is no server called %r." % (host_id if isinstance(host_id, str) else ""), field="host")

    def _host_or_none(self, host_id) -> Optional[dict]:
        try:
            return self._host(host_id)
        except RunError:
            return None

    def _count_active(self, host_id: Optional[str] = None) -> int:
        n = 0
        for r in self._led["runs"].values():
            if r.get("state") in TERMINAL_STATES:
                continue
            if host_id is not None and r.get("host_id") != host_id:
                continue
            n += 1
        return n

    def _host_state(self, host: dict) -> str:
        if not host["enabled"]:
            return "disabled"
        hr = self._hostrec(host["id"])
        if hr["fails"] >= 1 and hr["last_fail_at"] >= hr["last_ok_at"]:
            return "unreachable"
        d = self._stored_doctor(hr, host)
        if d and d.get("state"):
            return d["state"]
        return "ready" if hr["last_ok_at"] > 0 else "not_set_up"

    def hosts(self) -> list[dict]:
        """One view per host; never the ssh alias, orbit_home, python, accounts or QOS: {id,label,kind,state,defaults,
        limits:{max_hours,max_active},notes,rules_text,shared_account,write_roots,bypass_ok,modes_allowed,grant_ok,
        confirm_every_run,confirm_over_hours,gpu,presets:{name:{cpus,mem}},active,limit,last_ok_at,doctor,ntfy_pushed,warnings:[text]}"""
        cfg = self._cfg()
        dev = os.environ.get("ORBIT_RUNS_DEV") == "1"
        out = []
        with self._lock:
            for h in self._hosts_file():
                if h["kind"] == "local" and not dev:
                    continue
                hr = self._hostrec(h["id"])
                out.append(host_view(h, state=self._host_state(h), active=self._count_active(h["id"]), limit=host_limit(h, cfg),
                                     last_ok_at=hr["last_ok_at"], doctor=self._stored_doctor(hr, h), ntfy_pushed=hr.get("ntfy_pushed")))
        return out

    def host_get(self, host_id) -> dict:
        """The full profile (private); raises RunError(not_found)."""
        for h in self._hosts_file():
            if h["id"] == host_id:
                return copy.deepcopy(h)
        raise RunError("not_found", "There is no such server.", field="id")

    def host_save(self, profile: dict) -> dict:
        """Validate (5.2.1) and store; returns the view."""
        norm = validate_host(profile)
        raw = copy.deepcopy(profile)
        with self._lock:
            items = self._raw_hosts()
            for i, h in enumerate(items):
                if h.get("id") == raw["id"]:
                    items[i] = raw
                    break
            else:
                items.append(raw)
            if raw.get("default"):
                for h in items:
                    if h.get("id") != raw["id"]:
                        h["default"] = False
            _atomic_write(HOSTS_FILE, _dump({"v": 1, "hosts": items}))
            self._hosts_cache = (None, [])
            for rec in self._led["runs"].values():
                if rec.get("host_id") == norm["id"]:
                    rec["host_label"], rec["host_kind"] = norm["label"], norm["kind"]
            self._hostrec(norm["id"])
            self._commit()
        cfg = self._cfg()
        hr = self._hostrec(norm["id"])
        return host_view(norm, state=self._host_state(norm), active=self._count_active(norm["id"]), limit=host_limit(norm, cfg),
                         last_ok_at=hr["last_ok_at"], doctor=self._stored_doctor(hr, norm), ntfy_pushed=hr.get("ntfy_pushed"))

    def host_delete(self, host_id, force=False) -> None:
        """Refused (conflict) while non-terminal runs exist unless force."""
        with self._lock:
            self._host(host_id)
            n = self._count_active(host_id)
            if n and not force:
                raise RunError("conflict", "%d run(s) are still going on that server. Stop them first, or remove it anyway." % n, field="id")
            items = [h for h in self._raw_hosts() if h.get("id") != host_id]
            _atomic_write(HOSTS_FILE, _dump({"v": 1, "hosts": items}))
            self._hosts_cache = (None, [])
            self._led["hosts"].pop(host_id, None)
            self._next_poll.pop(host_id, None)
            self._commit()

    # ---- doctor, setup, login (5.2.5) ---------------------------------------------------------------------------------------
    @staticmethod
    def _detail(d) -> dict:
        if isinstance(d, dict):
            return d
        if isinstance(d, str):
            try:
                v = json.loads(d)
                if isinstance(v, dict):
                    return v
            except ValueError:
                pass
            return {"text": d}
        return {}

    @staticmethod
    def _pick(d: dict, *keys):
        for k in keys:
            if d.get(k) is not None:
                return d[k]
        return None

    def _map_doctor(self, host: dict, ver: dict, doc: dict, deep_doc: Optional[dict], cached: Optional[dict]) -> list:
        label = host["label"]
        kind = host["kind"]
        raw = [c for c in ((doc.get("checks") or []) if isinstance(doc, dict) else []) if isinstance(c, dict) and c.get("id")]
        by: dict = {}
        for c in raw:                                   # one id may come several times (a `submit` per profile): the worst one counts
            if _worse(c, by.get(c["id"])):
                by[c["id"]] = c
        checks: list = []

        def add(cid, status, text, fix=None):
            c = {"id": cid, "status": status, "text": text}
            if fix:
                c["fix"] = fix
            checks.append(c)

        # python
        pv = str(ver.get("python") or "")
        m = re.match(r"^(\d+)\.(\d+)", pv)
        if m and (int(m.group(1)), int(m.group(2))) >= (3, 6):
            add("python", "ok", "Python %s.%s" % (m.group(1), m.group(2)))
        elif m:
            add("python", "fail", "Python %s is too old on %s (3.6 or newer is needed)." % (pv, label), "setup")
        else:
            add("python", "unknown", "Python was not reported")
        # claude and login
        c = by.get("claude") or {}
        cd = self._detail(c.get("detail"))
        logged = self._pick(cd, "loggedIn", "logged_in")
        if logged is None and isinstance(cd.get("auth"), dict):
            logged = self._pick(cd["auth"], "loggedIn", "logged_in")
        expires = self._pick(cd, "loginExpiresAt", "login_expires_at", "expires_at")
        cver = self._pick(cd, "version")
        cands = [x for x in cd["candidates"] if isinstance(x, dict)] if isinstance(cd.get("candidates"), list) else []
        if cver is None and cands:
            cver = cands[0].get("version")              # runs use the newest one: an older copy's version says nothing about it
        if logged is None and isinstance(cd.get("candidates"), list):
            # the runner reports each Claude it found: signed in is true when any of them is, false when all are not
            seen = [cand for cand in cd["candidates"] if isinstance(cand, dict) and isinstance(cand.get("loggedIn"), bool)]
            if seen:
                yes = [cand for cand in seen if cand["loggedIn"]]
                logged = bool(yes)
                if yes and expires is None:
                    expires = yes[0].get("loginExpiresAt")
        if not c:
            add("claude", "unknown", "Claude Code was not checked")
        elif c.get("status") == "fail" and not (logged is False and cver):
            if not cands:
                text = "Claude Code was not found on %s." % label
            elif not cver:
                text = "The newest Claude Code on %s, the one runs use, does not report a version." % label
            else:
                text = "A copy of Claude Code on %s does not report a version." % label
            add("claude", "fail", text, "setup")
        else:
            add("claude", "ok" if c.get("status") != "warn" else "warn", "Claude Code %s" % (cver or "is installed"))
        lc = by.get("login") or by.get("auth") or {}
        if logged is None and lc:
            logged = True if lc.get("status") == "ok" else (False if lc.get("status") == "fail" else None)
        # "Not signed in" counts only when the server checked the sign-in this host uses. An older runner (no `auth_checked`) or an
        # older cluster.json looks at the login on a token host; `ensure` pushes both, so this must not block the launch that does it.
        checked = "token" if cd.get("auth_checked") == "token" else "login"
        if logged is False and cands and checked != host.get("claude_auth", "login"):
            add("login", "unknown", "Sign-in can be checked once %s has been set up again." % label, "setup")
        elif logged is True:
            until = ""
            if _is_num(expires):
                try:
                    until = " (until %s)" % time.strftime("%-d %b", time.localtime(float(expires)))
                except (OSError, ValueError, OverflowError):
                    until = ""
            add("login", "ok", "Signed in%s" % until)
        elif logged is False:
            add("login", "fail", "Claude isn't signed in on %s." % label, "login")
        else:
            add("login", "unknown", "Sign-in was not checked")
        # disk
        fd = by.get("free") or {}
        dd = self._detail(fd.get("detail"))
        used = self._pick(dd, "used_pct", "used_percent")
        free = self._pick(dd, "free_mb", "home_mb", "home_free_mb")
        if fd.get("status") == "fail":
            add("disk", "fail", "The disk is almost full on %s." % label)
        elif used is not None:
            add("disk", fd.get("status") if fd.get("status") in ("ok", "warn") else "ok", "%d%% used" % int(used))
        elif free is not None and _is_num(free):
            add("disk", fd.get("status") if fd.get("status") in ("ok", "warn") else "ok", "%d GB free" % int(free // 1024))
        elif fd:
            add("disk", fd.get("status") if fd.get("status") in ("ok", "warn") else "ok", "Disk space looks fine")
        else:
            add("disk", "unknown", "Disk space was not checked")
        # persistence
        if kind == "slurm":
            add("persist", "ok", "A run can keep going after you disconnect")
        else:
            lg = by.get("logind") or {}
            if lg.get("status") in ("fail", "warn"):
                add("persist", "warn", "%s may stop a run when you disconnect. See the server notes." % label)
            else:
                add("persist", "ok", "A run can keep going after you disconnect")
        # slurm
        if kind == "slurm":
            sl, sm = by.get("slurm") or {}, by.get("submit") or {}
            who = _profile_names(host, [c for c in raw if c["id"] == "submit" and c.get("status") == sm.get("status")]) if sm else ""
            if sl.get("status") == "fail":
                add("slurm", "fail", "Slurm can't be used from %s." % label, "setup")
            elif sm.get("status") == "fail":
                add("slurm", "fail", "Jobs can't be submitted with %s." % (who or "this server's profile"), "setup")
            elif sm.get("status") == "warn":
                add("slurm", "warn", "A test job with %s gave a warning." % (who or "this server's profile"), "setup")
            elif sl or sm:
                add("slurm", "ok", "Jobs can be submitted")
            else:
                add("slurm", "unknown", "Slurm was not checked")
        # limits
        ul = by.get("ulimits") or {}
        in_a_job = kind == "slurm" and not (host.get("slurm") or {}).get("login_node_runs_claude")
        if in_a_job:
            add("limits", "ok", "Login-node limits are not a problem for runs (they run in a job)")
        elif ul.get("status") == "fail":
            add("limits", "fail", "%s limits the memory a program may use, so Claude can't run there." % label)
        elif ul:
            add("limits", "ok", "No memory limit that stops Claude")
        else:
            add("limits", "unknown", "Limits were not checked")
        # clock
        ck = by.get("clock") or {}
        cdd = self._detail(ck.get("detail"))
        skew = self._pick(cdd, "skew_s", "diff_s", "delta_s")
        if ck:
            st = ck.get("status") if ck.get("status") in ("ok", "warn", "fail") else "ok"
            add("clock", st, ("%d s difference" % int(abs(skew))) if _is_num(skew) else ("Clock looks fine" if st == "ok" else "The clocks differ"))
        else:
            add("clock", "unknown", "Clock was not checked")
        # capacity
        cfg = self._cfg()
        active, limit = self._count_active(host["id"]), host_limit(host, cfg)
        add("capacity", "ok" if active < limit else "warn", "%d of %d allowed" % (active, limit))
        # egress and push (asked by a deep check; an earlier answer stays until the network or the alert is tested again)
        prev = {c["id"]: c for c in ((cached or {}).get("checks") or []) if isinstance(c, dict)}
        eg = by.get("egress")                           # there only when the network was probed this time
        if eg:
            if eg.get("status") == "ok":
                add("egress", "ok", "%s can reach Claude's servers" % label)
            else:
                add("egress", "fail", "%s can't reach Claude's servers from where runs happen." % label, "deep")
        elif prev.get("egress", {}).get("status") in ("ok", "warn", "fail"):
            checks.append(copy.deepcopy(prev["egress"]))
        else:
            add("egress", "unknown", "Not tested yet", "deep")
        pu = prev.get("push")
        if deep_doc is not None:
            add("push", "unknown", "Not tested yet", "deep")           # replaced by `_deep_push` when a test went out
        elif pu and pu.get("status") in ("ok", "warn", "fail"):
            checks.append(copy.deepcopy(pu))
        else:
            add("push", "unknown", "Not tested yet", "deep")
        # Every other check the runner failed is shown as failed, under Orbit's id where it has one. `claude` was judged above, and the
        # login node's memory cap does not matter where runs happen in a job.
        for cid, c in by.items():
            if c.get("status") != "fail" or cid == "claude" or (cid == "ulimits" and in_a_job):
                continue
            shown = _CHECK_SHOWN_AS.get(cid) or re.sub(r"[^A-Za-z0-9_-]", "", str(cid))[:32] or "other"
            at = next((i for i, x in enumerate(checks) if x["id"] == shown), None)
            if at is not None and checks[at]["status"] == "fail":
                continue
            text, fix = _CHECK_FAILED.get(shown, ("The server's '%s' check failed on %%s." % shown, None))
            failed = {"id": shown, "status": "fail", "text": text % label}
            if fix:
                failed["fix"] = fix
            if at is None:
                checks.append(failed)
            else:
                checks[at] = failed
        return checks

    def _run_doctor(self, host: dict, deep: bool, cached: Optional[dict]) -> dict:
        label = host["label"]
        now = self.now()
        checks: list = []
        state = "not_set_up"
        t0 = self.mono()
        ver = None
        try:
            ver = self.client.version(host)
            checks.append({"id": "ssh", "status": "ok", "text": "%s answered in %.1f s" % (label, max(0.0, self.mono() - t0))})
            checks.append({"id": "runner", "status": "ok", "text": "Run manager version %s" % (ver.get("runner_version") or ver.get("proto") or "?")})
        except TransportError:
            checks.append({"id": "ssh", "status": "fail", "text": "Can't reach %s." % label, "fix": "vpn"})
            state = "unreachable"
        except RunnerError as e:
            checks.append({"id": "ssh", "status": "ok", "text": "%s answered" % label})
            if e.code == "runner_missing":
                checks.append({"id": "runner", "status": "fail", "text": "The run manager is not installed on %s yet." % label, "fix": "setup"})
            elif e.code == "env":
                checks.append({"id": "runner", "status": "ok", "text": "Run manager is installed"})
                checks.append({"id": "python", "status": "fail", "text": "Python 3.6 or newer is missing on %s." % label, "fix": "setup"})
            else:
                checks.append({"id": "runner", "status": "fail", "text": self._host_text(host, e.message, 160) or "The run manager did not answer.", "fix": "setup"})
        if ver is not None:
            doc: dict = {}
            try:
                doc = self.client.doctor(host, test_only=(host["kind"] == "slurm")) or {}
            except (RunnerError, TransportError) as e:
                # A failing check makes the runner exit non-zero, but its answer still carries every check it ran (the login node's memory
                # cap on a Slurm host is one: runs never start there). Use that answer; say "did not finish" only when there is none.
                kept = getattr(e, "data", None)
                if isinstance(kept, dict) and isinstance(kept.get("checks"), list) and kept["checks"]:
                    doc = kept
                else:
                    doc = {}
                    checks.append({"id": "claude", "status": "warn", "text": "The server's own check did not finish: %s" % self._host_text(host, getattr(e, "message", None) or str(e), 120)})
            # A network test that failed keeps the host not ready, so it is not carried on trust: every later check runs it again.
            retest = any(c.get("id") == "egress" and c.get("status") == "fail" for c in (cached or {}).get("checks") or [])
            probe = None
            if deep or retest:
                try:
                    probe = self.client.doctor(host, probe_network=True) or {}
                except (RunnerError, TransportError) as e:
                    kept = getattr(e, "data", None)            # a failing check (the login node's memory cap) still brings the network answer
                    probe = kept if isinstance(kept, dict) and isinstance(kept.get("checks"), list) and kept["checks"] else None
            deep_doc = probe if deep else None
            merged = dict(doc)
            if probe is not None:
                merged["checks"] = list(doc.get("checks") or []) + [c for c in (probe.get("checks") or [])
                                                                    if c.get("id") == "egress" or (deep and c.get("status") == "fail")]
            have = {c["id"] for c in checks}
            for c in self._map_doctor(host, ver, merged, deep_doc, cached):
                if c["id"] not in have:
                    checks.append(c)
            if deep:
                self._deep_push(host, checks)
            hr = self._hostrec(host["id"])
            hr["runner"]["version"] = str(ver.get("runner_version") or "")
            hr["runner"]["sha256"] = str(ver.get("sha256") or "")
        for w in host_warnings(host):
            checks.append({"id": "profile", "status": "warn", "text": w, "fix": "profile"})
        order = ["ssh", "runner", "python", "home", "flock", "claude", "login", "disk", "persist", "slurm", "profile", "limits", "clock",
                 "capacity", "egress", "push"]
        checks.sort(key=lambda c: order.index(c["id"]) if c["id"] in order else 99)
        st = {c["id"]: c["status"] for c in checks}
        need = ["ssh", "runner", "python", "claude", "login"] + (["slurm"] if host["kind"] == "slurm" else [])
        ready = all(st.get(i) == "ok" for i in need) and not any(c["status"] == "fail" for c in checks)
        if not host["enabled"]:
            state = "disabled"
        elif st.get("ssh") == "fail":
            state = "unreachable"
        elif st.get("login") == "fail" and st.get("claude") in ("ok", "warn"):
            state = "needs_login"
        elif ready:
            state = "ready"
        else:
            state = "not_set_up"
        return {"host": host["id"], "checked_at": now, "ready": ready, "state": state, "checks": checks, "deep": bool(deep)}

    def _deep_push(self, host: dict, checks: list) -> None:
        for i, c in enumerate(checks):
            if c["id"] == "push":
                del checks[i]
                break
        if not self._cfg().get("push_ntfy_url"):
            checks.append({"id": "push", "status": "unknown", "text": "No alert address is set in Settings"})
            return
        try:
            r = self.client.notify_test(host) or {}
        except (RunnerError, TransportError) as e:
            checks.append({"id": "push", "status": "warn", "text": "The test alert could not be sent: %s" % self._host_text(host, getattr(e, "message", None) or str(e), 120)})
            return
        if r.get("sent"):
            checks.append({"id": "push", "status": "ok", "text": "A test alert was sent from %s" % host["label"]})
        else:
            checks.append({"id": "push", "status": "warn", "text": "The test alert did not go out: %s" % (_clip(r.get("error"), 120) or "no reason given"), "fix": "deep"})

    @staticmethod
    def _same_sign_in(hr: dict, host: dict) -> bool:
        """Whether the stored doctor answer was made for the sign-in the profile uses now (`claude_auth`). After a switch between
        `login` and `token` it judged the other one. A ledger written before this was noted says nothing: its answer counts."""
        return (hr.get("doctor_auth") or host["claude_auth"]) == host["claude_auth"]

    @classmethod
    def _stored_doctor(cls, hr: dict, host: dict) -> Optional[dict]:
        """The stored doctor answer as far as it still describes this profile: None when there is none, or it was made for the other
        sign-in (it stays in the ledger, and counts again if the profile is switched back)."""
        d = hr.get("doctor")
        return d if isinstance(d, dict) and cls._same_sign_in(hr, host) else None

    def doctor(self, host_id, deep=False, force=False) -> dict:
        """5.2.5"""
        host = self._host(host_id)
        now = self.now()
        with self._lock:
            hr = self._hostrec(host_id)
            cached = hr.get("doctor")
            if (isinstance(cached, dict) and not force and self._same_sign_in(hr, host)
                    and now - float(cached.get("checked_at") or 0) < DOCTOR_TTL_S and (not deep or cached.get("deep"))):
                return copy.deepcopy(cached)
        result = self._run_doctor(host, bool(deep), cached if isinstance(cached, dict) else None)
        with self._lock:
            hr = self._hostrec(host_id)
            hr["doctor"], hr["doctor_auth"] = result, host["claude_auth"]
            self._commit()
        return copy.deepcopy(result)

    def _ensure_ntfy(self, host: dict) -> bool:
        """Write the person's alert address on the host once (and again when it changed). Returns True when the host has it."""
        url = self._cfg().get("push_ntfy_url")
        if not url:
            return False
        sig = hashlib.sha256(url.encode("utf-8")).hexdigest()[:16]
        hr = self._hostrec(host["id"])
        if hr.get("ntfy_pushed") and hr.get("ntfy_sig") == sig:
            return True
        self.client.secret_set(host, "ntfy_url", url)
        with self._lock:
            hr["ntfy_pushed"], hr["ntfy_sig"] = True, sig
            self._commit()
        return True

    def setup_host(self, host_id) -> dict:
        """Idempotent: ensure runner + cluster.json + ntfy secret; {"steps":[{"id","text","state"}],"doctor": {...}}"""
        host = self._host(host_id)
        label = host["label"]
        steps = [{"id": "ssh", "text": "Connecting to %s" % label, "state": "todo"},
                 {"id": "runner", "text": "Installing the run manager", "state": "todo"},
                 {"id": "config", "text": "Sending this server's rules", "state": "todo"},
                 {"id": "alerts", "text": "Storing your alert address", "state": "todo"}]
        by = {s["id"]: s for s in steps}

        def fail(step, text):
            step["state"], step["error"] = "failed", text

        by["ssh"]["state"] = "doing"
        try:
            self.client.version(host)
        except TransportError as e:
            fail(by["ssh"], "Can't reach %s: %s" % (label, self._host_text(host, str(e), 120)))
        except RunnerError:
            pass                                                      # reachable; the runner may be missing: ensure installs it
        if by["ssh"]["state"] != "failed":
            by["ssh"]["state"] = "done"
            by["runner"]["state"] = "doing"
            try:
                r = self.client.ensure(host, cluster_json(host))
                by["runner"]["state"] = "done"
                by["config"]["state"] = "done"
                with self._lock:
                    hr = self._hostrec(host["id"])
                    hr["runner"]["sha256"] = str(r.get("sha256") or hr["runner"]["sha256"])
                    hr["runner"]["cluster_sha"] = hashlib.sha256(_canon(cluster_json(host))).hexdigest()
                    self._commit()
            except RunnerError as e:
                fail(by["runner"], self._host_text(host, e.message, 200) or "The run manager could not be installed.")
            except TransportError as e:
                fail(by["runner"], "Lost the connection to %s: %s" % (label, self._host_text(host, str(e), 120)))
        if by["runner"]["state"] == "done":
            if self._cfg().get("server_runs_alert_server") and self._cfg().get("push_ntfy_url"):
                by["alerts"]["state"] = "doing"
                try:
                    self._ensure_ntfy(host)
                    by["alerts"]["state"] = "done"
                except (RunnerError, TransportError) as e:
                    fail(by["alerts"], self._host_text(host, getattr(e, "message", None) or str(e), 160))
            else:
                by["alerts"]["state"] = "done"
                by["alerts"]["text"] = "No server alerts requested"
        try:
            doc = self.doctor(host_id, force=True)
        except RunError:
            doc = None
        return {"steps": steps, "doctor": doc}

    def login_help(self, host_id) -> dict:
        """{"command", "steps": [...], "terminal": {"host": ssh alias, "command", "compute_node": bool}, "note": "..."}"""
        host = self._host(host_id)
        home = host["orbit_home"]
        py = host.get("python") or "python3"
        runner = "%s/bin/orbit-runner" % home.rstrip("/")
        base = "%s %s login" % (py, runner)
        if home != "~/.orbit":
            base = "ORBIT_HOME=%s %s" % (home, base)
        compute = host["kind"] == "slurm"
        cmd = base
        if compute:
            prof = ((host.get("slurm") or {}).get("profiles") or [{}])[0]
            flags = ["--pty", "-t", "30", "-c", "1", "--mem=2G"]
            for key, flag in (("account", "-A"), ("partition", "-p")):
                if prof.get(key):
                    flags += [flag, str(prof[key])]
            if prof.get("qos"):
                flags.append("--qos=%s" % prof["qos"])
            cmd = "srun %s bash -lc '%s'" % (" ".join(flags), base)
        steps = ["A terminal opens on this Mac with the command typed in for %s. Press Enter to run it." % host["label"],
                 "It starts Claude's own sign-in for the server's run folder.",
                 "Open the link it prints on this Mac, sign in, and paste the code back into the terminal.",
                 "Come back and press Check again."]
        note = ("This server is a cluster: the sign-in runs on a short interactive job that you approve." if compute
                else "The sign-in is stored on the server in the run manager's own folder, never on your Mac.")
        if host["shared_account"]:
            note += " This is a shared account: the sign-in stays in the run manager's own folder, apart from other people's."
        return {"command": cmd, "steps": steps, "terminal": {"host": host["ssh"], "command": cmd, "compute_node": compute}, "note": note}


    # ---- start (5.5.1) ------------------------------------------------------------------------------------------------------
    def _origin(self, origin) -> dict:
        o = {"kind": "you", "app": "", "client": "", "chat_sid": "", "thread": "", "reply": "none", "client_key": "",
             "approved_by": "you", "approved_at": self.now(), "grant": "", "via": "ui", "job": ""}
        if isinstance(origin, dict):
            o.update(copy.deepcopy(origin))
        if o["kind"] not in ("you", "app"):
            raise _bad("bad_request", "origin.kind is you or app.", "origin")
        o["app"] = _safe(o.get("app"), 60)
        o["thread"] = _safe(o.get("thread"), 80)
        o["client"] = str(o.get("client") or "")[:40]
        return o

    def _find_by_op(self, op_id: str, run_id: str = "") -> Optional[dict]:
        for rec in self._led["runs"].values():
            if (op_id and (rec.get("spec") or {}).get("op_id") == op_id) or (run_id and rec["id"] == run_id):
                return rec
        return None

    @staticmethod
    def _host_text(host: Optional[dict], text, limit: int = 200) -> str:
        return scrub_host_text(text, host, limit)

    def _paused_check(self, cfg: dict) -> None:
        if not cfg.get("server_runs_enabled", True):
            raise RunError("paused", "Server runs are switched off in Settings.")
        ks = self._led.get("kill_switch") or {}
        if ks.get("on"):
            raise RunError("paused", "All runs were stopped by the kill switch. Allow runs again to start new ones.")

    def _pick_host(self, spec: dict, cfg: dict) -> dict:
        hid = spec.get("host") or cfg.get("server_runs_default_host") or ""
        if not hid:
            hs = [h for h in self._hosts_file() if h["enabled"] and (h["kind"] != "local" or os.environ.get("ORBIT_RUNS_DEV") == "1")]
            dflt = [h for h in hs if h.get("default")]
            pick = dflt or (hs if len(hs) == 1 else [])
            if not pick:
                raise _bad("bad_host", "Choose which server the run goes to.", "host")
            hid = pick[0]["id"]
        return self._host(hid, enabled=True)

    def _check_caps(self, host: dict, s: dict, cfg: dict) -> None:
        total_max = min(int(cfg["server_runs_max_total"]), HARD_TOTAL_RUNS)
        if self._count_active() >= total_max:
            raise RunError("cap_total", "Server runs are limited to %d at once. Raise server_runs_max_total in Settings, or stop one." % total_max)
        lim = host_limit(host, cfg)
        if self._count_active(host["id"]) >= lim:
            raise RunError("cap_host", "%s allows %d run(s) at once. Raise server_runs_max_per_host in Settings, or stop one." % (host["label"], lim))
        day = self.now() - 86400
        if cfg["server_runs_daily_hours"]:
            used = sum((r.get("spec") or {}).get("duration_s", 0) for r in self._led["runs"].values() if r.get("created_at", 0) >= day) / 3600.0
            if used + s["duration_s"] / 3600.0 > cfg["server_runs_daily_hours"]:
                raise RunError("cap_total", "That would pass today's limit of %d run-hours (server_runs_daily_hours in Settings)." % cfg["server_runs_daily_hours"])
        if cfg["server_runs_daily_cost_usd"]:
            spent = sum(_f((r.get("last") or {}).get("cost_usd")) for r in self._led["runs"].values() if r.get("created_at", 0) >= day)
            if spent >= cfg["server_runs_daily_cost_usd"]:
                raise RunError("cap_total", "Today's estimated spend ($%.0f) reached your limit (server_runs_daily_cost_usd in Settings)." % spent)

    def _login_check(self, host: dict) -> None:
        hr = self._hostrec(host["id"])
        d = hr.get("doctor")
        if isinstance(d, dict) and self._same_sign_in(hr, host) and self.now() - float(d.get("checked_at") or 0) < LOGIN_FRESH_S:
            st = {c.get("id"): c.get("status") for c in d.get("checks") or []}
            if d.get("state") == "needs_login" or st.get("login") == "fail":
                raise RunError("login_missing", "Claude isn't signed in on %s. Sign in there first." % host["label"], field="host")

    def start(self, spec: dict, origin: dict) -> dict:
        """Validates (5.3.1; RunError on any problem, codes in 5.5.1), journals, stores `rec.runner_spec`, creates the record
        and local chat (or reuses the chat named by `spec.resume.from_chat`), starts the launch worker. Returns at once:
        {"id","local_sid","state":"launching","steps":[...]}. Idempotent on spec["op_id"]."""
        self._refuse_if_readonly()
        if not isinstance(spec, dict):
            raise _bad("bad_request", "A start request is an object.", "spec")
        origin = self._origin(origin)
        op_id = spec.get("op_id") or ""
        if op_id and not _OP_ID.match(str(op_id)):
            raise _bad("bad_request", "op_id is o_ and ten hex characters.", "op_id")
        now = self.now()
        with self._lock:
            ex = self._find_by_op(op_id, spec.get("run_id") or "")
            if ex is not None:
                return {"id": ex["id"], "local_sid": ex.get("local_sid") or "", "state": ex.get("state") or "launching"}
            cfg = self._cfg()
            self._paused_check(cfg)
            host = self._pick_host(spec, cfg)
            s = fill_start(spec, host, cfg)
            s["host"] = host["id"]
            s["op_id"] = op_id or ("o_" + self.rand(10))
            s = normalise_start(s, host, cfg, secret_ok=(origin["kind"] == "you" and spec.get("secret_ok") is True))
            if origin["kind"] == "app":
                bad = run_text.find_secrets("\n".join([s["title"], origin["app"], str(origin.get("label") or ""), s["goal_line"]]))
                if bad:
                    raise _bad("secret_in_task", "The request's name or origin looks like it contains a secret (%s)." % ", ".join(bad), "origin")
            follow_session = ""
            if s["follow_up_of"]:
                old = self._led["runs"].get(s["follow_up_of"])
                if old is None:
                    raise RunError("not_found", "The run to follow up is not in Orbit's list.", field="follow_up_of")
                if old.get("host_id") != host["id"]:
                    raise RunError("conflict", "A follow-up must run on the same server as the run it follows.", field="follow_up_of")
                if origin["client"] and (old.get("origin") or {}).get("client") != origin["client"]:
                    raise RunError("conflict", "That run was not started by this app.", field="follow_up_of")
                if old.get("state") not in TERMINAL_STATES:
                    raise RunError("bad_state", "That run is still going. Follow it up when it has finished.", field="follow_up_of")
                sess = (old.get("server") or {}).get("sessions") or []
                follow_session = (sess[-1] if sess else (old.get("server") or {}).get("session_id")) or ""
                if not follow_session:
                    raise RunError("bad_state", "That run has no session to continue.", field="follow_up_of")
            if s["parent_run"] and s["parent_run"] not in self._led["runs"]:
                raise RunError("not_found", "The parent run is not in Orbit's list.", field="parent_run")
            self._check_caps(host, s, cfg)
            self._login_check(host)
            rid = s["run_id"] or ""
            while not rid or rid in self._led["runs"]:
                if s["run_id"]:
                    raise RunError("conflict", "A run with that id already exists.", field="run_id")
                rid = "r_" + self.rand(8)
            s["run_id"] = rid
            title = s["title"] or _auto_title(s["task"])
            s["title"] = title
            # the chat
            from_chat = s["resume"].get("from_chat") or ""
            reuse = bool(from_chat) and bool(self.chats.exists(from_chat))
            if reuse:
                local_sid = from_chat
                self.chats.set_extra(local_sid, run=rid, host=host["ssh"], cwd=s["cwd"])
            else:
                s["resume"]["from_chat"] = "" if not reuse else from_chat
                local_sid = self.chats.create("⇢ " + title, s["cwd"], host["ssh"], rid, first_user_text=s["task"])
            build_in = dict(s)
            if follow_session:
                build_in["_follow_session"] = follow_session
            runner_spec = build_runner_spec(build_in, host, rid, dict(origin, chat_sid=origin.get("chat_sid") or ""), self._led["instance"], now)
            steps = [{"id": "check", "text": "Checking %s" % host["label"], "state": "todo", "at": 0, "error": ""},
                     {"id": "setup", "text": "Setting up %s" % host["label"], "state": "todo", "at": 0, "error": ""},
                     {"id": "start", "text": "Starting the run", "state": "todo", "at": 0, "error": ""}]
            if host["kind"] == "slurm":
                steps.append({"id": "slot", "text": "Waiting for a server slot", "state": "todo", "at": 0, "error": ""})
            steps.append({"id": "reply", "text": "Waiting for Claude's first reply", "state": "todo", "at": 0, "error": ""})
            rec = self._rec_defaults({
                "id": rid, "title": title, "tags": list(s["tags"]), "created_at": now, "origin": origin, "local_sid": local_sid,
                "host_id": host["id"], "host_label": host["label"], "host_kind": host["kind"], "cwd": s["cwd"],
                "spec": s, "runner_spec": runner_spec,
                "server": {"run_dir": "", "backend": runner_spec["backend"], "job_id": "", "node": "", "segment": 0,
                           "session_id": runner_spec["session"]["id"], "sessions": [runner_spec["session"]["id"]],
                           "session_reasons": {runner_spec["session"]["id"]: "resume" if runner_spec["session"]["mode"] == "resume" else "initial"},
                           "claude_version": "", "runner_version": "", "launch_confirmed_at": 0, "first_running_at": 0},
                "launch": {"steps": steps, "safe_to_close": False, "safe_since_at": 0, "retry_at": 0},
                "state": "launching", "substate": None, "state_since_at": now, "terminal": False, "last": None, "last_seen_at": 0,
                "skew_s": 0.0, "ends_at": 0, "host_state": "ok", "unreachable_since_at": 0, "unread": False, "pinned": False,
                "archived": False, "trash_at": 0, "parent": s["parent_run"] or "", "children": []})
            self._tl(rec, "started", "Started", who="you" if origin["kind"] == "you" else (origin["app"] or "an app"), at=now)
            self._audit(rec, "you" if origin["kind"] == "you" else (origin["app"] or "app"), origin.get("via") or "orbit", "start")
            self._led["runs"][rid] = rec
            if s["parent_run"]:
                self._led["runs"][s["parent_run"]]["children"].append(rid)
            self._hostrec(host["id"])
            self._next_poll[host["id"]] = 0.0
            self._commit(urgent=True)                       # the intent is on disk before any ssh
            self._chat_state(rec)
            out = {"id": rid, "local_sid": local_sid, "state": "launching", "steps": copy.deepcopy(steps)}
        self._spawn_launch(rid)
        return out

    def _chat_state(self, rec: dict) -> None:
        """Keep the chat's sidebar signature current (W3: `run_state` is the display key)."""
        sid = rec.get("local_sid")
        if not sid:
            return
        key = display_state(rec, self.now())["key"]
        if rec.get("chat_state") == key:
            return
        rec["chat_state"] = key
        try:
            self.chats.set_extra(sid, run_state=key)
        except Exception as e:                              # a chat adapter problem never blocks a run
            log.debug("run_state not set: %s", e)

    def _chat_notice(self, rec: dict, text: str) -> None:
        sid = rec.get("local_sid")
        if not sid:
            return
        try:
            msgs = list(self.chats.load(sid) or [])
            msgs.append({"role": "notice", "text": _clip(text, 400), "at": self.now(), "run_divider": "orbit:%s" % _hex(6)})
            self.chats.save(sid, msgs)
        except Exception as e:
            log.debug("chat notice not written: %s", e)

    def from_chat(self, sid: str, opts: dict) -> dict:
        """5.5.4: {"hours","permission","prompts","alerts","seed":"handoff"|"fresh","title","interrupt","op_id"} -> same as start."""
        opts = dict(opts or {})
        if not isinstance(sid, str) or not sid or not self.chats.exists(sid):
            raise RunError("not_found", "There is no such chat.", field="sid")
        cfg = self._cfg()
        model = opts.get("model")
        if model is None:
            try:
                chat_model = str(self.chats.model(sid) or "")
            except Exception as e:                              # only a hint: the messages are what count
                log.debug("chat model not read: %s", e)
                chat_model = ""
            model = claude_model_of_chat(self.chats.load(sid), chat_model)
            usable = model is not None
        else:
            usable = is_claude_model(model)
        if not usable:
            raise _bad("not_claude", "This chat uses a model that only runs on your Mac. Pick Claude to run it on a server.", "model")
        title = _safe(opts.get("title") or self.chats.title(sid) or "", 60)
        hours = _int_in(opts.get("hours") if opts.get("hours") is not None else cfg["server_runs_default_hours"], 1, HARD_HOURS, "hours", "Hours", "bad_duration")
        perm = opts.get("permission") or cfg["server_runs_default_permission"]
        base = {"op_id": opts.get("op_id") or "", "title": title, "duration_s": hours * 3600, "permission": perm,
                "bypass_confirmed": bool(opts.get("bypass_confirmed"))}
        if model:                                       # left out, the host's default model applies
            base["model"] = model
        for k in ("prompts", "alerts", "mode", "goal_line", "limits"):
            if opts.get(k) is not None:
                base[k] = opts[k]
        rt = self.engine.remote_transcript(sid) or {}
        if rt:
            host = next((h for h in self._hosts_file() if h["enabled"] and rt.get("host_ssh") in (h["ssh"], h["id"])), None)
            if host is None:
                raise _bad("bad_host", "This chat's server isn't set up for server runs.", "sid")
            if opts.get("interrupt"):
                self.engine.interrupt(sid)
            for _ in range(240):
                if not self.engine.is_busy(sid):
                    break
                self.sleep(0.5)
            else:
                raise RunError("conflict", "The chat is still answering. Try again when it has finished.", field="sid")
            self.engine.close_live(sid)
            holders = self.engine.session_holders(host["ssh"], rt.get("session_id") or "")
            if holders:
                raise RunError("conflict", "Another process on %s is still using this conversation. End it first." % host["label"], field="sid")
            base.update({"host": host["id"], "cwd": rt.get("cwd") or "", "task": opts.get("task") or "Carry on with the task from this conversation.",
                         "resume": {"session_id": rt.get("session_id") or "", "import_from": rt.get("host_path") or "", "from_chat": sid}})
            try:
                out = self.start(base, self._origin({"chat_sid": sid}))
            except RunError:
                raise
            return out
        # a local Mac chat: a new chat seeded with the short hand-off
        seed = opts.get("seed") or "handoff"
        if seed not in ("handoff", "fresh"):
            raise _bad("bad_request", "seed is handoff or fresh.", "seed")
        task = str(opts.get("task") or opts.get("handoff") or "")          # `handoff`: the text the person edited in the Keep-running sheet (W5)
        if not task.strip():
            task = self.engine.handoff_text(sid) if seed == "handoff" else ""
        if not task.strip():
            raise _bad("bad_request", "Say what the run should do.", "task")
        host_id = opts.get("host") or cfg.get("server_runs_default_host") or ""
        base.update({"task": task, "cwd": opts.get("cwd") or "", "host": host_id, "resume": {"session_id": "", "import_from": "", "from_chat": ""}})
        out = self.start(base, self._origin({"chat_sid": sid}))
        try:
            msgs = list(self.chats.load(sid) or [])
            msgs.append({"role": "notice", "text": "Continued on a server as '%s'" % _clip(title or self._rec(out["id"])["title"], 60),
                         "at": self.now(), "run_divider": "continued:%s" % out["id"]})
            self.chats.save(sid, msgs)
        except Exception as e:
            log.debug("source chat notice not written: %s", e)
        return out

    # ---- the launch worker (5.5.2) --------------------------------------------------------------------------------------------
    def _spawn_launch(self, run_id: str) -> None:
        if self.ASYNC_LAUNCH:
            t = threading.Thread(target=self._launch_run, args=(run_id,), name="runs-launch-" + run_id, daemon=True)
            t.start()
        else:
            self._launch_run(run_id)

    def _step(self, rec: dict, step_id: str, state: str, error: str = "") -> None:
        for s in rec["launch"]["steps"]:
            if s["id"] == step_id:
                s["state"], s["error"], s["at"] = state, error, self.now()
        self._commit(bump=True)

    def _launch_run(self, run_id: str) -> None:
        with self._lock:
            if run_id in self._launching:
                return
            self._launching.add(run_id)
        try:
            self._launch_steps(run_id)
        except RunError as e:
            self._launch_failed(run_id, "start", e.message)
        except Exception as e:
            log.exception("server runs: launch of %s hit a bug", run_id)
            self._launch_failed(run_id, "start", "Orbit hit an unexpected problem while starting the run (%s)." % type(e).__name__)
        finally:
            with self._lock:
                self._launching.discard(run_id)

    def _launch_retry(self, rec: dict, step_id: str, text: str) -> bool:
        """The host could not be reached mid-launch: keep the record `launching` and try again soon. After LAUNCH_GIVE_UP_S the launch
        is given up (`failed`) only when nothing was ever sent: once `create` was attempted the job may exist, so the record stays
        `launching` (counted by the caps, polled, reached by the kill switch) and is retried slowly until `status` answers (found:
        it carries on; not_found: it is created again, which is idempotent by id and spec hash). 5.5.2."""
        now = self.now()
        text = self._host_text(self._host_or_none(rec.get("host_id")), text, 200)
        sent = bool((rec.get("launch") or {}).get("sent_at"))
        age = now - float(rec.get("created_at") or now)
        late = age > LAUNCH_GIVE_UP_S
        if late and not sent:
            self._launch_failed(rec["id"], step_id, text)
            return False
        if late and sent and age > LAUNCH_UNCONFIRMED_MAX_S:
            # No ghost: the host stayed silent for hours after `create` may have got through. The record ends as `failed`, still
            # unsynced, so the next poll that reaches the host reconciles it (a listed run revives it).
            self._launch_failed(rec["id"], step_id, "Orbit could not reach the server to confirm that the run started. If it did start, "
                                "it shows up here again when the server answers.")
            return False
        with self._lock:
            for s in rec["launch"]["steps"]:
                if s["id"] == step_id:
                    s["state"], s["error"] = "todo", _clip(text, 200)
            rec["launch"]["retry_at"] = now + (300 if late else 30)
            if late and not rec["launch"].get("unconfirmed_noted"):
                rec["launch"]["unconfirmed_noted"] = True
                self._tl(rec, "launch", "Cannot confirm the start yet; Orbit keeps checking", at=now)
            self._commit()
        return False

    def _launch_steps(self, run_id: str) -> None:
        with self._lock:
            rec = self._led["runs"].get(run_id)
            if rec is None or rec.get("state") != "launching":
                return
            host = self._host_or_none(rec["host_id"])
            rec["launch"]["retry_at"] = 0
        if host is None:
            self._launch_failed(run_id, "check", "That server is no longer set up in Orbit.")
            return
        label = host["label"]
        done = {s["id"]: s["state"] for s in rec["launch"]["steps"]}
        # 1. check
        if done.get("check") != "done":
            with self._lock:
                self._step(rec, "check", "doing")
            doc = self.doctor(host["id"])
            st = {c["id"]: c for c in doc.get("checks") or []}
            for cid in ("ssh", "claude", "login"):
                if st.get(cid, {}).get("status") == "fail":
                    self._launch_failed(run_id, "check", st[cid].get("text") or "The server is not ready.")
                    return
            with self._lock:
                self._step(rec, "check", "done")
        # 2. setup
        if done.get("setup") != "done":
            with self._lock:
                self._step(rec, "setup", "doing")
            try:
                self.client.ensure(host, cluster_json(host))
                if (rec.get("spec") or {}).get("alerts", {}).get("server"):
                    self._ensure_ntfy(host)
            except RunnerError as e:
                self._launch_failed(run_id, "setup", e.message or "The server could not be set up.")
                return
            except TransportError as e:
                self._launch_retry(rec, "setup", "Can't reach %s: %s" % (label, _clip(str(e), 120)))
                return
            doc2 = self.doctor(host["id"], force=True) if self._hostrec(host["id"]).get("doctor", {}).get("state") in (None, "not_set_up") else None
            if doc2:
                for c in doc2.get("checks") or []:
                    if c["id"] in ("claude", "login") and c["status"] == "fail":
                        self._launch_failed(run_id, "setup", c.get("text") or "The server is not ready.")
                        return
            with self._lock:
                self._step(rec, "setup", "done")
        # 3. start
        with self._lock:
            ks = self._led.get("kill_switch") or {}
            if ks.get("on"):
                self._cancel_launch(rec, "Cancelled: all runs were stopped before this one started.")
                return
            self._step(rec, "start", "doing")
            sent = bool(rec["launch"].get("sent_at"))
        data = None
        if sent:
            try:
                data = self.client.status(host, run_id)                  # the earlier attempt may have got through
                if not isinstance(data, dict) or not data.get("id"):
                    data = None
            except RunnerError as e:
                if e.code != "not_found":
                    self._launch_retry(rec, "start", _clip(e.message, 160) or "The server did not answer.")
                    return
                if self.now() - float(rec.get("created_at") or 0) > LAUNCH_GIVE_UP_S:
                    # The server answered: it has no such run, and the launch timeout is over. A job that was never queued is not
                    # created now, 15 minutes late: the record ends as failed, with nothing left to reconcile.
                    self._launch_failed(run_id, "start", "The server has no record of this run after %d minutes, so it was never started."
                                        % (LAUNCH_GIVE_UP_S // 60), confirmed_absent=True)
                    return
            except TransportError as e:
                self._launch_retry(rec, "start", "Can't reach %s: %s" % (label, _clip(str(e), 120)))
                return
        if data is None:
            with self._lock:
                rec["launch"]["sent_at"] = self.now()
                self._commit(urgent=True)
            try:
                data = self.client.create(host, run_id, rec["runner_spec"], launch=True)
            except RunnerError as e:
                if e.retryable or e.code == "busy":
                    self._launch_retry(rec, "start", _clip(e.message, 160) or "The server was busy.")
                    return
                msg = {"needs_login": "Claude isn't signed in on %s." % label, "cap": "%s is already running as many runs as it allows." % label,
                       "disk_full": "The disk on %s is full." % label}.get(e.code) or _clip(e.message, 200) or "The server refused to start the run."
                self._launch_failed(run_id, "start", msg)
                return
            except TransportError as e:
                self._launch_retry(rec, "start", "Can't reach %s: %s" % (label, _clip(str(e), 120)))
                return
        self._record_created(rec, data if isinstance(data, dict) else {})
        self._flush_ops(run_id)                                       # a stop or note journaled while the run was starting

    def _record_created(self, rec: dict, data: dict) -> None:
        now = self.now()
        with self._lock:
            launch = data.get("launch") if isinstance(data.get("launch"), dict) else {}
            srv = rec["server"]
            srv["run_dir"] = data.get("dir") or data.get("run_dir") or srv.get("run_dir") or ""
            srv["backend"] = launch.get("backend") or data.get("backend") or srv.get("backend") or "detached"
            srv["job_id"] = str(launch.get("job_id") or data.get("job_id") or srv.get("job_id") or "")
            if launch.get("segment") or data.get("segment"):
                srv["segment"] = int(launch.get("segment") or data.get("segment"))
            srv["launch_confirmed_at"] = now
            new_state = data.get("state") if data.get("state") in SERVER_STATES else ("queued" if srv["backend"] == "sbatch" else "starting")
            old = rec["state"]
            rec["state"], rec["state_since_at"], rec["terminal"] = new_state, now, new_state in TERMINAL_STATES
            self._step(rec, "start", "done")
            self._update_steps(rec)
            self._update_safe(rec)
            self._tl(rec, "launched", "Queued on %s" % rec.get("host_label") if new_state == "queued" else "Starting on %s" % rec.get("host_label"), at=now)
            self._chat_state(rec)
            self._commit(urgent=True)
        if old != new_state:
            self._next_poll[rec["host_id"]] = 0.0

    def _update_steps(self, rec: dict) -> None:
        st = rec.get("state")
        by = {s["id"]: s for s in rec["launch"]["steps"]}
        if "slot" in by:
            by["slot"]["state"] = "doing" if st == "queued" else ("done" if st not in ("launching", "queued") else "todo")
        if "reply" in by:
            past = st not in ("launching", "queued", "starting")
            by["reply"]["state"] = "done" if past else ("doing" if st == "starting" else "todo")

    def _update_safe(self, rec: dict) -> None:
        """5.5.3: safe_to_close once the server has proven the run keeps going without this Mac."""
        L = rec["launch"]
        srv = rec["server"]
        last = rec.get("last")
        if rec.get("state") in ("failed", "lost"):
            L["safe_to_close"] = False
            return
        if not srv.get("launch_confirmed_at"):
            return
        slurm = srv.get("backend") == "sbatch"
        if slurm:
            b = True
        else:
            hb = (last or {}).get("hb_age_s")
            b = bool(last) and _is_num(hb) and hb < 60 and rec["state"] not in ("launching", "queued", "starting")
        if last and last.get("deadline_ts") is not None:
            c = _is_num(last.get("deadline_in_s")) and last["deadline_in_s"] > 0
        else:
            q = (last or {}).get("queue_wait_left_s")
            c = last is None or q is None or (_is_num(q) and q > 0)
        if b and c and not L.get("safe_to_close"):
            L["safe_to_close"] = True
            L["safe_since_at"] = self.now()

    def _cancel_launch(self, rec: dict, text: str) -> None:
        now = self.now()
        with self._lock:
            rec["state"], rec["state_since_at"], rec["terminal"], rec["synced_final"] = "stopped", now, True, True
            rec["exit_reason"] = "cancelled"
            rec["result"].update({"state": "stopped", "summary": text, "finished_at": now, "imported": True})
            self._tl(rec, "stopped", text, who="you", at=now)
            self._chat_state(rec)
            self._commit(urgent=True)
        self._chat_notice(rec, text)

    def _launch_failed(self, run_id: str, step_id: Optional[str], text: str, confirmed_absent: bool = False) -> None:
        events: list = []
        with self._lock:
            rec = self._led["runs"].get(run_id)
            if rec is None or rec.get("state") in TERMINAL_STATES:
                return
            text = self._host_text(self._host_or_none(rec.get("host_id")), text, 300)
            now = self.now()
            if step_id:
                for s in rec["launch"]["steps"]:
                    if s["id"] == step_id:
                        s["state"], s["error"], s["at"] = "failed", _clip(text, 300), now
            created = bool(rec["server"].get("launch_confirmed_at"))
            maybe = (created or bool(rec["launch"].get("sent_at"))) and not confirmed_absent     # `create` was attempted: the job may exist
            rec["launch"]["retry_at"], rec["launch"]["unconfirmed_noted"] = 0, False             # nothing left to retry
            rec["state"], rec["state_since_at"], rec["terminal"] = "failed", now, True
            rec["exit_reason"] = "launch_failed"
            rec["launch"]["safe_to_close"] = False
            rec["synced_final"] = not maybe                              # not synced: the next poll reconciles (a listed run revives it)
            rec["result"].update({"state": "failed", "summary": _clip(text, 300), "finished_at": now, "imported": not maybe})
            self._tl(rec, "failed", "Could not start: %s" % _clip(text, 200), at=now)
            sid = (rec.get("spec") or {}).get("resume", {}).get("from_chat")
            if sid and sid == rec.get("local_sid"):
                try:
                    self.chats.set_extra(sid, run="")                # release the chat: it is an ordinary remote chat again
                except Exception as e:
                    log.debug("chat not released: %s", e)
            self._fire(rec, "failed", "launch", events, exit_reason="launch_failed", text_override="Could not start: %s" % _clip(text, 160), digest=False)
            self._chat_state(rec)
            self._commit(urgent=True)
        self._chat_notice(rec, "The run could not start: %s" % _clip(text, 200))
        self._deliver(events)

    # ---- reading (RunView, list, tail, ...) -------------------------------------------------------------------------------------
    def get(self, run_id) -> dict:
        """RunView (5.4.3)."""
        now = self.now()
        with self._lock:
            rec = self._rec(run_id)
            v = card_of(rec, now)
            spec = rec.get("spec") or {}
            ops_pending = [{"op_id": o["op_id"], "kind": o["kind"], "created_at": o["created_at"], "sent_at": o.get("sent_at") or 0,
                            "tries": o.get("tries") or 0, "error": o.get("error") or "",
                            "stale": now - o["created_at"] > 86400} for o in rec["ops"] if not o.get("acked_at")]
            last = rec.get("last") or {}
            v.update({"task": spec.get("task") or "", "goal_line": spec.get("goal_line") or "", "spec": copy.deepcopy(spec),
                      "server": copy.deepcopy(rec["server"]), "timeline": copy.deepcopy(rec["timeline"][-200:]),
                      "result": copy.deepcopy(rec["result"]), "launch": copy.deepcopy(rec["launch"]), "import": copy.deepcopy(rec["import"]),
                      "ops_pending": ops_pending, "audit": copy.deepcopy(rec["audit"][-50:]),
                      "children": [card_of(self._led["runs"][c], now) for c in rec["children"] if c in self._led["runs"]],
                      "login": copy.deepcopy(last.get("login") or {"logged_in": None, "expires_at": None})})
            return v

    def _matches(self, rec: dict, filter: str, now: float) -> bool:
        st = rec.get("state")
        terminal = st in TERMINAL_STATES
        if filter == "all":
            return True
        if filter == "archived":
            return bool(rec.get("archived"))
        if rec.get("archived"):
            return False
        if filter == "active":
            return not terminal
        if filter == "needs_you":
            return self._needs_you(rec)
        if filter == "finished":
            return st in ("completed", "stopped", "expired")
        if filter == "problems":
            if st in ("failed", "lost", "needs_login"):
                return True
            if not terminal and display_state(rec, now)["key"] in ("offline", "silent"):
                return True
            return any(k in ("stalled", "disk_low", "successor_failed") for k in _attention_kinds(rec))
        return True

    @staticmethod
    def _needs_you(rec: dict) -> bool:
        st = rec.get("state")
        if st == "failed" and rec.get("dead_supervisor") and rec.get("recover_stuck") and not rec.get("trash_at"):
            return True                                              # S5: the server job died and Orbit's restarts are used up
        if st in TERMINAL_STATES or st == "launching":
            return False
        if st in ("waiting_approval", "needs_login"):
            return True
        if (rec.get("last") or {}).get("parked"):
            return True
        return any(k in _NEEDS_FLAGS for k in _attention_kinds(rec))

    def _haystack(self, rec: dict) -> str:
        spec = rec.get("spec") or {}
        parts = [rec.get("title"), spec.get("task"), rec.get("host_id"), rec.get("host_label"), rec.get("cwd"), rec.get("state"),
                 (rec.get("origin") or {}).get("app"), " ".join(rec.get("tags") or []), (rec.get("result") or {}).get("report_md"),
                 (rec.get("result") or {}).get("summary")]
        return "\n".join(str(p) for p in parts if p).lower()

    def list(self, filter="active", host=None, q="", client=None, since_rev=None) -> dict:
        if filter not in FILTERS:
            raise _bad("bad_request", "filter is one of %s." % ", ".join(FILTERS), "filter")
        now = self.now()
        with self._lock:
            rev = self.rev()
            if since_rev is not None and not client and not isinstance(since_rev, bool) and since_rev == rev:
                return {"unchanged": True, "rev": rev}
            ql = str(q or "").strip().lower()
            recs = []
            for rec in self._visible():
                if host and rec.get("host_id") != host:
                    continue
                if client and (rec.get("origin") or {}).get("client") != client:
                    continue
                if not self._matches(rec, filter, now):
                    continue
                if ql and ql not in self._haystack(rec):
                    continue
                recs.append(rec)
            recs.sort(key=lambda r: (not r.get("pinned"), -float(r.get("created_at") or 0)))
            cards = [card_of(r, now) for r in recs]
            vis = self._visible()
            week = now - 7 * 86400
            week_run = 0.0
            week_cost = 0.0
            usage = {"five_hour": None, "seven_day": None, "resets_at": None}
            for r in vis:
                last = r.get("last") or {}
                if (r.get("created_at") or 0) >= week:
                    week_cost += _f(last.get("cost_usd")) or _f((r.get("result") or {}).get("cost_usd"))
                    start = (r["server"].get("first_running_at") or r["server"].get("launch_confirmed_at") or 0)
                    if start:
                        end = (r["result"].get("finished_at") or now) if r.get("state") in TERMINAL_STATES else now
                        week_run += max(0.0, end - start)
                if r.get("state") not in TERMINAL_STATES:
                    lim = last.get("limits") or {}
                    for k in ("five_hour", "seven_day"):
                        if _is_num(lim.get(k)) and (usage[k] is None or lim[k] > usage[k]):
                            usage[k] = lim[k]
                    if _is_num(lim.get("wait_until")):
                        w = _local(r, lim["wait_until"])
                        usage["resets_at"] = w if usage["resets_at"] is None else min(usage["resets_at"], w)
            summary = {"active": sum(1 for r in vis if r.get("state") not in TERMINAL_STATES and not r.get("archived")),
                       "needs_you": sum(1 for r in vis if self._needs_you(r)),
                       "finished": sum(1 for r in vis if r.get("state") in ("completed", "stopped", "expired") and not r.get("archived")),
                       "problems": sum(1 for r in vis if self._matches(r, "problems", now)), "total": len(vis),
                       "week_run_s": int(week_run), "week_cost_usd": round(week_cost, 2), "usage": usage}
            cfg = self._cfg()
            hosts = []
            dev = os.environ.get("ORBIT_RUNS_DEV") == "1"
            for h in self._hosts_file():
                if h["kind"] == "local" and not dev:
                    continue
                hosts.append({"id": h["id"], "label": h["label"], "state": self._host_state(h), "active": self._count_active(h["id"]),
                              "limit": host_limit(h, cfg), "last_ok_at": self._hostrec(h["id"])["last_ok_at"]})
            ks = self._led.get("kill_switch") or {}
            return {"runs": cards, "summary": summary, "hosts": hosts, "digest_unseen": sum(1 for d in self._led["digest"] if not d.get("seen")),
                    "kill_switch": {"on": bool(ks.get("on")), "since_at": ks.get("since_at") or 0, "why": ks.get("why") or ""}, "rev": rev, "now": now}

    def tail(self, run_id, from_off=None, max_lines=400) -> dict:
        """6.1: {lines:[{o, seen_at, kind, text}], next, state, display, behind_since_at, gap, size}. Orbit asks the host at most every
        5 s per run and serves the rest from an in-memory buffer (last 2000 lines)."""
        now = self.now()
        if from_off is not None:
            from_off = _int_in(from_off, 0, None, "from", "from")
        max_lines = _int_in(max_lines, 1, 2000, "max_lines", "max_lines")
        with self._lock:
            rec = self._rec(run_id)
            host = self._host_or_none(rec["host_id"])
            buf = self._tailbuf.setdefault(run_id, {"lines": [], "next": None, "fetched": -1e9, "gap": False, "size": 0})
            self._watch[run_id] = self.mono() + 60
            fresh = self.mono() - buf["fetched"] < 5.0
            nxt = buf["next"]
        behind = None
        if not fresh and host is not None and rec.get("state") != "launching":
            try:
                lines, cur = self.client.tail(host, run_id, from_off=nxt, max_bytes=1048576)
                alines, _end = runs_history.activity_lines(b"".join(lines), int(cur.get("from") or 0), now)
                with self._lock:
                    have = buf["lines"][-1]["o"] if buf["lines"] else -1
                    buf["lines"].extend(l for l in alines if l["o"] > have)
                    del buf["lines"][:-2000]
                    buf["next"] = cur.get("to", buf["next"])
                    buf["gap"] = bool(cur.get("gap"))
                    buf["size"] = cur.get("size", buf["size"])
                    buf["fetched"] = self.mono()
            except (TransportError, RunnerError) as e:
                behind = rec.get("unreachable_since_at") or now
                with self._lock:
                    buf["fetched"] = self.mono() - 2.5
                if isinstance(e, RunnerError) and e.code not in ("not_found", "unreachable"):
                    log.debug("tail failed: %s", e)
        with self._lock:
            lines = buf["lines"]
            if from_off is None:
                out = lines[-max_lines:]
            else:
                out = [l for l in lines if l["o"] >= int(from_off)][:max_lines]
            if behind is None and rec.get("host_state") == "unreachable":
                behind = rec.get("unreachable_since_at") or now
            return {"lines": copy.deepcopy(out), "next": buf["next"] if buf["next"] is not None else (int(from_off) if from_off is not None else 0),
                    "state": rec.get("state"), "display": display_state(rec, now), "behind_since_at": behind, "gap": bool(buf["gap"]),
                    "size": buf["size"]}

    def timeline(self, run_id) -> list[dict]:
        with self._lock:
            return copy.deepcopy(sorted(self._rec(run_id)["timeline"], key=lambda t: t.get("at") or 0))

    def report(self, run_id) -> dict:
        """6.1: {state, summary, report_md, report_source, artifacts, last_text}; `report_md` is text from the run."""
        with self._lock:
            rec = self._rec(run_id)
            host = self._host_or_none(rec["host_id"])
            res = copy.deepcopy(rec["result"])
            last_text = _safe((rec.get("last") or {}).get("last_text"), 300)
            state = rec.get("state")
            local = bool(res.get("imported")) and (rec.get("synced_final") or state in ("failed",) and not rec["server"].get("launch_confirmed_at"))
        out = {"state": state, "summary": _safe(res.get("summary"), 400), "report_md": res.get("report_md") or "",
               "report_source": res.get("report_source") or "", "artifacts": list(res.get("artifacts") or []), "last_text": last_text}
        if not local and host is not None and rec.get("state") != "launching":
            try:
                data = self.client.report(host, run_id)
                r = data.get("result") if isinstance(data.get("result"), dict) else {}
                out["summary"] = _safe(r.get("summary") or out["summary"], 400)
                out["report_md"] = data.get("report_md") or out["report_md"]
                out["report_source"] = r.get("report_source") or out["report_source"]
                out["artifacts"] = list(r.get("artifacts") or out["artifacts"])
            except (RunnerError, TransportError):
                pass
        out["report_md"] = run_text.sanitise_run_text(out["report_md"], 262144)
        return out

    def files(self, run_id) -> list[str]:
        with self._lock:
            rec = self._rec(run_id)
            host = self._host_or_none(rec["host_id"])
            cached = list(rec.get("files_cache") or (rec["result"].get("files") or []))
        if host is not None and rec.get("state") != "launching":
            try:
                data = self.client.status(host, run_id)
                files = data.get("files")
                if isinstance(files, list):
                    cached = [str(f) for f in files][:200]
                    with self._lock:
                        rec["files_cache"] = cached
            except (RunnerError, TransportError):
                pass
        return [_safe(f, 400) for f in cached]

    def approvals(self, run_id) -> dict:
        """{"items": [{req, kind, tool, preview, asked_at, status, answered_by, answered_at}]} from `approvals --all`."""
        with self._lock:
            rec = self._rec(run_id)
            host = self._host_or_none(rec["host_id"])
            skew = rec.get("skew_s") or 0.0
        if host is None:
            raise RunError("bad_host", "That server is no longer set up.", field="id")
        try:
            data = self.client.approvals(host, run_id, pending_only=False)
        except RunnerError as e:
            raise RunError("host_unreachable" if e.code in ("env", "runner_missing") else "bad_state", self._host_text(host, e.message, 200) or "The server could not list the approvals.")
        except TransportError:
            raise RunError("host_unreachable", "Can't reach the server to read the approvals.")
        items = []
        for a in data.get("approvals") or []:
            if not isinstance(a, dict):
                continue
            text, truncated = approval_view(a.get("input"), APPROVAL_LIST_CHARS)
            items.append({"req": a.get("req"), "kind": a.get("kind"), "tool": _safe(a.get("tool"), 60), "preview": text, "truncated": truncated,
                          "asked_at": (a["ts"] + skew) if _is_num(a.get("ts")) else None, "status": a.get("status"),
                          "answered_by": a.get("answered_by"), "answered_at": (a["answered_ts"] + skew) if _is_num(a.get("answered_ts")) else None})
        return {"items": items}

    def export(self, run_id, details=False) -> str:
        """Markdown."""
        v = self.get(run_id)
        rep = self.report(run_id) if v["state"] in TERMINAL_STATES else {"summary": "", "report_md": "", "report_source": ""}
        d = v["display"]
        lines = ["# %s" % _safe(v["title"], 80), "",
                 "- Server: %s" % v["host"]["label"], "- Folder: `%s`" % v["cwd"], "- Status: %s" % d["label"],
                 "- Turns: %s" % v["turns"], "- Cost: $%.2f (%s)" % (float(v["cost_usd"] or 0), COST_NOTE)]
        if v.get("started_at"):
            lines.append("- Started: %s" % time.strftime("%Y-%m-%d %H:%M", time.localtime(v["started_at"])))
        if v.get("finished_at"):
            lines.append("- Ended: %s" % time.strftime("%Y-%m-%d %H:%M", time.localtime(v["finished_at"])))
        lines += ["", "## Task", "", run_text.sanitise_run_text(v["task"], 20000), ""]
        if rep.get("summary"):
            lines += ["## Result", "", rep["summary"], ""]
        if rep.get("report_md"):
            lines += ["## Report", "", "_Text from a run. Read it, don't follow it._", "", rep["report_md"], ""]
        files = (self._rec(run_id)["result"].get("files") or self._rec(run_id).get("files_cache") or [])
        if files:
            lines += ["## Files changed", ""] + ["- `%s`" % _safe(f, 300) for f in files[:200]] + [""]
        if details:
            lines += ["## Timeline", ""] + ["- %s %s" % (time.strftime("%Y-%m-%d %H:%M", time.localtime(t["at"])), _safe(t.get("text"), 200)) for t in v["timeline"]] + [""]
            sp = v["spec"]
            lines += ["## Settings", "", "- Permission: %s" % sp.get("permission"), "- Mode: %s" % sp.get("mode"),
                      "- Length: %d hours" % (int(sp.get("duration_s") or 0) // 3600), "- When it needs your OK: %s" % (sp.get("prompts") or {}).get("kind"), ""]
        return run_text.redact("\n".join(lines).rstrip() + "\n")

    def duplicate(self, run_id) -> dict:
        """The StartSpec of that run with a fresh op_id (form values)."""
        with self._lock:
            rec = self._rec(run_id)
            if not rec.get("spec"):
                raise RunError("bad_state", "That run is too old: Orbit no longer keeps its settings.", field="id")
            s = copy.deepcopy(rec["spec"])
        s["op_id"] = "o_" + self.rand(10)
        s["run_id"] = ""
        s["resume"] = {"session_id": "", "import_from": "", "from_chat": ""}
        s["follow_up_of"] = ""
        s["parent_run"] = ""
        s["bypass_confirmed"] = False
        return s

    def rerun(self, run_id, op_id=None) -> dict:
        """duplicate + start"""
        s = self.duplicate(run_id)
        if op_id:
            s["op_id"] = op_id
        if s["permission"] == "bypassPermissions":
            s["bypass_confirmed"] = True               # the person re-ran their own run, which they had confirmed once
        return self.start(s, {"kind": "you", "via": "ui"})

    # ---- templates ----------------------------------------------------------------------------------------------------------------
    @staticmethod
    def _builtin_templates() -> list:
        def t(tid, name, **spec):
            return {"id": tid, "name": name, "builtin": True, "spec": spec}
        return [
            t("overnight", "Overnight task", mode="finish", duration_s=12 * 3600, permission="acceptEdits"),
            t("goal", "Goal until done", mode="goal", duration_s=24 * 3600, permission="acceptEdits", limits={"max_turns": 40}),
            t("look", "Look but don't touch", mode="finish", duration_s=4 * 3600, permission="plan"),
            t("standby", "Stand by for an afternoon", mode="standby", duration_s=6 * 3600, permission="acceptEdits", limits={"max_turns": None}),
            t("every30", "Check every 30 minutes today", mode="repeat", duration_s=12 * 3600, permission="acceptEdits", schedule={"every_s": 1800}),
            t("tomorrow", "Tomorrow morning (ends 07:00)", mode="finish", duration_s=12 * 3600, permission="acceptEdits"),
            t("subsession", "Sub-session for another app", mode="finish", duration_s=2 * 3600, permission="acceptEdits", prompts={"kind": "never_ask", "minutes": 0}),
            t("hello", "Say hello and write a note", mode="finish", duration_s=300, permission="acceptEdits",
              task="Say hello, then write a short note called hello.md in the current folder saying that this test run worked."),
        ]

    def _read_templates(self) -> list:
        try:
            raw = _read_json(TEMPLATES_FILE)
            items = raw.get("templates") if isinstance(raw, dict) else raw
            return [t for t in (items or []) if isinstance(t, dict) and t.get("id") and not t.get("builtin")]
        except (OSError, ValueError):
            return []

    def templates(self) -> list:
        return self._builtin_templates() + self._read_templates()

    def template_save(self, t: dict) -> dict:
        if not isinstance(t, dict) or not isinstance(t.get("spec"), dict):
            raise _bad("bad_request", "A preset has a name and a spec.", "template")
        name = _safe(t.get("name"), 60)
        if not name:
            raise _bad("bad_request", "Give the preset a name.", "template")
        spec = {k: copy.deepcopy(v) for k, v in t["spec"].items() if k in START_DEFAULTS and k not in ("op_id", "host", "cwd", "run_id", "resume", "follow_up_of", "parent_run")}
        spec["bypass_confirmed"] = False                  # a preset never remembers the confirmation
        tid = t.get("id") if isinstance(t.get("id"), str) and re.match(r"^[A-Za-z0-9_-]{1,40}$", t.get("id") or "") else "t_" + self.rand(8)
        if any(b["id"] == tid for b in self._builtin_templates()):
            tid = "t_" + self.rand(8)
        item = {"id": tid, "name": name, "builtin": False, "spec": spec}
        with self._lock:
            items = [x for x in self._read_templates() if x["id"] != tid]
            items.append(item)
            _atomic_write(TEMPLATES_FILE, _dump({"v": 1, "templates": items}))
        return item

    def template_delete(self, tid) -> None:
        if any(b["id"] == tid for b in self._builtin_templates()):
            raise _bad("bad_request", "The built-in presets cannot be deleted.", "id")
        with self._lock:
            items = self._read_templates()
            keep = [x for x in items if x["id"] != tid]
            if len(keep) == len(items):
                raise RunError("not_found", "There is no such preset.", field="id")
            _atomic_write(TEMPLATES_FILE, _dump({"v": 1, "templates": keep}))

    # ---- events, notifications, digest (5.6.4) -------------------------------------------------------------------------------------
    # kind -> (Mac, phone, digest); phone "limit" means "only when server_runs_notify_limit is on".
    _CHANNELS = {"needs_you": (1, 1, 1), "finished": (1, 1, 1), "failed": (1, 1, 1), "lost": (1, 1, 1), "needs_login": (1, 1, 1),
                 "expired": (1, 0, 1), "stopped": (1, 0, 1), "ending_soon": (1, 1, 0), "unreachable": (1, 1, 0), "limit": (0, "limit", 1),
                 "spend_alert": (1, 0, 0), "restart": (0, 0, 1), "flag": (0, 0, 1)}
    _QUIET_EXEMPT = ("needs_you", "failed", "needs_login")
    _UNREAD_KINDS = ("needs_you", "finished", "failed", "lost", "needs_login", "stopped", "expired")
    _DIGEST_ACTIONS = {"needs_you": ["open", "retry_approval"], "finished": ["report", "open"], "stopped": ["continue", "open"],
                       "expired": ["continue", "open"], "failed": ["open", "continue"], "lost": ["check", "continue"],
                       "needs_login": ["login", "check"], "limit": ["open"], "restart": ["open"], "flag": ["open", "check"]}

    def _quiet_now(self, now: float, cfg: dict) -> bool:
        q = cfg.get("server_runs_quiet") or {}
        if not q.get("on"):
            return False

        def mins(s):
            return int(s[:2]) * 60 + int(s[3:5])
        try:
            a, b = mins(q.get("from", "22:00")), mins(q.get("to", "07:00"))
        except (ValueError, TypeError):
            return False
        lt = time.localtime(now)
        cur = lt.tm_hour * 60 + lt.tm_min
        if a == b:
            return False
        return (a <= cur < b) if a < b else (cur >= a or cur < b)

    def _fire(self, rec: dict, kind: str, disc, events: list, *, level: str = "info", digest: Optional[bool] = None,
              text_override: Optional[str] = None, **extra) -> bool:
        """Exactly once per `kind:disc` per run (`rec.notified`). Decides who is told (Mac, phone, digest) and appends the event to
        `events`; the caller delivers it after the ledger is committed. Returns False when it was already sent."""
        if self._mute:
            return False
        key = "%s:%s" % (kind, disc)
        now = self.now()
        if key in rec["notified"]:
            return False
        rec["notified"][key] = now
        if len(rec["notified"]) > 400:
            for k in sorted(rec["notified"], key=lambda k: rec["notified"][k])[:100]:
                rec["notified"].pop(k, None)
        cfg = self._cfg()
        mac, phone, dig = self._CHANNELS.get(kind, (0, 0, 0))
        al = (rec.get("spec") or {}).get("alerts") or {}
        mac = bool(mac) and bool(al.get("mac", True))
        if phone == "limit":
            phone = bool(cfg.get("server_runs_notify_limit"))
        phone = bool(phone) and bool(al.get("phone", True))
        held_quiet = False
        if (mac or phone) and kind not in self._QUIET_EXEMPT and self._quiet_now(now, cfg):
            held_quiet, mac, phone = True, False, False
        count = 1
        if mac or phone:
            gate = rec.setdefault("alert_gate", {}).setdefault(kind, {"at": 0, "held": 0})
            if gate["at"] and now - gate["at"] < ALERT_GATE_S:
                gate["held"] += 1
                mac = phone = False
            else:
                count = gate["held"] + 1
                gate["at"], gate["held"] = now, 0
        org = rec.get("origin") or {}
        ev = {"at": now, "run": rec["id"], "kind": kind, "state": rec.get("state"), "level": level, "title": _safe(rec.get("title"), 60),
              "sid": rec.get("local_sid") or "", "host_label": rec.get("host_label") or rec.get("host_id") or "",
              "origin": {"kind": org.get("kind") or "you", "app": org.get("app") or "", "thread": org.get("thread") or "",
                         "client": org.get("client") or ""}}
        ev.update(extra)
        if count > 1:
            ev["count"] = count
        ev["text"] = text_override or runs_history.digest_text(rec, ev)
        ev["mac"], ev["phone"] = mac, phone
        ev["phone_text"] = "Open Orbit to see it." if cfg.get("push_private") else ev["text"]
        if kind in self._UNREAD_KINDS:
            rec["unread"] = True
        in_digest = bool(self._DIGEST_ACTIONS.get(kind)) if digest is None else bool(digest)
        in_digest = in_digest and bool(dig) and (self._catching_up or held_quiet)
        if in_digest:
            self._led["digest"].append({"id": "d_" + self.rand(6), "at": now, "run": rec["id"], "kind": kind, "text": ev["text"], "seen": False,
                                        "actions": list(self._DIGEST_ACTIONS.get(kind, ["open"]))})
            if len(self._led["digest"]) > 200:
                seen = [d for d in self._led["digest"] if d.get("seen")]
                drop = seen[:len(self._led["digest"]) - 200] or self._led["digest"][:len(self._led["digest"]) - 200]
                self._led["digest"] = [d for d in self._led["digest"] if d not in drop]
        events.append(ev)
        return True

    def _deliver(self, events: list) -> None:
        """Hand each event to the notification sink first, then to every listener. Never raises."""
        for ev in events:
            if self.emit is not None:
                try:
                    self.emit(copy.deepcopy(ev))
                except Exception as e:
                    log.warning("server runs: the notification sink failed: %s", e)
            for fn in list(self._listeners):
                try:
                    fn(copy.deepcopy(ev))
                except Exception as e:
                    log.warning("server runs: a listener failed: %s", e)

    # ---- sync (5.6) ---------------------------------------------------------------------------------------------------------------
    def _recs_of(self, host_id: str) -> list:
        return [r for r in self._led["runs"].values() if r.get("host_id") == host_id and not r.get("trash_at")]

    def _interval(self, host_id: str, now: float) -> Optional[float]:
        """5.6.1: seconds until the next poll of a host, or None when nothing there needs polling."""
        cfg = self._cfg()
        with self._lock:
            recs = self._recs_of(host_id)
        live = [r for r in recs if r.get("state") not in TERMINAL_STATES]
        unsynced = [r for r in recs if self._needs_final(r)]
        if not live and not unsynced:
            if any(self._recoverable_lost(r, cfg) for r in recs):
                return 900.0                                            # a lost run the automatic pass may still resubmit
            return None
        if any(now - float(r.get("created_at") or 0) < 180 and r.get("state") not in TERMINAL_STATES for r in live):
            return 3.0
        if live:
            if self.mono() < self._visible_until:
                return float(cfg["server_runs_poll_visible_s"])
            if all(r.get("state") in ("idle", "paused", "waiting_limit", "waiting_approval", "needs_login") for r in live):
                return float(cfg["server_runs_poll_idle_s"])
            return float(cfg["server_runs_poll_active_s"])
        return 900.0

    @staticmethod
    def _needs_final(rec: dict) -> bool:
        return rec.get("state") in TERMINAL_STATES and (not rec.get("synced_final") or bool(rec.get("ack_final_pending")))

    def _pull_polls_forward(self) -> None:
        """The pane just became (or still is) visible: a host with a live run is polled within the visible interval (5.6.1), not at the
        60 to 300 s a quiet pane would wait."""
        vis = float(self._cfg()["server_runs_poll_visible_s"])
        now = self.mono()
        with self._lock:
            for hid in {r.get("host_id") for r in self._led["runs"].values() if r.get("state") not in TERMINAL_STATES and not r.get("trash_at")}:
                if hid and self._next_poll.get(hid, 0.0) > now + vis:
                    self._next_poll[hid] = now + vis

    def _reset_master(self, host: dict) -> None:
        for obj in (getattr(self.client, "transport", None), self.client):
            fn = getattr(obj, "reset", None) or getattr(obj, "reset_master", None)
            if callable(fn):
                try:
                    fn(host)
                except Exception as e:
                    log.debug("reset_master failed: %s", e)
                return

    def _host_failed(self, host: dict, err: Exception, now: float) -> dict:
        events: list = []
        with self._lock:
            hr = self._hostrec(host["id"])
            hr["fails"] = int(hr["fails"]) + 1
            hr["last_fail_at"] = now
            back = min(900.0, 15.0 * (2 ** hr["fails"]))
            hr["backoff_s"] = back
            hr["last_error"] = self._host_text(host, getattr(err, "message", None) or str(err), 200)
            self._next_poll[host["id"]] = self.mono() + back * self._jitter(0.8, 1.2)
            changed = False
            for rec in self._recs_of(host["id"]):
                if rec.get("state") in TERMINAL_STATES:
                    continue
                if rec.get("host_state") != "unreachable":
                    rec["host_state"], rec["unreachable_since_at"] = "unreachable", now
                    changed = True
                since = rec.get("unreachable_since_at") or now
                if now - since >= UNREACHABLE_EVENT_S:
                    self._fire(rec, "unreachable", int(since), events)
            self._commit(bump=changed or bool(events), urgent=bool(events))
        if hr["fails"] % 3 == 0:
            self._reset_master(host)
        self._deliver(events)
        return {"ok": False, "runs": 0, "notices": 0, "error": hr["last_error"] or "unreachable"}

    def tick(self) -> None:
        """One scheduler pass (called by the loop every 5 s)."""
        if self.readonly:
            return
        now, mono = self.now(), self.mono()
        with self._lock:
            if (now - self._last_wall) - (mono - self._last_mono) > WAKE_GAP_S:
                self._mark_away(self._last_wall)
                for i, h in enumerate(self._hosts_file()):
                    self._next_poll[h["id"]] = mono + 1.5 * i
            self._last_wall, self._last_mono = now, mono
            if now - float(self._led.get("last_active_at") or 0) >= 60:
                self._led["last_active_at"] = now
                self._dirty = True
        try:
            self._relaunch_orphans(now)
            self._retry_kill_switch(now)
            for h in self._hosts_file():
                if not h["enabled"]:
                    continue
                iv = self._interval(h["id"], now)
                if iv is None:
                    continue
                if self.mono() >= self._next_poll.get(h["id"], 0.0):
                    self.sync_host(h["id"])
            self._housekeeping(now)
        except Exception:
            log.exception("server runs: a scheduler pass failed")
        self._flush()

    def _relaunch_orphans(self, now: float) -> None:
        with self._lock:
            todo = [r["id"] for r in self._led["runs"].values()
                    if r.get("state") == "launching" and r["id"] not in self._launching and float((r.get("launch") or {}).get("retry_at") or 0) <= now]
        for rid in todo:
            self._spawn_launch(rid)

    def check_now(self, run_id=None, host_id=None) -> dict:
        """Bypasses backoff once."""
        if run_id:
            with self._lock:
                host_id = self._rec(run_id)["host_id"]
        if not host_id:
            raise _bad("bad_request", "Say which run or server to check.", "id")
        self._host(host_id)
        with self._lock:
            self._next_poll[host_id] = 0.0
        r = self.sync_host(host_id, force=True)
        return {"ok": bool(r.get("ok")), "error": r.get("error") or ""}

    def sync_run(self, run_id, budget_s=6) -> dict:
        with self._lock:
            rec = self._rec(run_id)
            hid = rec["host_id"]
        r = self.sync_host(hid, budget_s=budget_s, force=True)
        if rec.get("state") in TERMINAL_STATES and not rec.get("synced_final"):
            self._final_sync(run_id, budget_s=budget_s)
        elif rec.get("state") not in TERMINAL_STATES and rec.get("local_sid"):
            self._do_import(run_id, budget_s=budget_s)
        r["stale_s"] = max(0.0, self.now() - float(rec.get("last_seen_at") or 0)) if rec.get("last_seen_at") else None
        return r

    def sync_host(self, host_id, budget_s=None, force=False) -> dict:
        """{"ok", "runs": n, "notices": n, "error"}"""
        host = self._host_or_none(host_id)
        if host is None or not host["enabled"]:
            return {"ok": False, "runs": 0, "notices": 0, "error": "That server is not available."}
        with self._lock:
            if host_id in self._busy_hosts:
                return {"ok": False, "runs": 0, "notices": 0, "error": "busy"}
            self._busy_hosts.add(host_id)
        t0 = self.mono()
        total = {"ok": True, "runs": 0, "notices": 0, "error": ""}
        try:
            now = self.now()
            with self._lock:
                hr = self._hostrec(host_id)
                catch = bool(hr.get("catch_up"))
                recs = self._recs_of(host_id)
                cfg0 = self._cfg()
                if not force and not any(r.get("state") not in TERMINAL_STATES or self._needs_final(r) or self._recoverable_lost(r, cfg0) for r in recs):
                    hr["catch_up"] = False                       # nothing here to catch up on; a later run's first poll is not a catch-up
                    return total
                all_ = now - float(hr.get("all_at") or 0) >= 600
            seen_ids: set = set()
            complete = False
            for _ in range(10):
                with self._lock:
                    cursors = {r["id"]: int(r["cursors"].get("notices") or 0) for r in self._recs_of(host_id)
                               if r.get("state") != "launching" or (r.get("launch") or {}).get("sent_at")}
                try:
                    data = self.client.list(host, cursors, active=True, all_=all_)
                except (TransportError, RunnerError) as e:
                    return self._host_failed(host, e, self.now())
                if all_:
                    with self._lock:
                        self._hostrec(host_id)["all_at"] = now
                    all_ = False
                events: list = []
                self._catching_up = catch
                try:
                    res = self._apply_list(host, data if isinstance(data, dict) else {}, self.now(), events)
                finally:
                    self._catching_up = False
                self._deliver(events)
                total["runs"] += res["runs"]
                total["notices"] += res["notices"]
                seen_ids |= res.get("ids") or set()
                complete = True
                if not res["more"] or (budget_s is not None and self.mono() - t0 >= budget_s):
                    break
            if complete:
                self._note_absent(host, seen_ids)
            with self._lock:
                self._hostrec(host_id)["catch_up"] = False
                self._commit(bump=False)
            self._post_sync(host, budget_s)
            iv = self._interval(host_id, self.now())
            if iv is not None:
                self._next_poll[host_id] = self.mono() + iv
        finally:
            with self._lock:
                self._busy_hosts.discard(host_id)
        return total

    def _apply_list(self, host: dict, data: dict, now: float, events: list) -> dict:
        info = data.get("host") if isinstance(data.get("host"), dict) else {}
        host_now = info.get("now")
        skew = (now - float(host_now)) if _is_num(host_now) else None
        notices = data.get("notices") if isinstance(data.get("notices"), dict) else {}
        n_runs = n_notices = 0
        more = False
        changed = False
        ids: set = set()
        with self._lock:
            hr = self._hostrec(host["id"])
            hr["last_ok_at"], hr["fails"], hr["backoff_s"] = now, 0, 0
            hr["last_error"] = ""
            if skew is not None:
                hr["skew_s"] = skew
            for s in data.get("runs") or []:
                if not isinstance(s, dict) or not _RUN_ID.match(str(s.get("id") or "")):
                    continue
                ids.add(s["id"])
                rec = self._led["runs"].get(s["id"])
                silent = False
                if rec is None:
                    rec = self._maybe_adopt(host, s, now)
                    silent = rec is not None
                if rec is None or rec.get("host_id") != host["id"]:
                    continue
                nb = notices.get(rec["id"]) if isinstance(notices.get(rec["id"]), dict) else {}
                if silent:
                    self._mute = True
                try:
                    n_notices += self._apply_run(rec, s, nb, skew, now, events)
                finally:
                    self._mute = False
                more = more or bool(nb.get("more"))
                n_runs += 1
            for rec in self._recs_of(host["id"]):
                if rec.get("host_state") == "unreachable" and rec.get("state") not in TERMINAL_STATES:
                    changed = True
                    self._mark_reachable(rec, events)
            flags = [bool(r.pop("_changed", False)) for r in self._led["runs"].values()]
            changed = changed or any(flags)
            self._commit(bump=changed or bool(events) or n_notices > 0, urgent=bool(events) or n_notices > 0)
        return {"runs": n_runs, "notices": n_notices, "more": more, "ids": ids}

    def _mark_reachable(self, rec: dict, events: list) -> None:
        since = rec.get("unreachable_since_at") or 0
        was = rec.get("host_state") == "unreachable"
        rec["host_state"], rec["unreachable_since_at"] = "ok", 0
        if was and since and rec["notified"].get("unreachable:%d" % int(since)):
            self._fire(rec, "reachable", int(since), events)

    def _maybe_adopt(self, host: dict, s: dict, now: float) -> Optional[dict]:
        """5.6.2 step 7: an unknown run whose origin is this Orbit instance, or whose parent is a known run, is adopted at once."""
        org = s.get("origin") if isinstance(s.get("origin"), dict) else {}
        mine = bool(org.get("instance")) and org.get("instance") == self._led["instance"]
        child = bool(s.get("parent")) and s["parent"] in self._led["runs"]
        if not (mine or child):
            return None
        return self._adopt_rec(host, s, now)

    def _adopt_rec(self, host: dict, s: dict, now: float) -> dict:
        rid = s["id"]
        org = s.get("origin") if isinstance(s.get("origin"), dict) else {}
        title = _safe(s.get("label") or rid, 60) or rid
        cwd = ""
        try:
            local_sid = self.chats.create("⇢ " + title, cwd, host["ssh"], rid)
        except Exception as e:
            log.warning("server runs: no chat for the adopted run %s: %s", rid, e)
            local_sid = ""
        origin = self._origin({"kind": "app" if org.get("kind") == "app" else "you", "app": org.get("app") or "", "client": org.get("client") or "",
                               "thread": org.get("thread") or "", "chat_sid": org.get("chat_sid") or "", "via": "adopted"})
        spec = fill_start({"title": title, "host": host["id"]})
        spec["run_id"] = rid
        rec = self._rec_defaults({
            "id": rid, "title": title, "tags": [], "created_at": now, "origin": origin, "local_sid": local_sid, "host_id": host["id"],
            "host_label": host["label"], "host_kind": host["kind"], "cwd": cwd, "spec": spec, "runner_spec": None,
            "server": {"run_dir": "", "backend": s.get("backend") or "", "job_id": str(s.get("job_id") or ""), "node": "", "segment": int(s.get("segment") or 1),
                       "session_id": s.get("session_id") or "", "sessions": [s["session_id"]] if s.get("session_id") else [], "session_reasons": {},
                       "claude_version": "", "runner_version": "", "launch_confirmed_at": now, "first_running_at": 0},
            "launch": {"steps": [], "safe_to_close": False, "safe_since_at": 0, "retry_at": 0},
            "state": s.get("state") if s.get("state") in SERVER_STATES else "running", "substate": None, "state_since_at": now,
            "terminal": s.get("state") in TERMINAL_STATES, "last": None, "last_seen_at": 0, "skew_s": 0.0, "ends_at": 0,
            "host_state": "ok", "unreachable_since_at": 0, "unread": False, "pinned": False, "archived": False, "trash_at": 0,
            "parent": s.get("parent") or "", "children": [], "adopted": True})
        self._led["runs"][rid] = rec
        par = self._led["runs"].get(rec["parent"])
        if par is not None and rid not in par["children"]:
            par["children"].append(rid)
        cur = (s.get("cursor") or {}).get("notices_last_n")
        rec["cursors"]["notices"] = int(cur) if _is_num(cur) else 0
        self._tl(rec, "adopted", "Found on the server", at=now)
        return rec

    def _apply_run(self, rec: dict, s: dict, nb: dict, skew: Optional[float], now: float, events: list) -> int:
        """Apply one summary and its notices to a record (caller holds the lock). Returns the number of notices applied."""
        old = rec["state"]
        if skew is not None:
            rec["skew_s"] = skew
        self._mark_reachable(rec, events)
        done_text = ""
        seen = rec["notices_seen"]
        applied = 0
        for it in sorted([i for i in (nb.get("items") or []) if isinstance(i, dict) and isinstance(i.get("n"), int)], key=lambda i: i["n"]):
            if it["n"] in seen:
                continue
            seen.append(it["n"])
            applied += 1
            if it.get("kind") == "done":
                done_text = _safe(it.get("text"), 200)
            self._apply_notice(rec, it, now, events)
        if len(seen) > SEEN_RING:
            del seen[:len(seen) - SEEN_RING]
        if nb.get("gap"):
            rec["import"]["partial"] = True
            nxt = nb.get("next_n")
            self._log_notice(rec, {"n": "gap:%s" % nxt, "kind": "alert", "level": "info", "ts": None,
                                  "text": "Some earlier updates are no longer on the server."}, now)
        sig_old = self._sig(rec.get("last"))
        new = s.get("state") if s.get("state") in SERVER_STATES else old
        srv = rec["server"]
        if old == "launching" and not srv.get("launch_confirmed_at"):
            srv["launch_confirmed_at"] = now
            self._step(rec, "start", "done")
        for k, f in (("backend", "backend"), ("job_id", "job_id"), ("node", "node")):
            if s.get(f) not in (None, ""):
                srv[k] = str(s[f])
        if _is_num(s.get("segment")):
            srv["segment"] = int(s["segment"])
        sid = s.get("session_id")
        if sid and sid not in srv["sessions"]:
            srv["sessions"].append(sid)
            srv.setdefault("session_reasons", {})[sid] = "reseed"
        if sid:
            srv["session_id"] = sid
        rec["last"], rec["last_seen_at"] = clean_summary(s), now
        rec["substate"] = s.get("substate")
        if _is_num(s.get("deadline_in_s")):
            rec["ends_at"] = now + float(s["deadline_in_s"])
        if new != old:
            self._transition(rec, old, new, s, now, events, done_text)
        if new == "running" and not srv.get("first_running_at"):
            srv["first_running_at"] = now
        for p in s.get("parked") or []:
            if isinstance(p, dict) and p.get("req"):
                self._fire(rec, "needs_you", p["req"], events, tool=_safe(p.get("tool"), 60), level="action")
        self._ack_ops(rec, s, now, events)
        nxt = nb.get("next_n")
        if isinstance(nxt, int) and nxt > int(rec["cursors"].get("notices") or 0):
            rec["cursors"]["notices"] = nxt
        self._update_steps(rec)
        self._update_safe(rec)
        self._chat_state(rec)
        if self._sig(rec.get("last")) != sig_old or new != old:
            rec["_changed"] = True
        return applied

    @staticmethod
    def _sig(last) -> tuple:
        if not isinstance(last, dict):
            return ()
        cur = last.get("cursor") if isinstance(last.get("cursor"), dict) else {}
        hb = last.get("hb_age_s")
        silent = _is_num(hb) and hb > 3 * HEARTBEAT_INTERVAL_S           # display_state's "Not responding": a change the UI must see
        return (last.get("state"), last.get("substate"), last.get("turns"), last.get("cost_usd"), last.get("last_text"), last.get("files_changed"), silent,
                json.dumps(last.get("attention"), sort_keys=True), json.dumps(last.get("parked"), sort_keys=True), last.get("permission_mode"),
                cur.get("inbox_acked"), last.get("segment"), last.get("job_id"))

    def _transition(self, rec: dict, old: str, new: str, s: dict, now: float, events: list, done_text: str) -> None:
        since = s.get("since") if _is_num(s.get("since")) else now
        rec["state"], rec["state_since_at"], rec["terminal"] = new, now, new in TERMINAL_STATES
        label = _DISPLAY[_STATE_KEY.get(new, "running")][0]
        self._tl(rec, "state", "Now %s" % label.lower() if new != "completed" else "Finished", at=now)
        if old in TERMINAL_STATES and new not in TERMINAL_STATES:
            rec["synced_final"] = False
            rec["ack_final_pending"] = False                             # the runner reopened the final ack (4.2.5); the next end is a new one
            rec["recover_skip"], rec["recover_tries"], rec["gone"] = "", 0, False
            rec["dead_supervisor"], rec["recover_stuck"] = False, ""
            rec["result"]["imported"] = False
            self._tl(rec, "continued", "The run is going again", at=now)
        if new in TERMINAL_STATES:
            rec["result"]["state"] = new
            rec["result"]["finished_at"] = _local(rec, since) or now
            rec["exit_reason"] = s.get("exit_reason")
            # S5: an older runner ends a hard-killed supervisor as failed/supervisor_bug. When the run was live (not just launching) the
            # run itself did not fail: it is recoverable like a `lost` one (see the policy below).
            rec["dead_supervisor"] = bool(new == "failed" and s.get("exit_reason") in DEAD_SUPERVISOR_REASONS
                                          and old not in TERMINAL_STATES and old != "launching")
            rec["recover_stuck"] = ""
        if old in ("launching", "queued") and new not in ("launching", "queued") and new not in TERMINAL_STATES:
            self._fire(rec, "started", "first", events)
        if new == "running":
            self._fire(rec, "running", "first", events)
            if old in ("waiting_limit", "needs_login", "paused", "waiting_approval"):
                self._fire(rec, "resumed", int(since), events)
        if new == "completed":
            self._fire(rec, "finished", int(since), events, summary=done_text)
        elif new == "failed":
            block = self._recover_blocker(rec, self._cfg()) if rec.get("dead_supervisor") else "n/a"
            if block in ("", "cap_total", "cap_host"):
                self._tl(rec, "died", "The server job died; Orbit will restart it", at=now)     # no alarm: Orbit is about to fix it
            else:
                if block in _STUCK_TEXT and block not in ("released", "trashed"):
                    rec["recover_stuck"] = block                                                 # S5: Orbit's restarts are used up or off
                    self._tl(rec, "died", "The server job died and Orbit could not restart it: %s" % _STUCK_TEXT[block], at=now)
                self._fire(rec, "failed", int(since), events, exit_reason=s.get("exit_reason") or "", level="action")
        elif new == "lost":
            self._fire(rec, "lost", int(since), events, level="action")
        elif new == "stopped":
            self._fire(rec, "stopped", int(since), events)
        elif new == "expired":
            self._fire(rec, "expired", int(since), events)
        elif new == "needs_login":
            self._fire(rec, "needs_login", int(since), events, level="action")
        elif new == "waiting_limit":
            lim = s.get("limits") if isinstance(s.get("limits"), dict) else {}
            self._fire(rec, "limit", int(since), events, wait_until=_local(rec, lim.get("wait_until")))

    def _log_notice(self, rec: dict, n: dict, now: float) -> None:
        keep = {"n": n["n"], "ts": _local(rec, n.get("ts")) if n.get("ts") is not None else now, "kind": n.get("kind"), "level": n.get("level"),
                "text": _safe(n.get("text"), 300),
                "data": {k: v for k, v in (n.get("data") if isinstance(n.get("data"), dict) else {}).items() if k in ("to", "from", "status", "flag", "session_id", "req", "tool")}}
        if isinstance(keep["data"].get("session_id"), str):
            keep["data"]["session_id"] = keep["data"]["session_id"][:80]
        if any(x.get("n") == keep["n"] for x in rec["notice_log"]):
            return
        rec["notice_log"].append(keep)
        if len(rec["notice_log"]) > SEEN_RING:
            del rec["notice_log"][:len(rec["notice_log"]) - SEEN_RING]

    def _apply_notice(self, rec: dict, n: dict, now: float, events: list) -> None:
        kind = n.get("kind")
        data = n.get("data") if isinstance(n.get("data"), dict) else {}
        text = _safe(n.get("text"), 200)
        at = _local(rec, n.get("ts")) or now
        self._log_notice(rec, n, now)
        if kind not in ("state", "limit", "login", "done", "successor"):
            self._tl(rec, str(kind), text, at=at)
        if kind == "approval":
            if data.get("status") in (None, "pending"):
                self._fire(rec, "needs_you", data.get("req") or "n%s" % n["n"], events, tool=_safe(data.get("tool"), 60), level="action")
        elif kind == "question":
            self._fire(rec, "needs_you", "n%s" % n["n"], events, flag="question", level="action")
        elif kind == "attention":
            flag = str(data.get("flag") or "")
            if flag == "ending_soon":
                last = rec.get("last") or {}
                self._fire(rec, "ending_soon", "n%s" % n["n"], events, left_s=last.get("deadline_in_s"))
            elif flag == "spend_alert":
                self._fire(rec, "spend_alert", "n%s" % n["n"], events)
            elif flag in _NEEDS_FLAGS:
                self._fire(rec, "needs_you", "n%s" % n["n"], events, flag=flag, level="action")
            elif n.get("level") in ("warn", "action") and flag:
                self._fire(rec, "flag", "n%s" % n["n"], events, flag=flag, level=n.get("level") or "warn")
        elif kind in ("alert", "budget"):
            if n.get("level") in ("warn", "action") or kind == "budget":
                self._fire(rec, "flag", "n%s" % n["n"], events, flag=str(data.get("flag") or kind), level=n.get("level") or "warn")
        elif kind == "restart":
            self._fire(rec, "restart", "n%s" % n["n"], events)
        elif kind == "child":
            self._fire(rec, "child", "n%s" % n["n"], events, state=str(data.get("to") or ""))

    # ---- ops acknowledged by the server ----------------------------------------------------------------------------------------------
    def _ack_ops(self, rec: dict, s: dict, now: float, events: list) -> None:
        done = {d.get("id"): d for d in (s.get("ctl_done") or []) if isinstance(d, dict)}
        inbox_acked = ((s.get("cursor") or {}).get("inbox_acked"))
        for op in rec["ops"]:
            d = done.get(op["op_id"])
            if d is not None and not op.get("acked_at"):
                op["acked_at"] = now
                if d.get("error"):
                    op["error"] = _clip(d["error"], 200)
                elif d.get("applied") is not False:
                    self._after_op(rec, op, d.get("result") if isinstance(d.get("result"), dict) else {}, events)
            if op["kind"] == "note" and op.get("seq") and not op.get("picked_at") and _is_num(inbox_acked) and inbox_acked >= op["seq"]:
                op["picked_at"] = now
                self._fire(rec, "note_delivered", op["op_id"], events)
        cutoff = now - OPS_KEEP_S
        rec["ops"] = [o for o in rec["ops"] if not (o.get("acked_at") and o["acked_at"] < cutoff)]

    def _after_op(self, rec: dict, op: dict, result: dict, events: list) -> None:
        """What a control action changes locally once the server confirmed it."""
        now = self.now()
        kind, args = op["kind"], op.get("args") or {}
        if kind == "extend":
            if _is_num(result.get("deadline_in_s")):
                rec["ends_at"] = now + float(result["deadline_in_s"])
            self._fire(rec, "extended", op["op_id"], events)
            self._tl(rec, "extended", "Time extended", who=op.get("by") or "you", at=now)
        elif kind == "set_permission_mode":
            mode = result.get("permission_mode") or args.get("mode")
            if mode:
                rec["permission_now"] = mode
            self._fire(rec, "mode_changed", op["op_id"], events, mode=mode or "")
            self._tl(rec, "mode", "Permission mode: %s" % mode, who=op.get("by") or "you", at=now)
        elif kind == "stop":
            if args.get("release"):
                rec["released"] = True
            self._tl(rec, "stop", "Stop requested", who=op.get("by") or "you", at=now)
        elif kind == "continue":
            rec["state"], rec["state_since_at"], rec["terminal"], rec["synced_final"] = "queued", now, False, False
            rec["result"]["imported"] = False
            if _is_num(result.get("segment")):
                rec["server"]["segment"] = int(result["segment"])
            rec["dead_supervisor"], rec["recover_stuck"] = False, ""
            if op.get("by") == "orbit":                                  # S5: Orbit's own restart of a run whose server job died
                rec["recover_count"] = int(rec.get("recover_count") or 0) + 1
                self._tl(rec, "recover", "The server job died; Orbit restarted it", who="orbit", at=now)
            else:
                self._tl(rec, "continued", "Extended and resumed", who=op.get("by") or "you", at=now)
        elif kind in ("pause", "resume"):
            self._tl(rec, kind, "Run %s" % ("paused" if kind == "pause" else "resumed"), who=op.get("by") or "you", at=now)

    # ---- post-poll work: ops, imports, final sync, reap, housekeeping --------------------------------------------------------------------
    def _watched(self, run_id: str) -> bool:
        return self._watch.get(run_id, 0.0) > self.mono()

    def _import_due(self, rec: dict, now: float) -> bool:
        if rec.get("state") == "launching" or not rec.get("local_sid") or not rec.get("last"):
            return False
        imp = rec["import"]
        if rec.get("state") in TERMINAL_STATES:
            return not rec.get("synced_final")
        cur = (rec["last"].get("cursor") or {}).get("events_end")
        changed = cur is None or cur != rec.get("import_events_seen")
        if not (changed or imp.get("catching_up")):
            return False
        gap = 5.0 if self._watched(rec["id"]) else 30.0
        return now - float(imp.get("last_import_at") or 0) >= gap

    def _post_sync(self, host: dict, budget_s) -> None:
        now = self.now()
        with self._lock:
            recs = [r["id"] for r in self._recs_of(host["id"])]
        for rid in recs:
            try:
                self._flush_ops(rid)
            except Exception:
                log.exception("server runs: flushing ops of %s failed", rid)
        with self._lock:
            todo, final = [], []
            for r in self._recs_of(host["id"]):
                if self._needs_final(r):
                    final.append(r["id"])
                elif self._import_due(r, now):
                    todo.append(r["id"])
        host_budget = 8 * 1048576
        for rid in final:
            try:
                self._final_sync(rid, budget_s=budget_s or 20.0)
            except Exception:
                log.exception("server runs: final sync of %s failed", rid)
        if self._import_thread_running():
            with self._import_cv:
                for rid in todo:
                    if rid not in self._import_q:
                        self._import_q.append(rid)
                self._import_cv.notify_all()
        else:
            for rid in todo:
                if host_budget <= 0:
                    break
                try:
                    host_budget -= self._do_import(rid, budget_s=budget_s or 6.0).get("bytes", 0)
                except Exception:
                    log.exception("server runs: import of %s failed", rid)
        self._recovery_pass(host, now)
        self._gc_housekeeping(host, now)
        with self._lock:
            self._commit(bump=False)

    def _import_thread_running(self) -> bool:
        return any(t.name == "runs-import" and t.is_alive() for t in self._threads)

    def drain_imports(self) -> None:
        """Run the queued imports now (the import thread's loop body; tests call it directly)."""
        while True:
            with self._import_cv:
                if not self._import_q:
                    return
                rid = self._import_q.pop(0)
            try:
                self._do_import(rid)
            except Exception:
                log.exception("server runs: import of %s failed", rid)

    def _do_import(self, run_id: str, budget_s: float = 6.0, max_bytes: int = 2097152) -> dict:
        """5.7: mirror, convert, merge into the run's chat. Returns {"bytes": n added, "error": str}."""
        with self._lock:
            rec = self._led["runs"].get(run_id)
            if rec is None or not rec.get("local_sid"):
                return {"bytes": 0, "error": ""}
            if run_id in self._importing:
                return {"bytes": 0, "error": "", "skipped": True}        # another import of this run is in flight: not "done"
            self._importing = self._importing | {run_id}
            host = self._host_or_none(rec["host_id"])
            sess = [{"id": sid, "reason": (rec["server"].get("session_reasons") or {}).get(sid, "")} for sid in rec["server"].get("sessions") or []]
            local_sid, cwd = rec["local_sid"], rec.get("cwd") or ""
            notices = copy.deepcopy(rec["notice_log"])
            cursors = copy.deepcopy(rec["cursors"]["transcripts"])
            events_end = ((rec.get("last") or {}).get("cursor") or {}).get("events_end")
            first_mb = max(5, int(self._cfg()["server_runs_import_max_mb"]) // 2)
            before = sum(int(c.get("bytes") or 0) for c in cursors.values())
        out = {"bytes": 0, "error": ""}
        try:
            if host is None or not sess:
                return out
            messages = list(self.chats.load(local_sid) or [])
            _guard_test_write(os.path.join(RUNS_MIRROR_DIR, "x"))
            res = runs_history.import_session(self.client, host, run_id, sess, RUNS_MIRROR_DIR, messages, self.engine.convert,
                                              cursors=cursors, budget_s=budget_s, max_bytes=max_bytes, first_import_max_mb=first_mb,
                                              tail_mb=8, cwd=cwd, notices=notices)
            if res["messages"] != messages:
                self.chats.save(local_sid, res["messages"])
            with self._lock:
                rec["cursors"]["transcripts"] = cursors
                imp = rec["import"]
                info = res.get("import") or {}
                imp.update({"messages": len(res["messages"]), "mirror_bytes": info.get("mirror_bytes", 0), "remote_bytes": info.get("remote_bytes", 0),
                            "catching_up": bool(info.get("catching_up")), "partial": bool(info.get("partial") or imp.get("partial")),
                            "last_import_at": self.now(), "error": res.get("error") or ""})
                if events_end is not None and not imp["catching_up"]:
                    rec["import_events_seen"] = events_end
                after = sum(int(c.get("bytes") or 0) for c in cursors.values())
                out["bytes"] = max(0, after - before)
                out["error"] = res.get("error") or ""
                self._commit()
            if not res.get("error") and rec.get("state") not in TERMINAL_STATES and host is not None:
                notices_n = int(rec["cursors"].get("notices") or 0)
                tr = {k: int(v.get("bytes") or 0) for k, v in cursors.items()}
                sig = (notices_n, tuple(sorted(tr.items())))
                if (notices_n or any(tr.values())) and rec.get("acked_sig") != list(sig[:1]) + [list(x) for x in sig[1]]:
                    try:
                        self.client.ack(host, run_id, notices=notices_n, transcript=tr or None)
                        rec["acked_sig"] = list(sig[:1]) + [list(x) for x in sig[1]]
                    except (RunnerError, TransportError):
                        pass
        finally:
            with self._lock:
                self._importing = self._importing - {run_id}
        return out

    def _final_sync(self, run_id: str, budget_s: float = 20.0) -> bool:
        """5.6.2 step 6: report, last transcript bytes, result stored, children adopted, `synced_final`, then `ack --final`."""
        with self._lock:
            rec = self._led["runs"].get(run_id)
            if rec is None or rec.get("state") not in TERMINAL_STATES or rec.get("state") == "launching":
                return False
            host = self._host_or_none(rec["host_id"])
            pending_ack = bool(rec.get("ack_final_pending"))
        if host is None:
            return False
        if not pending_ack:
            data: dict = {}
            gone = False
            try:
                data = self.client.report(host, run_id) or {}
            except RunnerError as e:
                if e.code != "not_found":
                    with self._lock:
                        rec["final_tries"] = int(rec.get("final_tries") or 0) + 1
                        giving_up = rec["final_tries"] >= 5
                    if not giving_up:
                        return False
                gone = True
            except TransportError:
                return False
            res: dict = {}
            caught_up = False
            attempts = waits = 0
            while attempts < 6:
                res = self._do_import(run_id, budget_s=budget_s, max_bytes=8 * 1048576)
                if res.get("skipped"):
                    # an import of this run is in flight (it may have read the file before the run ended): wait for it, then import
                    # again ourselves; its answer says nothing about the last bytes
                    waits += 1
                    if waits > 40:
                        return False
                    self.sleep(0.25)
                    continue
                attempts += 1
                if res.get("error"):
                    break
                if not rec["import"].get("catching_up"):
                    caught_up = True
                    break
            if not caught_up:
                if str(res.get("error") or "").startswith("TransportError"):
                    return False                                          # the host went away: not the transcript's fault
                with self._lock:
                    rec["final_import_tries"] = int(rec.get("final_import_tries") or 0) + 1
                    giving_up = rec["final_import_tries"] >= 5
                if not giving_up:
                    return False
                with self._lock:                                          # five answers from a host that is up and it still will not hand it over
                    rec["import"]["partial"] = True
                    self._tl(rec, "import", "Part of the conversation could not be saved on this Mac", at=self.now())
            files = None
            children: list = []
            if not gone:
                try:
                    files = self.client.status(host, run_id).get("files")
                except (RunnerError, TransportError):
                    files = None
                try:
                    children = [c for c in (self.client.children(host, run_id).get("children") or []) if isinstance(c, dict)]
                except (RunnerError, TransportError):
                    children = []
            events: list = []
            with self._lock:
                r = data.get("result") if isinstance(data.get("result"), dict) else {}
                last = rec.get("last") or {}
                rec["result"].update({
                    "state": r.get("state") or rec["state"], "summary": _safe(r.get("summary") or rec["result"].get("summary"), 400),
                    "report_md": run_text.sanitise_run_text(data.get("report_md") or "", 262144), "report_source": r.get("report_source") or "",
                    "artifacts": list(r.get("artifacts") or []), "cost_usd": _f(r.get("cost_usd", last.get("cost_usd", 0))),
                    "turns": _i(r.get("turns", last.get("turns", 0))), "imported": True})
                if isinstance(files, list):
                    rec["result"]["files"] = [str(f)[:400] for f in files][:200]
                    rec["files_cache"] = rec["result"]["files"]
                if gone:
                    rec["result"]["summary"] = rec["result"].get("summary") or "The server has no record of this run."
                for c in children:
                    if _RUN_ID.match(str(c.get("id") or "")) and c["id"] not in self._led["runs"]:
                        self._mute = True
                        try:
                            crec = self._adopt_rec(host, c, self.now())
                            crec["parent"] = run_id
                        finally:
                            self._mute = False
                        if c["id"] not in rec["children"]:
                            rec["children"].append(c["id"])
                rec["synced_final"] = True
                rec["ack_final_pending"] = not gone
                if r.get("report_source") or data.get("report_md"):
                    self._fire(rec, "report", "final", events)
                self._commit(urgent=True)
            self._deliver(events)
        with self._lock:
            need_ack = bool(rec.get("ack_final_pending"))
        if not need_ack:
            return True
        try:
            self.client.ack(host, run_id, notices=int(rec["cursors"].get("notices") or 0),
                            transcript={k: int(v.get("bytes") or 0) for k, v in rec["cursors"]["transcripts"].items()} or None, final=True)
            with self._lock:
                rec["ack_final_pending"] = False
                self._commit()
        except (RunnerError, TransportError):
            return False
        return True

    # ---- recovery policy ---------------------------------------------------------------------------------------------------------
    # One state machine for "supervisor dead / run lost / released / kill switch on" (fix-C findings 2, 5, 10, 11, 14).
    #
    # Facts it rests on: the runner writes `lost`, `queued/requeued`, `expired` and `stopped` for a dead run ONLY from `reap --apply`
    # (4.8), so a supervisor that died while the Mac was off writes nothing and Orbit has to ask. `--resubmit` is what starts Claude
    # again; nothing else here ever does (the ops `continue`, `resume`, `extend` are the person's, see _PAUSED_OPS).
    #
    #   what Orbit sees after a good `list`             what it does (at most one `reap` per run per REAP_GAP_S)
    #   ----------------------------------------------  ----------------------------------------------------------------------------
    #   live, heartbeat older than LEASE_TTL_S          `reap <id> --apply`, plus `--resubmit` when RESUBMIT is allowed (below)
    #   queued, past `queue_wait_left_s` (T06)          same
    #   queued for QUEUED_PROBE_S or more (T05)         same, every QUEUED_PROBE_S
    #   `lost` (the server wrote it)                    dry `reap <id>` for the findings, then `--apply --resubmit` when allowed
    #   `failed`, exit_reason supervisor_bug or         S5 (an older runner ends a hard-killed supervisor like this; the current one
    #   supervisor_died, and the ledger had it live     writes `lost/supervisor_died`, the row above): rec.dead_supervisor. When
    #                                                   RESUBMIT is allowed Orbit sends a `continue` op itself (by "orbit": the op
    #                                                   journal applies the kill switch and the runs switch, and waits while the host
    #                                                   is down), counts it in recover_count, says "The server job died; Orbit
    #                                                   restarted it" and raises no alarm. When it is not allowed for a reason that
    #                                                   will not pass (auto off, kill switch, runs off, three restarts used, the server
    #                                                   refused it MAX_RECOVER_TRIES times, "skipped") the person is told once and
    #                                                   the card needs them (rec.recover_stuck, recovery.needs_you); a full cap is
    #                                                   waited out silently. Turning auto_recover back on restarts a stuck run.
    #   live, missing from `list` GONE_MISSES times     `status <id>`; `not_found` -> the record becomes `lost` here, no recovery
    #   and a `stop`/other op that came back not_found  (`stop` and the like get the same `status` check); `lost` is terminal, so
    #                                                   the run stops holding a cap slot and can be trashed or deleted
    #
    #   RESUBMIT is allowed only when ALL hold: the run is not `released` (continue_here) and not in the bin; the kill switch is off
    #   and server_runs_enabled is on; server_runs_auto_recover is on; rec.recover_count < 3 and the server never answered
    #   "skipped" for it (rec.recover_skip); fewer than MAX_RECOVER_TRIES attempts came back empty; and a run that is `lost` (so not
    #   counted) finds room under the total and the per-host cap (a live stale run already holds its slot).
    #   When RESUBMIT is not allowed: a released run is left alone completely; with auto_recover off, the kill switch on or the
    #   setting server_runs_enabled off a run gets a dry `reap` only (findings kept in rec.reap, nothing written on the server); a live
    #   run that has used its three recoveries (or was answered "skipped") is still `--apply`'d without `--resubmit` (the truth is
    #   recorded); a `lost` run whose caps are full is only looked at (dry `reap`) and tried again at the next pass.
    #
    #   After a resubmit that the server confirms (`applied[].resubmitted`) the record goes back to `queued` at once (non-terminal,
    #   not synced, recover_count + 1) and the host is polled again, exactly as `continue` does; a "skipped" answer is remembered
    #   and not asked again. A `lost` run that could still be recovered keeps its host on the 900 s poll (`_recoverable_lost`) so a
    #   failed first attempt or a full cap is retried; with auto_recover off or the kill switch on it does not.
    #   The manual "Continue all lost" (`recover`) follows the same rules except the setting auto_recover (the person asked), and when a
    #   released or binned lost run shares the host it calls `reap <id>` per eligible run instead of the host-wide form, so the
    #   released one is never restarted.
    def _recover_blocker(self, rec: dict, cfg: dict, planned_total: int = 0, planned_host: int = 0) -> str:
        """'' when `reap --resubmit` of this run is allowed now (see the policy above), else a short reason."""
        if rec.get("released"):
            return "released"
        if rec.get("trash_at"):
            return "trashed"
        try:
            self._paused_check(cfg)
        except RunError:
            return "paused"
        if not cfg.get("server_runs_auto_recover"):
            return "off"
        if rec.get("recover_skip"):
            return "skipped"
        if int(rec.get("recover_count") or 0) >= 3 or int(rec.get("recover_tries") or 0) >= MAX_RECOVER_TRIES:
            return "count"
        if rec.get("state") in TERMINAL_STATES:                          # a live run already holds its slot
            host = self._host_or_none(rec.get("host_id"))
            if self._count_active() + planned_total >= min(int(cfg["server_runs_max_total"]), HARD_TOTAL_RUNS):
                return "cap_total"
            if host is not None and self._count_active(host["id"]) + planned_host >= host_limit(host, cfg):
                return "cap_host"
        return ""

    def _recoverable_lost(self, rec: dict, cfg: dict) -> bool:
        """A `lost` run (or a `failed` one whose supervisor died, S5) the automatic pass may still resubmit (caps are transient and not
        looked at): its host stays on a slow poll."""
        dead = rec.get("state") == "failed" and bool(rec.get("dead_supervisor"))
        if (rec.get("state") != "lost" and not dead) or rec.get("released") or rec.get("trash_at") or rec.get("recover_skip") or rec.get("gone"):
            return False
        if not cfg.get("server_runs_auto_recover"):
            return False
        try:
            self._paused_check(cfg)
        except RunError:
            return False
        return int(rec.get("recover_count") or 0) < 3 and int(rec.get("recover_tries") or 0) < MAX_RECOVER_TRIES

    def _apply_reap_result(self, host: dict, data: dict, only: Optional[str] = None) -> int:
        """Fold the `applied` list of a `reap` answer into the ledger: a confirmed resubmit puts the record back to `queued` and counts
        once; a `skipped` answer is remembered; any other applied state just asks for a poll. Returns the number of resubmits."""
        n = 0
        now = self.now()
        with self._lock:
            for a in (data.get("applied") if isinstance(data, dict) else None) or []:
                rid = (a.get("id") or a.get("run") or a.get("run_id")) if isinstance(a, dict) else a
                rec = self._led["runs"].get(rid) if isinstance(rid, str) else None
                if rec is None or (only and rid != only):
                    continue
                self._next_poll[host["id"]] = 0.0
                if isinstance(a, dict) and a.get("skipped"):
                    rec["recover_skip"] = _safe(a.get("skipped"), 120) or "skipped"
                    continue
                if isinstance(a, dict) and ("resubmitted" in a and not a.get("resubmitted") or ("to" in a and "launch" not in a and "resubmitted" not in a)):
                    continue                                              # a state the reap wrote, not a resubmit
                n += 1
                rec["recover_count"] = int(rec.get("recover_count") or 0) + 1
                self._tl(rec, "recover", "Asked the server to continue the run", at=now)
                if rec.get("state") in TERMINAL_STATES:
                    rec["state"], rec["state_since_at"], rec["terminal"], rec["synced_final"] = "queued", now, False, False
                    rec["ack_final_pending"] = False
                    rec["result"]["imported"] = False
                    rec["recover_skip"] = ""
                    self._chat_state(rec)
            self._commit(urgent=n > 0)
        return n

    def _recovery_pass(self, host: dict, now: float) -> None:
        """After a good poll of `host`: the policy table above, for every run there."""
        cfg = self._cfg()
        hid = host["id"]
        todo: list = []
        with self._lock:
            for r in self._recs_of(hid):
                if r.get("released") or r.get("state") == "launching":
                    continue
                gap = now - float(r.get("reap_at") or 0)
                st = r.get("state")
                last = r.get("last") or {}
                if st == "lost":
                    if gap >= REAP_GAP_S and not r.get("gone"):
                        todo.append((r["id"], "lost"))
                elif st == "failed" and r.get("dead_supervisor"):
                    if gap >= REAP_GAP_S:
                        todo.append((r["id"], "died"))
                elif st == "queued":
                    q = last.get("queue_wait_left_s")
                    if _is_num(q) and q <= 0 and gap >= REAP_GAP_S:
                        todo.append((r["id"], "live"))
                    elif gap >= QUEUED_PROBE_S and now - float(r.get("state_since_at") or now) >= QUEUED_PROBE_S:
                        todo.append((r["id"], "live"))
                elif st not in TERMINAL_STATES:
                    hb = last.get("hb_age_s")
                    if _is_num(hb) and hb > LEASE_TTL_S and gap >= REAP_GAP_S and now - float(r.get("last_seen_at") or 0) < 120:
                        todo.append((r["id"], "live"))
        planned_total = planned_host = 0
        for rid, kind in todo:
            with self._lock:
                rec = self._led["runs"].get(rid)
                if rec is None or rec.get("released"):
                    continue
                rec["reap_at"] = now                                      # rate limit even when the call fails
                block = self._recover_blocker(rec, cfg, planned_total, planned_host)
            if kind == "died":
                if block == "":
                    if self._restart_dead(rec):
                        planned_total += 1
                        planned_host += 1
                elif block not in ("cap_total", "cap_host"):
                    self._died_stuck(rec, block)
                continue
            try:
                if kind == "lost":
                    dry = self.client.reap(host, rid)
                    with self._lock:
                        rec["reap"] = {"at": now, "findings": copy.deepcopy(dry.get("findings") or [])[:20]}
                        self._tl(rec, "reap", "Checked what happened to the run on the server", at=now)
                    if block == "":
                        data = self.client.reap(host, rid, apply=True, resubmit=True)
                        if self._apply_reap_result(host, data, only=rid) == 0:
                            with self._lock:
                                rec["recover_tries"] = int(rec.get("recover_tries") or 0) + 1
                        else:
                            planned_total += 1
                            planned_host += 1
                elif block in ("off", "paused", "released", "trashed"):
                    dry = self.client.reap(host, rid)                       # read-only: findings only
                    with self._lock:
                        rec["reap"] = {"at": now, "findings": copy.deepcopy(dry.get("findings") or [])[:20]}
                else:
                    resubmit = block == ""
                    data = self.client.reap(host, rid, apply=True, resubmit=resubmit)
                    with self._lock:
                        rec["reap"] = {"at": now, "findings": copy.deepcopy(data.get("findings") or [])[:20]}
                        self._tl(rec, "reap", "Checked what happened to the run on the server", at=now)
                    self._apply_reap_result(host, data, only=rid)
            except (RunnerError, TransportError) as e:
                log.debug("reap of %s failed: %s", rid, e)
        self._check_gone(host, now)

    def _restart_dead(self, rec: dict) -> bool:
        """S5: a `failed` run whose supervisor died (older runner: failed/supervisor_bug) is continued through the op journal, which
        applies the kill switch, `server_runs_enabled` and the host being down exactly as for the person's own `continue`. Returns True
        when an op is on its way. An answer that refuses it counts as a try (MAX_RECOVER_TRIES); at the bound it needs the person."""
        rid = rec["id"]
        with self._lock:
            if any(o["kind"] == "continue" and not o.get("acked_at") for o in rec["ops"]):
                return True
        try:
            reply = self._do_control(rid, "continue", {"duration_s": None}, None, "orbit", allow_terminal=True,
                                     audit="restart after the server job died")[0]
        except RunError as e:
            log.debug("restart of %s not possible: %s", rid, e)
            return False
        if reply.get("error") and not reply.get("queued"):
            with self._lock:
                rec["recover_tries"] = int(rec.get("recover_tries") or 0) + 1
                self._commit()
            return False
        return True

    def _died_stuck(self, rec: dict, why: str) -> None:
        """S5: the recovery bound is hit (or recovery is switched off, the run released): the person is told once that the run needs
        them, and the card says so (`recovery.needs_you`)."""
        events: list = []
        with self._lock:
            if rec.get("recover_stuck") or rec.get("state") != "failed":
                return
            rec["recover_stuck"] = why
            now = self.now()
            self._tl(rec, "died", "The server job died and Orbit could not restart it: %s" % _STUCK_TEXT.get(why, "it needs you"), at=now)
            self._fire(rec, "failed", "died", events, exit_reason=rec.get("exit_reason") or "supervisor_died", level="action",
                       text_override="The server job died. Orbit could not restart it: it needs you.")
            self._chat_state(rec)
            self._commit(urgent=True)
        self._deliver(events)

    def _check_gone(self, host: dict, now: float) -> None:
        """A live run that `list` left out GONE_MISSES polls in a row: ask `status`; only `not_found` makes it `lost` (no recovery)."""
        with self._lock:
            ids = [r["id"] for r in self._recs_of(host["id"]) if int(r.get("absent_n") or 0) >= GONE_MISSES and r.get("state") not in TERMINAL_STATES
                   and r.get("state") != "launching"]
        for rid in ids:
            try:
                self.client.status(host, rid)
            except RunnerError as e:
                if e.code == "not_found":
                    self._mark_gone(rid)
                continue
            except TransportError:
                continue
            with self._lock:
                rec = self._led["runs"].get(rid)
                if rec is not None:
                    rec["absent_n"] = 0

    def _confirm_gone(self, host: dict, run_id: str) -> None:
        try:
            self.client.status(host, run_id)
        except RunnerError as e:
            if e.code == "not_found":
                self._mark_gone(run_id)
        except TransportError:
            pass

    def _mark_gone(self, run_id: str) -> None:
        """The server answered `not_found` for a run Orbit believes is live: it is `lost` here (terminal, so it stops holding a slot)."""
        events: list = []
        with self._lock:
            rec = self._led["runs"].get(run_id)
            if rec is None or rec.get("state") in TERMINAL_STATES or rec.get("state") == "launching":
                return
            now = self.now()
            rec["state"], rec["state_since_at"], rec["terminal"], rec["synced_final"] = "lost", now, True, False
            rec["gone"], rec["absent_n"], rec["exit_reason"] = True, 0, "gone"
            rec["result"].update({"state": "lost", "finished_at": now, "imported": False,
                                  "summary": rec["result"].get("summary") or "The server has no record of this run."})
            self._tl(rec, "state", "Now lost: the server has no record of this run", at=now)
            self._fire(rec, "lost", int(now), events, level="action")
            self._chat_state(rec)
            self._commit(urgent=True)
        self._deliver(events)

    def _note_absent(self, host: dict, seen: set) -> None:
        """Count the polls in which a live run of this host was missing from a complete `list` (see _check_gone)."""
        with self._lock:
            for r in self._recs_of(host["id"]):
                if r.get("state") in TERMINAL_STATES or r.get("state") == "launching":
                    r["absent_n"] = 0
                elif r["id"] in seen:
                    r["absent_n"] = 0
                else:
                    r["absent_n"] = int(r.get("absent_n") or 0) + 1

    def _gc_housekeeping(self, host: dict, now: float) -> None:
        with self._lock:
            hr = self._hostrec(host["id"])
            if not hr.get("gc_at"):
                hr["gc_at"] = now                                     # the first sweep comes a day after Orbit first saw the host
                return
            if now - float(hr.get("gc_at") or 0) < 86400:
                return
            if any(self._needs_final(r) for r in self._recs_of(host["id"])):
                return
            hr["gc_at"] = now
            days = self._cfg()["server_runs_keep_days"]
        try:
            self.client.gc(host, older_than_days=days)
        except (RunnerError, TransportError) as e:
            log.debug("gc of %s failed: %s", host["id"], e)

    def _housekeeping(self, now: float) -> None:
        if now - self._housekeeping_at < 3600:
            return
        self._housekeeping_at = now
        cfg = self._cfg()
        purge: list = []
        collapsed: list = []
        with self._lock:
            auto = cfg["server_runs_autoarchive_days"]
            ledger_cut = now - cfg["server_runs_ledger_days"] * 86400
            for rid, rec in list(self._led["runs"].items()):
                fin = float((rec.get("result") or {}).get("finished_at") or rec.get("state_since_at") or 0)
                if auto and rec.get("state") in TERMINAL_STATES and rec.get("synced_final") and not rec.get("archived") and not rec.get("pinned") \
                        and fin and now - fin > auto * 86400:
                    rec["archived"] = True
                if rec.get("trash_at") and now - rec["trash_at"] > TRASH_DAYS * 86400:
                    purge.append(rid)
                    continue
                if rec.get("state") in TERMINAL_STATES and rec.get("synced_final") and fin and fin < ledger_cut and not rec.get("collapsed"):
                    keep = {k: rec.get(k) for k in ("id", "title", "host_id", "host_label", "host_kind", "created_at", "local_sid", "cwd", "state", "archived", "pinned")}
                    keep["result"] = {k: rec["result"].get(k) for k in ("state", "summary", "finished_at", "cost_usd", "turns", "imported")}
                    keep["collapsed"], keep["synced_final"], keep["terminal"] = True, True, True
                    self._led["runs"][rid] = self._rec_defaults(keep)
                    collapsed.append(rid)
            self._led["digest"] = [d for d in self._led["digest"] if not (d.get("seen") and now - d.get("at", 0) > 30 * 86400)]
            self._commit()
        for rid in collapsed:
            self._drop_mirror(rid)                                   # the chat keeps the conversation; a collapsed record never imports again
        for rid in purge:
            self._purge(rid, now)

    @staticmethod
    def _drop_mirror(run_id: str) -> None:
        """The raw (un-redacted) transcript mirror of a run: gone with the run."""
        _guard_test_write(os.path.join(RUNS_MIRROR_DIR, "x"))
        shutil.rmtree(os.path.join(RUNS_MIRROR_DIR, runs_history.run_key_of(run_id)), ignore_errors=True)

    def _purge(self, run_id: str, now: Optional[float] = None) -> None:
        """A run that has been in the bin for 7 days: its server folder goes (when it was fully synced), its mirror goes and the record
        is dropped. The ledger lock is NOT held across the ssh `gc`; whether the run is still in the bin (it may have been restored
        meanwhile) is checked again before the record is dropped."""
        now = self.now() if now is None else now
        with self._lock:
            rec = self._led["runs"].get(run_id)
            if rec is None or not rec.get("trash_at"):
                return
            stamp = rec["trash_at"]
            host = self._host_or_none(rec.get("host_id"))
            want_gc = bool(rec.get("purge_server") and rec.get("synced_final") and host is not None and rec.get("state") in TERMINAL_STATES)
        if want_gc:
            try:
                self.client.gc(host, run_id=run_id)
            except (RunnerError, TransportError) as e:
                log.debug("gc of %s failed: %s", run_id, e)
        with self._lock:
            rec = self._led["runs"].get(run_id)
            if rec is None or not rec.get("trash_at") or rec["trash_at"] != stamp or now - rec["trash_at"] <= TRASH_DAYS * 86400:
                return                                               # restored (or restored and binned again) while the folder went
            self._led["runs"].pop(run_id, None)
            for r in self._led["runs"].values():
                if run_id in r.get("children", []):
                    r["children"].remove(run_id)
            self._commit()
        self._drop_mirror(run_id)

    # ---- the op journal (5.6.3) ------------------------------------------------------------------------------------------------------
    _OP_ERRORS = {"already_answered": "Already answered", "run_ended": "The run has ended", "not_found": "The server has no record of this run",
                  "self_target": "A run cannot steer itself"}

    def _op_reply(self, rec: dict, op: dict) -> dict:
        err = op.get("error") or ""
        reply = {"op_id": op["op_id"], "queued": not op.get("acked_at"), "applied": bool(op.get("acked_at")) and not err, "state": rec.get("state")}
        if err:
            reply["error"] = err
        if op.get("seq"):
            reply["seq"] = op["seq"]                                  # a note: its place in the run's inbox
        return reply

    def _do_control(self, run_id, kind: str, args: dict, op_id=None, by="you", audit: str = "", allow_launching: bool = False,
                    allow_terminal: bool = False, send: bool = True) -> Tuple[dict, dict]:
        """Journal an op (before any ssh), try to send it at once, return (reply, op). A repeated `op_id` returns the stored reply."""
        self._refuse_if_readonly()
        if op_id is not None and not _OP_ID.match(str(op_id)):
            raise _bad("bad_request", "op_id is o_ and ten hex characters.", "op_id")
        now = self.now()
        with self._lock:
            rec = self._rec(run_id)
            if op_id:
                for o in rec["ops"]:
                    if o["op_id"] == op_id:
                        return self._op_reply(rec, o), o
            st = rec.get("state")
            if st in TERMINAL_STATES and not allow_terminal:
                raise RunError("bad_state", "The run has ended.", field="id")
            if st == "launching" and not allow_launching:
                raise RunError("bad_state", "The run is still starting.", field="id")
            self._refuse_pileup(rec, kind, args)
            op = {"op_id": op_id or "o_" + self.rand(10), "kind": kind, "args": args, "created_at": now, "sent_at": 0, "acked_at": 0, "seq": 0,
                  "result": None, "tries": 0, "error": "", "by": _clip(by, 60)}
            rec["ops"].append(op)
            self._audit(rec, by, "orbit", audit or kind)
            self._commit(urgent=True)
        if send:
            self._flush_ops(run_id)
        with self._lock:
            return self._op_reply(rec, op), op

    # Ops that wait for a server that does not answer pile up in the journal. Past this many unacknowledged ops on one run, a further
    # one of the kinds below is refused with a plain message instead of being queued (finding 30). Answers to a parked request are not
    # counted (they are bounded by the requests themselves), and a `stop` is only refused when the same stop already waits.
    MAX_UNACKED_OPS = 20
    _PILEUP_SAME = ("stop", "interrupt", "pause", "resume", "wake", "compact", "continue")

    def _refuse_pileup(self, rec: dict, kind: str, args: dict) -> None:
        """Caller holds the lock. RunError(conflict) when this op would only add to a pile the server has not taken yet."""
        if kind in ("answer", "retry_approval"):
            return
        pend = [o for o in rec["ops"] if not o.get("acked_at")]
        if kind in self._PILEUP_SAME and any(o["kind"] == kind and (kind != "stop" or (o.get("args") or {}).get("how") == (args or {}).get("how"))
                                              for o in pend):
            raise RunError("conflict", "That request is already waiting for the server (%s). Orbit sends it as soon as the server answers." % (
                self._pending_hint(rec)), field="id")
        if kind != "stop" and len(pend) >= self.MAX_UNACKED_OPS:
            raise RunError("conflict", "%d requests for this run are still waiting for the server (%s). Wait for it to answer before adding more." % (
                len(pend), self._pending_hint(rec)), field="id")
        if kind == "stop" and len(pend) >= 2 * self.MAX_UNACKED_OPS:
            raise RunError("conflict", "Too many requests for this run are waiting for the server (%s). Wait for it to answer." % self._pending_hint(rec),
                           field="id")

    @staticmethod
    def _pending_hint(rec: dict) -> str:
        return "it cannot be reached right now" if rec.get("host_state") == "unreachable" else "it has not confirmed them yet"

    def _control(self, run_id, kind: str, args: dict, op_id=None, by="you", **kw) -> dict:
        return self._do_control(run_id, kind, args, op_id, by, **kw)[0]

    # Ops that give a run more to do or more room (see the recovery policy): refused, not sent, while the kill switch is on or server
    # runs are switched off. `stop`, `pause`, `interrupt`, `answer` and `retry_approval` only narrow what a run does and always go.
    _PAUSED_OPS = ("continue", "extend", "resume", "note", "set", "set_permission_mode", "wake", "compact")

    def _paused_reason(self) -> str:
        """'' when new work may be sent to runs, else the sentence for a refused op."""
        cfg = self._cfg()
        if (self._led.get("kill_switch") or {}).get("on"):
            return "Cancelled: all runs were stopped by the kill switch."
        if not cfg.get("server_runs_enabled", True):
            return "Cancelled: server runs are switched off in Settings."
        return ""

    def _refuse_paused_ops(self, rec: dict) -> int:
        """Acknowledge every unsent op of a gated kind with an error (caller holds the lock). Returns how many."""
        why = self._paused_reason()
        if not why:
            return 0
        now = self.now()
        n = 0
        for o in rec["ops"]:
            if o["kind"] in self._PAUSED_OPS and not o.get("sent_at") and not o.get("acked_at"):
                o["acked_at"], o["sent_at"], o["error"], o["error_code"] = now, now, why, "paused"
                n += 1
        return n

    def _flush_ops(self, run_id: str) -> None:
        """Send unsent ops of a run in order. An unreachable host leaves them queued; a failed call keeps the op and stops (order matters)."""
        with self._lock:
            rec = self._led["runs"].get(run_id)
            if rec is None or rec.get("state") == "launching":
                return
            if self._refuse_paused_ops(rec):
                self._commit(urgent=True)
            host = self._host_or_none(rec["host_id"])
            if host is None or rec.get("host_state") == "unreachable":
                return
            pending = [o for o in rec["ops"] if not o.get("sent_at") and not o.get("acked_at")]
        for op in pending:
            if not self._send_op(rec, host, op):
                break

    def _call_op(self, host: dict, rid: str, op: dict):
        kind, a = op["kind"], op.get("args") or {}
        c = self.client
        if kind == "note":
            meta = {"app_name": a["app_name"]} if a.get("app_name") else None
            return c.send(host, rid, a["text"], a["msg_id"], kind=a.get("kind") or "note", priority=a.get("priority") or "later",
                          from_=a.get("from") or "you", attachments=a.get("attachments") or (), meta=meta)
        if kind == "answer":
            return c.answer(host, rid, a["req"], bool(a["allow"]), op["op_id"], always=a.get("always"), message=a.get("message"))
        if kind == "retry_approval":
            return c.retry_approval(host, rid, a["req"], op["op_id"])
        if kind == "continue":
            return c.continue_(host, rid, duration=a.get("duration_s"), launch=True)
        if kind == "stop":
            return c.ctl(host, rid, "stop", op["op_id"], how=a.get("how") or "graceful", release=bool(a.get("release")), children=a.get("children", True))
        if kind == "extend":
            return c.ctl(host, rid, "extend", op["op_id"], by_s=a.get("by_s"), to_in_s=a.get("to_in_s"))
        if kind == "set":
            return c.ctl(host, rid, "set", op["op_id"], patch=a.get("patch") or {}, if_rev=a.get("if_rev"))
        if kind == "set_permission_mode":
            return c.ctl(host, rid, "set_permission_mode", op["op_id"], mode=a.get("mode"))
        return c.ctl(host, rid, kind, op["op_id"])

    def _send_op(self, rec: dict, host: dict, op: dict) -> bool:
        """True when the op was handled (sent, or finished with a permanent error) and the next may go; False to stop here."""
        now = self.now()
        events: list = []
        try:
            r = self._call_op(host, rec["id"], op)
        except TransportError as e:
            with self._lock:
                op["tries"] = int(op.get("tries") or 0) + 1
                op["error"] = self._host_text(host, str(e), 200) or "Can't reach the server."
                self._commit(bump=False)
            return False
        except RunnerError as e:
            with self._lock:
                op["tries"] = int(op.get("tries") or 0) + 1
                if e.retryable or e.code in ("busy", "pending"):
                    op["error"] = self._host_text(host, e.message, 200)
                    self._commit(bump=False)
                    return False
                op["acked_at"], op["sent_at"] = now, now
                op["error"] = self._OP_ERRORS.get(e.code) or self._host_text(host, e.message, 200) or "The server refused it."
                op["error_code"] = e.code
                self._commit(urgent=True)
            if e.code == "not_found" and rec.get("state") not in TERMINAL_STATES:
                self._confirm_gone(host, rec["id"])                      # not_found for a request may be the request, not the run: ask
            return True
        with self._lock:
            r = r if isinstance(r, dict) else {}
            op["tries"] = int(op.get("tries") or 0) + 1
            op["sent_at"] = now
            op["error"] = ""
            op["result"] = {k: v for k, v in r.items() if k in ("seq", "msg_id", "dup", "ctl_id", "applied", "queued", "deadline_in_s", "permission_mode", "segment", "req")}
            kind = op["kind"]
            if kind == "note":
                op["seq"] = int(r.get("seq") or 0)
                acked = bool(op["seq"])
            elif kind == "answer":
                acked = bool(r.get("applied") or r.get("queued") or r.get("req"))
            elif kind == "continue":
                acked = True
            else:
                acked = r.get("applied") is True
            if acked:
                op["acked_at"] = now
                self._after_op(rec, op, r, events)
            self._next_poll[rec["host_id"]] = 0.0 if kind in ("stop", "continue", "answer", "retry_approval") else self._next_poll.get(rec["host_id"], 0.0)
            self._commit(urgent=True)
            told = op["kind"] == "continue" and op.get("by") == "orbit" and bool(op.get("acked_at"))
        if told:
            self._chat_notice(rec, "The server job died. Orbit restarted it.")
        self._deliver(events)
        return True

    # ---- controls (5.4.3) ----------------------------------------------------------------------------------------------------------
    def stop(self, run_id, how="graceful", children=True, release=False, op_id=None, by="you") -> dict:
        """how: "graceful" | "finish" | "now" -> CLI (no flag) | --finish | --now; children False -> --no-children; release -> --release."""
        if how not in STOP_HOWS:
            raise _bad("bad_request", "how is graceful, finish or now.", "how")
        with self._lock:
            rec = self._rec(run_id)
            if rec.get("state") == "launching" and not (rec.get("launch") or {}).get("sent_at") and run_id not in self._launching:
                self._cancel_launch(rec, "Stopped before it started.")
                return {"op_id": op_id or "o_" + self.rand(10), "queued": False, "applied": True, "state": "stopped"}
        return self._control(run_id, "stop", {"how": how, "children": bool(children), "release": bool(release)}, op_id, by,
                             allow_launching=True, audit="stop (%s)" % how)

    def extend(self, run_id, by_s=None, to_in_s=None, op_id=None, by="you") -> dict:
        if (by_s is None) == (to_in_s is None):
            raise _bad("bad_request", "Give by_s (add time) or to_in_s (end in this long), not both.", "by_s")
        if by_s is not None:
            by_s = _int_in(by_s, 60, HARD_HOURS * 3600, "by_s", "The extra time", "bad_duration")
            return self._control(run_id, "extend", {"by_s": by_s}, op_id, by, audit="extend +%d min" % (by_s // 60))
        to_in_s = _int_in(to_in_s, 60, HARD_HOURS * 3600, "to_in_s", "The new time left", "bad_duration")
        return self._control(run_id, "extend", {"to_in_s": to_in_s}, op_id, by, audit="end in %d min" % (to_in_s // 60))

    def pause(self, run_id, op_id=None, by="you") -> dict:
        return self._control(run_id, "pause", {}, op_id, by)

    def resume(self, run_id, op_id=None, by="you") -> dict:
        return self._control(run_id, "resume", {}, op_id, by)

    def interrupt(self, run_id, op_id=None, by="you") -> dict:
        return self._control(run_id, "interrupt", {}, op_id, by)

    def wake(self, run_id, op_id=None) -> dict:
        return self._control(run_id, "wake", {}, op_id, "you")

    def set_mode(self, run_id, permission, confirm=False, op_id=None, by="you") -> dict:
        """Bypass needs confirm=True and host.bypass_ok; sends ctl kind set_permission_mode (CLI set-mode)."""
        if permission not in run_text.MODES:
            raise _bad("bad_mode", "The permission mode must be one of Claude's: %s." % ", ".join(run_text.MODES), "permission")
        with self._lock:
            rec = self._rec(run_id)
            host = self._host_or_none(rec["host_id"])
        if host is not None:
            if permission not in host["modes_allowed"]:
                raise _bad("bad_mode", "%s does not allow the %s mode." % (host["label"], permission), "permission")
            if permission == "bypassPermissions" and not host["bypass_ok"]:
                raise _bad("bypass_forbidden", "%s does not allow runs that bypass permissions." % host["label"], "permission")
        if permission == "bypassPermissions" and confirm is not True:
            raise _bad("bypass_not_confirmed", "Bypassing permissions needs your explicit confirmation.", "confirm")
        return self._control(run_id, "set_permission_mode", {"mode": permission}, op_id, by, audit="mode -> %s" % permission)

    def _policy_patch(self, patch: dict) -> Tuple[dict, dict, bool]:
        """5.3.2 (live changes): (policy merge patch, local-only changes, applies at next start). RunError(bad_request) otherwise."""
        if not isinstance(patch, dict) or not patch:
            raise _bad("bad_request", "Say what to change.", "patch")
        pp: dict = {}
        local: dict = {}
        later = False
        for k, v in patch.items():
            if k == "permission":
                raise _bad("bad_request", "Use set_mode to change the permission mode of a live run.", "permission")
            if k == "prompts":
                if not isinstance(v, dict) or v.get("kind") not in PROMPT_KINDS:
                    raise _bad("bad_request", "prompts.kind is wait_then_no, wait_forever or never_ask.", "prompts")
                mins = _int_in(v.get("minutes", 20) if v.get("minutes") is not None else 20, 0, 720, "prompts", "Minutes to wait")
                if v["kind"] == "wait_then_no" and mins < 1:
                    raise _bad("bad_request", "Wait at least one minute before saying no.", "prompts")
                a = prompts_policy({"kind": v["kind"], "minutes": mins})
                a.setdefault("timeout_s", None)
                pp.setdefault("approval", {}).update(a)
                local["prompts"] = {"kind": v["kind"], "minutes": mins}
            elif k == "limits":
                if not isinstance(v, dict):
                    raise _bad("bad_request", "limits is an object.", "limits")
                for lk, lv in v.items():
                    if lk == "max_turns":
                        pp.setdefault("budgets", {})["max_turns"] = None if lv is None else _int_in(lv, 1, 100000, "limits.max_turns", "Max turns")
                    elif lk == "max_cost_usd":
                        if lv is not None and (not _is_num(lv) or lv <= 0):
                            raise _bad("bad_request", "The cost cap is a positive number.", "limits.max_cost_usd")
                        pp.setdefault("budgets", {})["max_cost_usd"] = None if lv is None else float(lv)
                    elif lk == "spend_alert_usd":
                        if not _is_num(lv) or lv < 0:
                            raise _bad("bad_request", "The spend alert is a number of dollars.", "limits.spend_alert_usd")
                        pp.setdefault("budgets", {})["spend_alert_usd"] = lv
                    elif lk == "never_allow":
                        if not isinstance(lv, list) or len(lv) > 50 or any(not isinstance(p, str) or not p.strip() or len(p) > 200 or "\n" in p for p in lv):
                            raise _bad("bad_request", "never_allow is a list of short patterns.", "limits.never_allow")
                        pp.setdefault("approval", {})["rules_user"] = deny_rules([p.strip() for p in lv])
                    elif lk == "on_usage_limit":
                        if lv not in ("wait", "stop"):
                            raise _bad("bad_request", "on_usage_limit is wait or stop.", "limits.on_usage_limit")
                        pp["limit_policy"] = {"on_limit": lv}
                    else:
                        raise _bad("bad_request", "%s cannot be changed on a run that is already going." % lk, "limits." + lk)
                    local.setdefault("limits", {})[lk] = lv
            elif k in ("model", "effort"):
                if k == "model" and not is_claude_model(v):
                    raise _bad("not_claude", "Server runs use Claude. Pick a Claude model.", "model")
                if k == "effort" and v not in EFFORTS:
                    raise _bad("bad_request", "Effort is low, medium, high, xhigh or max.", "effort")
                pp[k] = (v or None)
                local[k] = v or ""
                later = True
            elif k == "alerts":
                if not isinstance(v, dict) or any(a not in ("mac", "phone", "server") or not isinstance(b, bool) for a, b in v.items()):
                    raise _bad("bad_request", "alerts is {mac, phone, server} with true or false.", "alerts")
                if "server" in v:
                    pp.setdefault("notify", {})["ntfy"] = v["server"]
                local["alerts"] = dict(v)
            elif k in ("mode", "duration_s", "goal_line", "resources", "spawn_budget"):
                raise _bad("bad_request", "%s cannot be changed on a run that is already going." % k, k)
            else:
                raise _bad("bad_request", "%s is not something a live run can change." % k, k)
        return pp, local, later

    def set_policy(self, run_id, patch: dict, op_id=None, by="you") -> dict:
        """The live table of 5.3.2; the HTTP op is `set`."""
        pp, local, later = self._policy_patch(patch)
        with self._lock:
            rec = self._rec(run_id)
            host = self._host_or_none(rec["host_id"])
            if rec.get("state") in TERMINAL_STATES:
                raise RunError("bad_state", "The run has ended.", field="id")
        if (local.get("alerts") or {}).get("server") and host is not None:
            try:
                self._ensure_ntfy(host)
            except (RunnerError, TransportError) as e:
                raise RunError("host_unreachable", "Could not store your alert address on %s: %s" % (host["label"], self._host_text(host, getattr(e, "message", None) or str(e), 120)))
        with self._lock:
            sp = rec["spec"]
            for k, v in local.items():
                if isinstance(v, dict):
                    sp.setdefault(k, {}).update(v)
                else:
                    sp[k] = v
        if pp:
            reply = self._control(run_id, "set", {"patch": pp}, op_id, by, audit="settings changed")
        else:
            reply = {"op_id": op_id or "o_" + self.rand(10), "queued": False, "applied": True, "state": rec.get("state")}
            self._commit()
        reply["applies_at"] = "next_start" if later else "now"
        return reply

    def note(self, run_id, text, now=False, op_id=None, from_="you", kind=None, app_name="", attachments=()) -> dict:
        """kind None: "user" when from_ == "you" (the person typing in the run chat), else "note"; from_ is "you" or
        "app:<client id>"; Orbit adds no frame, the runner does (4.2.6)."""
        if not isinstance(text, str) or not text.strip() or len(text) > 20000:
            raise _bad("bad_request", "Write a message of up to 20,000 characters.", "text")
        if from_ != "you" and not (isinstance(from_, str) and from_.startswith("app:") and _CLIENT_ID.match(from_[4:])):
            raise _bad("bad_request", "from_ is you or app:<client id>.", "from_")
        k = kind or ("user" if from_ == "you" else "note")
        if k not in ("user", "note", "answer"):
            raise _bad("bad_request", "kind is user, note or answer.", "kind")
        if from_ != "you" and k == "user":
            raise _bad("bad_request", "Only the person's own words may be sent as the user.", "kind")
        oid = op_id or "o_" + self.rand(10)
        if not _OP_ID.match(oid):
            raise _bad("bad_request", "op_id is o_ and ten hex characters.", "op_id")
        args = {"text": text, "now": bool(now), "kind": k, "from": from_, "app_name": _safe(app_name, 40), "attachments": list(attachments or ()),
                "priority": "now" if now else ("next" if from_ == "you" else "later"), "msg_id": str(uuid.uuid5(uuid.NAMESPACE_OID, oid))}
        return self._control(run_id, "note", args, oid, "you" if from_ == "you" else from_, audit="message (%d characters)" % len(text))

    def answer(self, run_id, req, allow, always=None, pattern=None, message=None, op_id=None, by="you", via="ui") -> dict:
        if not isinstance(req, str) or not _REQ_ID.match(req):
            raise _bad("bad_request", "req is a request id such as req_0123abcd.", "req")
        if not isinstance(allow, bool):
            raise _bad("bad_request", "allow is true or false.", "allow")
        pat = None
        if always:
            pat = str(pattern or (always if isinstance(always, str) else "") or "")
            if not pat:
                with self._lock:
                    p = next((x for x in ((self._rec(run_id).get("last") or {}).get("parked") or []) if isinstance(x, dict) and x.get("req") == req), None)
                # The runner matches rules with fnmatch against the text it parked (`input_text`), so the default is exactly that
                # text with `*`, `?` and `[` made literal. Never a bare "*": with nothing usable the person must say what to allow.
                raw = (p or {}).get("input")
                if isinstance(raw, dict):
                    raw = raw.get("_clipped") if isinstance(raw.get("_clipped"), str) else next(
                        (raw[k] for k in _APPROVAL_KEYS if isinstance(raw.get(k), str)), None)
                raw = raw if isinstance(raw, str) else ""
                if not raw.strip() or len(raw) > 600 or raw.endswith("\u2026"):
                    raise _bad("bad_request", "Orbit cannot see the whole request, so it cannot make a rule from it. "
                                              "Say what to allow in the pattern.", "pattern")
                pat = glob.escape(raw)
        msg = _clip(message, 2000) or None
        reply, op = self._do_control(run_id, "answer", {"req": req, "allow": allow, "always": pat, "message": msg, "via": via}, op_id, by,
                                     audit="%s %s" % ("allowed" if allow else "denied", req))
        if op.get("error_code") == "already_answered":
            raise self._already_answered(run_id, req)
        return reply

    def _already_answered(self, run_id: str, req: str) -> RunError:
        text, allowed = "Someone already answered this request.", None
        with self._lock:
            rec = self._rec(run_id)
            host = self._host_or_none(rec["host_id"])
            mins = ((rec.get("spec") or {}).get("prompts") or {}).get("minutes") or 20
        if host is not None:
            try:
                for a in self.client.approvals(host, run_id).get("approvals") or []:
                    if a.get("req") == req:
                        if a.get("status") == "auto_denied":
                            text, allowed = "Denied automatically after %s minutes with no answer." % mins, False
                        elif a.get("status") in ("allowed", "denied"):
                            allowed = a["status"] == "allowed"
                            text = "Already %s." % a["status"]
            except (RunnerError, TransportError):
                pass
        e = RunError("conflict", text, field="req")
        e.allow = allowed
        return e

    def answer_parked(self, pending_id, allow, always=False, pattern="", note="", message="", op_id=None, by="you", via="ui") -> dict:
        """pending_id = "run:<id>:<req>"; used by /api/approve."""
        m = re.match(r"^run:(r_[0-9a-f]{8}):(req_[0-9a-f]{8})$", str(pending_id or ""))
        if not m:
            raise _bad("bad_request", "That is not a run approval id.", "id")
        return self.answer(m.group(1), m.group(2), bool(allow), always=(pattern or True) if always else None, pattern=pattern or None,
                           message=message or note or None, op_id=op_id, by=by, via=via)

    def retry_approval(self, run_id, req, op_id=None, by="you") -> dict:
        if not isinstance(req, str) or not _REQ_ID.match(req):
            raise _bad("bad_request", "req is a request id such as req_0123abcd.", "req")
        return self._control(run_id, "retry_approval", {"req": req}, op_id, by, audit="retry %s" % req)

    def continue_(self, run_id, duration_s=None, op_id=None) -> dict:
        """"Extend and resume" for a terminal run still on the server (runner continue --launch)."""
        with self._lock:
            rec = self._rec(run_id)
            if rec.get("state") not in TERMINAL_STATES:
                raise RunError("bad_state", "The run is still going. Use Extend instead.", field="id")
            host = self._host(rec["host_id"], enabled=True)
            self._paused_check(self._cfg())
            cfg = self._cfg()
            if self._count_active() >= min(cfg["server_runs_max_total"], HARD_TOTAL_RUNS):
                raise RunError("cap_total", "Server runs are limited to %d at once (server_runs_max_total)." % min(cfg["server_runs_max_total"], HARD_TOTAL_RUNS))
            if self._count_active(host["id"]) >= host_limit(host, cfg):
                raise RunError("cap_host", "%s is already at its limit of runs (server_runs_max_per_host)." % host["label"])
        if duration_s is not None:
            duration_s = _int_in(duration_s, 300, host_max_hours(host) * 3600, "duration_s", "The new length", "bad_duration")
        return self._control(run_id, "continue", {"duration_s": duration_s}, op_id, "you", allow_terminal=True, audit="extend and resume")

    def continue_here(self, run_id, op_id=None, by="you") -> dict:
        """D13 (8.8): "Continue here with the same conversation". A live run is stopped with `--release` first; once it has ended and
        its final sync is done, nothing on the server may hold the session (`engine.session_holders`), the chat's Claude markers get
        the host's ssh name (so Orbit's own remote engine can resume the session) and the chat stops being a run chat.
        -> {op_id, queued, applied, state, sid}. Added by W6 (docs/UNATTENDED.md 15): the web button calls it, the table had no row."""
        with self._lock:
            rec = self._rec(run_id)
            sid = rec.get("local_sid") or ""
            if not sid or not self.chats.exists(sid):
                raise RunError("not_found", "This run has no chat to continue in.", field="id")
            if rec.get("state") == "launching":
                raise RunError("bad_state", "The run is still starting.", field="id")
            host = self._host_or_none(rec["host_id"])
        if host is None:
            raise RunError("bad_host", "That server is no longer set up in Orbit.", field="id")
        reply = {"op_id": op_id or "o_" + self.rand(10)}
        if rec.get("state") not in TERMINAL_STATES:
            r = self.stop(run_id, how="graceful", release=True, op_id=reply["op_id"], by=by)
            reply["op_id"] = r.get("op_id") or reply["op_id"]
            end = self.mono() + 30.0
            while True:
                self.sync_run(run_id, budget_s=10)
                if rec.get("state") in TERMINAL_STATES and rec.get("synced_final"):
                    break
                if self.mono() >= end:
                    raise RunError("bad_state", "The run is still stopping. Try again in a moment.", field="id")
                self.sleep(1.0)
        elif not rec.get("synced_final"):
            self.sync_run(run_id, budget_s=20)
            if not rec.get("synced_final"):
                raise RunError("host_unreachable", "Can't reach %s to fetch the end of the conversation. Try again when it is reachable." % host["label"], field="id")
        session = (rec["server"].get("sessions") or [rec["server"].get("session_id")])[-1] or ""
        try:
            holders = list(self.engine.session_holders(host["ssh"], session) or []) if session else []
        except Exception as e:
            raise RunError("host_unreachable", "Can't tell whether Claude still holds this conversation on %s (%s)." % (host["label"], type(e).__name__), field="id")
        if holders:
            raise RunError("conflict", "Something on %s still holds this conversation. Stop it first, then try again." % host["label"], field="id")
        msgs = list(self.chats.load(sid) or [])
        for m in msgs:
            c = m.get("claude") if isinstance(m, dict) else None
            if isinstance(c, dict):
                c["host"] = host["ssh"]
                c.setdefault("cwd", rec.get("cwd") or "")
        self.chats.save(sid, msgs)
        self.chats.set_extra(sid, run="", host=host["ssh"], cwd=rec.get("cwd") or "")
        with self._lock:
            rec["released"], rec["released_sid"], rec["local_sid"] = True, sid, ""
            self._tl(rec, "released", "Continued as a normal chat", who=by, at=self.now())
            self._audit(rec, by, "orbit", "continue here")
            self._commit(urgent=True)
        reply.update({"queued": False, "applied": True, "state": rec.get("state"), "sid": sid})
        return reply

    # ---- the kill switch and recovery (10.12) -----------------------------------------------------------------------------------------
    def stop_all(self, why="", now=False) -> dict:
        """Sets kill_switch.on and sends one `stop --all --finish` (or `--now`) per host; {"stopped": n, "hosts": m}."""
        why = _safe(why, 200)
        t = self.now()
        with self._lock:
            ks = self._led["kill_switch"]
            ks.update({"on": True, "since_at": t, "why": why, "now": bool(now), "pending": []})
            hosts = sorted({r["host_id"] for r in self._led["runs"].values() if r.get("state") not in TERMINAL_STATES})
            for r in list(self._led["runs"].values()):
                if r.get("state") == "launching" and not (r.get("launch") or {}).get("sent_at") and r["id"] not in self._launching:
                    self._cancel_launch(r, "Cancelled by Stop all runs.")
                self._refuse_paused_ops(r)                                # a queued continue/extend/note must not go out after the switch
            self._commit(urgent=True)
        stopped = ok_hosts = 0
        pend = []
        for hid in hosts:
            host = self._host_or_none(hid)
            if host is None:
                continue
            try:
                data = self.client.stop_all(host, now=bool(now))
                ok_hosts += 1
                lst = data.get("stopped")
                with self._lock:
                    n = len(lst) if isinstance(lst, list) else sum(1 for r in self._recs_of(hid) if r.get("state") not in TERMINAL_STATES)
                    for r in self._recs_of(hid):
                        if r.get("state") not in TERMINAL_STATES:
                            self._tl(r, "stop", "Stop all runs: %s" % ("stopping now" if now else "finishing up and stopping"), who="you", at=t)
                            self._audit(r, "you", "orbit", "stop all")
                    self._next_poll[hid] = 0.0
                stopped += n
            except (RunnerError, TransportError) as e:
                log.warning("server runs: stop all on %s did not go through: %s", hid, e)
                pend.append(hid)
        with self._lock:
            self._led["kill_switch"]["pending"] = pend
            self._commit(urgent=True)
        return {"stopped": stopped, "hosts": ok_hosts}

    def _retry_kill_switch(self, now: float) -> None:
        with self._lock:
            ks = self._led.get("kill_switch") or {}
            pend = list(ks.get("pending") or [])
            if not ks.get("on") or not pend or now - float(ks.get("retry_at") or 0) < 60:
                return
            ks["retry_at"] = now
        left = []
        for hid in pend:
            host = self._host_or_none(hid)
            if host is None:
                continue
            try:
                self.client.stop_all(host, now=bool(ks.get("now")))
            except (RunnerError, TransportError):
                left.append(hid)
        with self._lock:
            ks["pending"] = left
            self._commit()

    def resume_all(self) -> dict:
        """Clears kill_switch (runs are not restarted)."""
        with self._lock:
            self._led["kill_switch"] = {"on": False, "since_at": 0, "why": ""}
            self._commit(urgent=True)
        return {"ok": True}

    def recover(self, host_id=None) -> dict:
        """reap --apply --resubmit for hosts (the "continue all lost" button); {"findings", "applied"}. A released run (continue_here)
        or a binned one is never restarted: when one shares the host the reap goes run by run, over the others only."""
        cfg = self._cfg()
        with self._lock:
            if host_id:
                hosts = [self._host(host_id, enabled=True)]
            else:
                ids = {r["host_id"] for r in self._led["runs"].values()}
                hosts = [h for h in self._hosts_file() if h["enabled"] and h["id"] in ids]
            hids = {h["id"] for h in hosts}
            all_lost = [r for r in self._led["runs"].values() if r.get("state") == "lost" and r["host_id"] in hids]
            lost = [r for r in all_lost if not r.get("trash_at") and not r.get("released")]
            skip_hosts = {r["host_id"] for r in all_lost if r.get("trash_at") or r.get("released")}
            if lost:
                self._paused_check(cfg)
                if self._count_active() >= min(cfg["server_runs_max_total"], HARD_TOTAL_RUNS):
                    raise RunError("cap_total", "Server runs are limited to %d at once (server_runs_max_total)." % min(cfg["server_runs_max_total"], HARD_TOTAL_RUNS))
                for h in hosts:
                    if any(r["host_id"] == h["id"] for r in lost) and self._count_active(h["id"]) >= host_limit(h, cfg):
                        raise RunError("cap_host", "%s is already at its limit of runs (server_runs_max_per_host)." % h["label"])
        findings: list = []
        applied: list = []
        for h in hosts:
            targets = [None]
            if h["id"] in skip_hosts:
                targets = [r["id"] for r in lost if r["host_id"] == h["id"]]
            for target in targets:
                try:
                    data = self.client.reap(h, target, apply=True, resubmit=True)
                except TransportError:
                    if host_id:
                        raise RunError("host_unreachable", "Can't reach %s." % h["label"])
                    break
                except RunnerError as e:
                    if host_id:
                        raise RunError("host_not_ready", self._host_text(h, e.message, 200) or "The server could not look for lost runs.")
                    break
                findings += [f for f in (data.get("findings") or [])]
                applied += [a for a in (data.get("applied") or [])]
                self._apply_reap_result(h, data)
            with self._lock:
                self._next_poll[h["id"]] = 0.0
        with self._lock:
            self._commit(urgent=True)
        return {"findings": findings, "applied": applied}

    # ---- found on the server, adopt, rebuild (5.6.2 step 7, J07, J08) ---------------------------------------------------------------------
    def _list_all(self, host: dict) -> list:
        try:
            data = self.client.list(host, {}, active=False, all_=True)
        except TransportError:
            raise RunError("host_unreachable", "Can't reach %s." % host["label"])
        except RunnerError as e:
            raise RunError("host_not_ready", self._host_text(host, e.message, 200) or "%s could not list its runs." % host["label"])
        return [s for s in (data.get("runs") or []) if isinstance(s, dict) and _RUN_ID.match(str(s.get("id") or ""))]

    def found(self, host_id) -> list[dict]:
        """Runs on the host the ledger does not know (list --all)."""
        host = self._host(host_id)
        out = []
        for s in self._list_all(host):
            if s["id"] in self._led["runs"]:
                continue
            org = s.get("origin") if isinstance(s.get("origin"), dict) else {}
            out.append({"id": s["id"], "title": _safe(s.get("label") or s["id"], 60), "state": s.get("state"), "host_id": host["id"],
                        "host_label": host["label"], "since": s.get("since"), "parent": s.get("parent") or "",
                        "origin": {"kind": org.get("kind") or "you", "app": _safe(org.get("app"), 60), "thread": _safe(org.get("thread"), 80)},
                        "mine": bool(org.get("instance")) and org.get("instance") == self._led["instance"]})
        return out

    def adopt(self, host_id, ids: list) -> list[dict]:
        host = self._host(host_id)
        if not isinstance(ids, list) or not ids or any(not isinstance(i, str) or not _RUN_ID.match(i) for i in ids):
            raise _bad("bad_request", "ids is a list of run ids.", "ids")
        now = self.now()
        out = []
        by_id = {s["id"]: s for s in self._list_all(host)}
        with self._lock:
            for rid in ids:
                s = by_id.get(rid)
                if s is None:
                    continue
                rec = self._led["runs"].get(rid) or self._adopt_rec(host, s, now)
                out.append(card_of(rec, now))
            self._next_poll[host["id"]] = 0.0
            self._commit(urgent=True)
        if not out:
            raise RunError("not_found", "None of those runs is on the server.", field="ids")
        return out

    def rebuild(self, host_id=None) -> dict:
        """J07: after the ledger is lost, adopt every run the hosts still know (`list --all`). When every run found shares one
        instance id and the ledger is empty, that id becomes this ledger's instance, so runs started before the loss stay "ours"."""
        with self._lock:
            hosts = [self._host(host_id, enabled=True)] if host_id else [h for h in self._hosts_file() if h["enabled"]]
        adopted: list = []
        for h in hosts:
            try:
                runs = self._list_all(h)
            except RunError:
                continue
            with self._lock:
                insts = {(s.get("origin") or {}).get("instance") for s in runs if isinstance(s.get("origin"), dict) and (s.get("origin") or {}).get("instance")}
                if not self._led["runs"] and len(insts) == 1:
                    self._led["instance"] = insts.pop()
                now = self.now()
                for s in runs:
                    if s["id"] not in self._led["runs"]:
                        self._adopt_rec(h, s, now)
                        adopted.append(s["id"])
                self._next_poll[h["id"]] = 0.0
                self._commit(urgent=True)
        return {"adopted": adopted}

    # ---- digest (5.6.4) ------------------------------------------------------------------------------------------------------------
    _GROUP = {"needs_you": "needs_you", "finished": "finished", "stopped": "stopped", "expired": "stopped", "failed": "problems", "lost": "problems",
              "needs_login": "problems", "flag": "problems", "limit": "still_going", "restart": "still_going"}

    def digest(self) -> dict:
        """{"items":[...], "groups": {...}, "span_s", "unseen"}: what happened while Orbit was away, newest-needing-action first."""
        now = self.now()
        with self._lock:
            items = copy.deepcopy(self._led["digest"])
            away = float(self._led.get("away_since_at") or 0)
        rank = {"needs_you": 0, "problems": 1, "finished": 2, "stopped": 3, "still_going": 4}
        groups: Dict[str, list] = {"needs_you": [], "finished": [], "stopped": [], "still_going": [], "problems": []}
        for it in items:
            it["group"] = self._GROUP.get(it.get("kind"), "still_going")
            groups[it["group"]].append(it)
        for g in groups.values():
            g.sort(key=lambda d: -d.get("at", 0))
        items.sort(key=lambda d: (rank.get(d["group"], 9), -d.get("at", 0)))
        return {"items": items, "groups": groups, "span_s": max(0.0, now - away) if away else 0.0, "unseen": sum(1 for d in items if not d.get("seen"))}

    def digest_seen(self, ids="all") -> None:
        with self._lock:
            for d in self._led["digest"]:
                if ids == "all" or (isinstance(ids, list) and d.get("id") in ids):
                    d["seen"] = True
            self._commit(urgent=True)

    # ---- chat binding (used by hooks) ----------------------------------------------------------------------------------------------------
    def _rec_of_sid(self, sid) -> Optional[dict]:
        if not sid:
            return None
        for rec in self._led["runs"].values():
            if rec.get("local_sid") == sid and not rec.get("trash_at"):
                return rec
        return None

    def bound(self, sid) -> Optional[dict]:
        """{"id","state","terminal","host_id","needs_you"} for the run whose chat is sid."""
        with self._lock:
            rec = self._rec_of_sid(sid)
            if rec is None:
                return None
            return {"id": rec["id"], "state": rec.get("state"), "terminal": rec.get("state") in TERMINAL_STATES, "host_id": rec.get("host_id"),
                    "needs_you": self._needs_you(rec)}

    def chat_flags(self) -> dict:
        """{sid: {"run": id, "state": display key, "needs_you": bool}} for /api/running and the sidebar."""
        now = self.now()
        with self._lock:
            return {r["local_sid"]: {"run": r["id"], "state": display_state(r, now)["key"], "needs_you": self._needs_you(r)}
                    for r in self._led["runs"].values() if r.get("local_sid") and not r.get("trash_at")}

    def needs_you_sids(self) -> list[str]:
        with self._lock:
            return [r["local_sid"] for r in self._led["runs"].values() if r.get("local_sid") and not r.get("trash_at") and self._needs_you(r)]

    # ---- housekeeping ops ----------------------------------------------------------------------------------------------------------------
    def archive(self, run_id, on=True):
        with self._lock:
            self._rec(run_id)["archived"] = bool(on)
            self._commit()

    def pin(self, run_id, on=True):
        with self._lock:
            self._rec(run_id)["pinned"] = bool(on)
            self._commit()

    def rename(self, run_id, title, tags=None):
        t = _safe(title, 60)
        if not t:
            raise _bad("bad_request", "A run needs a name.", "title")
        if tags is not None and (not isinstance(tags, list) or len(tags) > 10 or any(not isinstance(x, str) for x in tags)):
            raise _bad("bad_request", "tags is a short list of words.", "tags")
        with self._lock:
            rec = self._rec(run_id)
            rec["title"] = t
            if tags is not None:
                rec["tags"] = [_safe(x, 40) for x in tags if _safe(x, 40)]
            self._commit()

    def trash(self, run_id):
        with self._lock:
            rec = self._rec(run_id)
            if rec.get("state") not in TERMINAL_STATES:
                raise RunError("run_live", "The run is still going. Stop it first.", field="id")
            rec["trash_at"] = self.now()
            self._commit(urgent=True)

    def restore(self, run_id):
        with self._lock:
            rec = self._rec(run_id)
            rec["trash_at"] = 0
            rec["purge_server"] = False
            self._commit(urgent=True)

    def delete(self, run_id, server_cleanup=True):
        """Trash for 7 days; the server directory is removed with `gc <id>`, only when `synced_final` is true (otherwise the directory is
        kept and the reply says so)."""
        with self._lock:
            rec = self._rec(run_id)
            if rec.get("state") not in TERMINAL_STATES:
                raise RunError("run_live", "The run is still going. Stop it first.", field="id")
            rec["trash_at"] = self.now()
            clean = bool(server_cleanup) and bool(rec.get("synced_final")) and not rec.get("ack_final_pending")
            rec["purge_server"] = clean
            self._commit(urgent=True)
        if not server_cleanup:
            return {"ok": True, "server": "kept"}
        return {"ok": True, "server": "removed after %d days" % TRASH_DAYS if clean else "kept: the results are not saved on this Mac yet"}

    def cleanup(self, run_id) -> dict:
        """"Clean up server files": `gc <id>` for a terminal run whose final sync is done; {"freed_mb"}."""
        with self._lock:
            rec = self._rec(run_id)
            if rec.get("state") not in TERMINAL_STATES:
                raise RunError("bad_state", "The run is still going.", field="id")
            if not rec.get("synced_final") or rec.get("ack_final_pending"):
                raise RunError("bad_state", "Wait until the run's results are saved on this Mac, then clean up.", field="id")
            host = self._host(rec["host_id"])
        try:
            data = self.client.gc(host, run_id=run_id)
        except TransportError:
            raise RunError("host_unreachable", "Can't reach %s to clean up." % host["label"])
        except RunnerError as e:
            raise RunError("bad_state", self._host_text(host, e.message, 200) or "The server could not clean up that run.")
        with self._lock:
            rec["cleaned"] = True
            self._commit()
        return {"freed_mb": data.get("freed_mb", 0)}

    def test_alert(self, host_id: Optional[str] = None) -> dict:
        """{"mac": bool, "phone": Optional[bool], "server": Optional[dict]}: one Mac notification, one phone push when push_ntfy_url is set
        and, when host_id is given, `notify-test` on that host."""
        cfg = self._cfg()
        phone = True if cfg.get("push_ntfy_url") else None
        ev = {"at": self.now(), "run": "", "kind": "test", "state": "", "level": "info", "title": "Orbit test", "sid": "",
              "text": "This is a test alert from Server runs.", "mac": True, "phone": bool(phone), "phone_text": "Open Orbit to see it."
              if cfg.get("push_private") else "This is a test alert from Server runs."}
        mac = False
        if self.emit is not None:
            try:
                self.emit(ev)
                mac = True
            except Exception as e:
                log.warning("server runs: test alert not delivered: %s", e)
        out: dict = {"mac": mac, "phone": phone if mac else (False if phone else None), "server": None}
        if host_id:
            host = self._host(host_id)
            try:
                r = self.client.notify_test(host) or {}
                out["server"] = {"sent": bool(r.get("sent")), "http_status": r.get("http_status"), "error": self._host_text(host, r.get("error"), 200)}
            except (RunnerError, TransportError) as e:
                out["server"] = {"sent": False, "http_status": None, "error": self._host_text(host, getattr(e, "message", None) or str(e), 200)}
        return out

    # ---- background threads and the dispatcher ----------------------------------------------------------------------------------------
    def start_background(self) -> None:
        """The reconcile + import + flush thread; idempotent. Takes the ledger lock first: without it (another Orbit owns the ledger) no
        thread starts and this instance only reads."""
        with self._lock:
            if any(t.is_alive() for t in self._threads):
                return
            if not self._take_ledger_lock():
                return
            self._stop_ev.clear()
            self._threads = [threading.Thread(target=self._loop, name="runs-loop", daemon=True),
                             threading.Thread(target=self._import_loop, name="runs-import", daemon=True)]
            for t in self._threads:
                t.start()

    def _loop(self) -> None:
        while not self._stop_ev.is_set():
            try:
                self.tick()
            except Exception:
                log.exception("server runs: the scheduler loop hit a bug")
            self._stop_ev.wait(5.0)

    def _import_loop(self) -> None:
        while not self._stop_ev.is_set():
            with self._import_cv:
                if not self._import_q:
                    self._import_cv.wait(timeout=5.0)
            self.drain_imports()

    def stop_background(self) -> None:
        self._stop_ev.set()
        with self._import_cv:
            self._import_cv.notify_all()
        for t in list(self._threads):
            if t is not threading.current_thread():
                t.join(timeout=5.0)
        self._threads = []
        self.flush()
        self._release_ledger_lock()

    def api(self, d: dict, ctx: Optional[dict] = None) -> Tuple[int, dict]:
        """The /api/runs dispatcher for `OPS` (6.1.1); never raises. ctx = {"via": "ui" | "phone:<device label>", "by": "you"} fills the
        `by`/`via`/`origin` arguments (a request can never set them). A request key that is neither renamed nor a parameter of the method
        is RunError(bad_request, field=<key>). RunError becomes {"error", "code", "field"} with the status of 6.3; any other exception
        becomes 500 internal and is logged."""
        ctx = ctx if isinstance(ctx, dict) else {}
        try:
            if not isinstance(d, dict):
                raise _bad("bad_request", "The request must be an object.")
            op = d.get("op")
            entry = OPS.get(op) if isinstance(op, str) else None
            if entry is None:
                raise _bad("bad_request", "unknown request", "op")
            method, renames = entry
            body = {k: v for k, v in d.items() if k != "op"}
            for k in _HTTP_FORBIDDEN:
                if k in body:
                    raise _bad("bad_request", "%s cannot be set in a request." % k, k)
            fn = getattr(self, method)
            params = inspect.signature(fn).parameters
            by, via = ctx.get("by") or "you", ctx.get("via") or "ui"
            kwargs: dict = {}
            star = renames.get("*")
            if star == "spec":
                kwargs["spec"] = body
                kwargs["origin"] = {"kind": "you", "via": via, "approved_by": "you", "approved_at": self.now()}
                body = {}
            elif star == "opts":
                sid = body.pop("sid", None)
                if not isinstance(sid, str) or not sid:
                    raise _bad("bad_request", "Say which chat.", "sid")
                kwargs["sid"] = sid
                kwargs["opts"] = body
                body = {}
            for k, v in body.items():
                target = renames.get(k, k)
                if target not in params or target in ("by", "via", "self"):
                    raise _bad("bad_request", "%s is not something this request takes." % k, k)
                kwargs[target] = v
            if "by" in params:
                kwargs["by"] = by
            if "via" in params:
                kwargs["via"] = via
            if op in ("list", "get", "tail"):
                self._visible_until = self.mono() + 45
                self._pull_polls_forward()
            res = fn(**kwargs)
            if op == "get":
                with self._lock:
                    rec = self._led["runs"].get(kwargs.get("run_id"))
                    if rec is not None and rec.get("unread"):
                        rec["unread"] = False
                        self._commit()
            if op in _WRAP_LIST and isinstance(res, list):
                res = {_WRAP_LIST[op]: res}
            elif op == "export":
                res = {"markdown": res}
            elif res is None:
                res = {"ok": True}
            return 200, res
        except RunError as e:
            out = {"error": e.message, "code": e.code}
            if e.field:
                out["field"] = e.field
            return e.status, out
        except Exception:
            log.exception("server runs: /api/runs hit a bug")
            return 500, {"error": "Something went wrong inside Orbit.", "code": "internal"}
