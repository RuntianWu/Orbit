"""Policy for unattended runs started by other apps: per-app keys, hard ceilings, enforcement, approval cards, pre-approvals
(grants), the audit trail, idempotency and per-app events. Pure apart from `Policy`, which persists to three files.

docs/UNATTENDED.md section 7 (7.3 keys and enforcement order, 7.4 cards/grants/audit/idempotency, 7.5 events) and 6.1
(`OPS`). Imports `run_text` only. Everything time-dependent takes `now` as an argument or constructor parameter.

The pieces:
  * constants: HARD ceilings, per-app keys with their defaults, refusal codes, audit and event vocabularies;
  * pure functions: `validate_client_settings`, `folder_ok`, `normalise_start`, `evaluate` (the 19 checks in order), `make_card`,
    `card_hash`, `covers`, `agent_state`, `refusal_text`;
  * persistent objects: `Grants`, `Idem`, `Events`, `Audit`, and `Policy` which owns them plus rate limits, cooling, seen markers,
    per-run metadata, open cards and the `/api/runs` policy ops (`Policy.api`).

0 means NONE for every per-app limit (the old delegate keys use 0 for "no limit"; these never do).
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import threading
import time
import unicodedata
from typing import Callable, Dict, List, Optional, Tuple

from run_text import (  # noqa: F401  (re-exported: W4 and the bridge use them through this module)
    MODES, RUN_DATA_NOTE, canon_folder, find_secrets, inside, power, quote_block, redact, sanitise_run_text, visible_text)


def _config_dir() -> str:
    """Orbit's config folder, resolved the way qqcore.CONFIG is (qqcore is not imported: it loads the person's settings)."""
    here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    env = os.environ.get("ORBIT_HOME")
    if not env and os.path.exists(os.path.join(here, "VERSION")):
        env = "~/Library/Application Support/Orbit"
    return os.path.join(os.path.abspath(os.path.expanduser(env or here)), "config")


# Module variables; tests/conftest.py (`_runs_files_redirected`) redirects them to a tmp dir for every test.
POLICY_FILE = os.path.join(_config_dir(), "run_policy.json")      # grants, rate limits, idempotency, seen markers, cooling (0600, atomic)
AUDIT_FILE = os.path.join(_config_dir(), "run_audit.jsonl")       # append-only, hash chained, 0600, rotates at 5 MB keeping 3
EVENTS_FILE = os.path.join(_config_dir(), "run_events.json")      # per-app events ring (500)

# Ops of 6.1 that `Policy.api` implements (the dispatcher in orbit-ui sends `op in OPS` here).
OPS = frozenset({"policy_get", "policy_set", "grants", "grant_create", "grant_revoke", "audit", "audit_verify", "pause_app",
                 "resume_app", "apps"})

# ---- ceilings in code (7.3). 0 means NONE for a per-app limit; these are the largest values anything may be set to. ----------
HARD = {
    "hours": 336, "cost": 500, "children": 8, "depth": 2, "tree": 16,
    "task": 20000, "send": 8000, "report_import": 64000,
    "extensions": 3, "extend_hours": 72,
    "grant_days": 30, "grant_default_h": 12, "grant_lifetimes_h": (1, 12, 24, 168),
    "idem_days": 7, "idem_entries": 2000, "events_ring": 500, "jobs_kept": 300,
    "hosts_per_app": 8, "folders_per_host": 8,
    "run_max_concurrent": 8, "run_max_per_day": 50, "run_max_hours_per_day": 400, "run_waiting_max": 10, "run_requests_per_hour": 60,
    "global_concurrent": 16, "per_host": 6, "approval_wait_s": 86400,
}

# Per-app keys: default and ceiling (7.3). `runs` is "off" or "ask"; there is no "without asking".
CLIENT_DEFAULTS = {
    "runs": "off", "run_hosts": [], "run_folders": {}, "run_mode_max": "acceptEdits", "run_max_hours": 8, "run_max_cost_usd": 10,
    "run_max_concurrent": 2, "run_max_per_day": 6, "run_max_hours_per_day": 24, "run_depth": 1, "run_max_children": 3,
    "run_tree_max": 6, "run_spawn": "off", "run_gpu": "never", "run_notify": "always", "run_waiting_max": 3,
    "run_requests_per_hour": 6, "grant_epoch": 0,
}
CLIENT_CEILINGS = {
    "run_max_hours": 336, "run_max_cost_usd": 500, "run_max_concurrent": 8, "run_max_per_day": 50, "run_max_hours_per_day": 400,
    "run_depth": 2, "run_max_children": 8, "run_tree_max": 16, "run_waiting_max": 10, "run_requests_per_hour": 60,
}
CLIENT_CHOICES = {
    "runs": ("off", "ask"), "run_mode_max": MODES, "run_spawn": ("off", "on"), "run_gpu": ("never", "ask"),
    "run_notify": ("never", "done", "failed", "always"),
}
CLIENT_RUN_KEYS = tuple(CLIENT_DEFAULTS)
# lowest value each integer key accepts (the others start at 0: "0 means none")
_INT_MIN = {"run_max_hours": 1, "run_max_cost_usd": 1, "run_tree_max": 1}

# Global keys in run_policy.json (7.3).
GLOBAL_DEFAULTS = {"paused": False, "approval_wait_s": 21600}

# Folders that are never accepted as a run folder or write root (7.3): `/`, a bare top-level system folder, fewer than 2 segments.
BARE_FOLDERS = ("/", "/etc", "/usr", "/var", "/home", "/root", "/u")

# ---- refusal codes (7.2): every error text ends with its code in brackets ----------------------------------------------------------
REFUSAL_CODES = ("R_OFF", "R_PAUSED", "R_COOLING", "R_RATE", "R_BAD_ARGS", "R_SECRET", "R_KEY_REUSED", "R_HOST", "R_FOLDER", "R_MODEL",
                 "R_MODE", "R_HOURS", "R_COST", "R_GPU", "R_PARENT", "R_DEPTH", "R_CHILDREN", "R_CAP_APP", "R_CAP_HOST",
                 "R_CAP_GLOBAL", "R_CAP_DAY", "R_CAP_CARDS", "R_LOGIN", "R_STATE", "R_NOT_FOUND", "R_SEND_RATE", "R_SEND_SIZE",
                 "R_EXTEND_LIMIT", "R_WAIT_CAP")
# The enforcement order of `orbit_run_start` (7.3): the first failing check wins.
ENFORCEMENT_ORDER = ("R_OFF", "R_PAUSED", "R_COOLING", "R_RATE", "R_BAD_ARGS", "R_SECRET", "key lookup", "R_HOST", "R_FOLDER", "R_MODEL",
                     "R_MODE", "R_HOURS", "R_COST", "R_GPU", "R_PARENT", "R_DEPTH/R_CHILDREN", "R_CAP_*", "R_LOGIN", "coverage")

# ---- cards, grants, audit, events (7.4, 7.5) ----------------------------------------------------------------------------------------
CARD_KINDS = ("run_start", "run_extend", "run_note")        # run_note: the small card for the first note into an auto or bypass run (7.6)
CARD_WARNING_CODES = ("bypass", "auto_mode", "shared_account", "login_missing", "login_unknown", "long_run", "children", "gpu",
                      "via_relay", "hidden_chars", "quota_high", "new_folder", "continue")
GRANT_CHANNELS = ("local", "relay")
GRANT_ID_PREFIX = "pa_"
AUDIT_EVENTS = ("requested", "refused", "dry_run", "waiting", "approved", "auto_approved", "denied", "request_expired", "started",
                "start_failed", "send", "stop", "interrupt", "extend_requested", "extended", "mode_changed", "spawn_child", "flag",
                "finished", "grant_created", "grant_used", "grant_revoked", "grant_expired", "policy_changed", "app_paused",
                "app_resumed", "kill_switch", "kill_switch_released", "sync_gap", "login_missing", "cooling_on")
AUDIT_VIA = ("mcp:local", "mcp:relay", "ui", "supervisor")           # plus "phone:<device label>"
AUDIT_ROTATE_BYTES = 5 * 1024 * 1024
AUDIT_KEEP = 3
EVENT_KINDS = ("approved", "denied", "expired_request", "started", "running", "needs_you", "resumed", "report", "done", "failed",
               "stopped", "expired", "unreachable", "reachable", "flag", "child", "extended", "note_delivered")
EVENT_TEXT_MAX = 200
# Agent-facing run states (7.5) and the ledger states each is made from.
AGENT_STATES = {
    "awaiting_yes": (),                                                       # a run_start job in "waiting": no run exists yet
    "denied": (),                                                             # the job was denied or expired
    "starting": ("launching", "queued", "starting"),
    "running": ("running", "idle", "finishing"),
    "waiting_limit": ("waiting_limit",),
    "needs_you": ("waiting_approval", "needs_login"),                         # plus attention question/blocked
    "paused": ("paused",),
    "unreachable": (),                                                        # the overlay "offline"
    "done": ("completed",),
    "failed": ("failed", "lost"),
    "stopped": ("stopped",),
    "expired": ("expired",),
}
TERMINAL_AGENT_STATES = ("done", "failed", "stopped", "expired", "denied")
LEDGER_TERMINAL = ("completed", "failed", "stopped", "expired", "lost")
# Rate limits and breakers (7.4).
RATES = {
    "open_cards": 3, "send_per_hour_per_run": 30, "send_bytes_per_run": 200 * 1024, "extend_per_run": 3, "wait_concurrent_per_app": 4,
    "read_calls_per_hour": 600, "notify_per_hour": 12,
    "cooling_denials": 3, "cooling_window_s": 24 * 3600, "cooling_s": 3600,
    "pause_refusals": 5, "pause_window_s": 3600,
    "same_request_fold_s": 15 * 60, "note_window_after_yes_s": 2 * 3600, "seen_days": 90,
}
JOB_KINDS = ("run_start", "run_extend", "run_note")
LOGIN_FRESH_S = 600                    # a login probe younger than this counts for R_LOGIN
PARENT_MAX_AGE_S = 7 * 86400

RUN_RE = re.compile(r"^r_[0-9a-f]{8}$")
HOST_RE = re.compile(r"^[a-z][a-z0-9_-]{0,23}$")
KEY_RE = re.compile(r"^[A-Za-z0-9._:-]{8,80}$")
THREAD_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9 ._-]{0,47}$")
MODEL_RE = re.compile(r"^((sonnet|opus|haiku|opusplan|default|best)|claude-[A-Za-z0-9._-]{1,50})(\[[0-9a-z]{1,6}\])?$")
START_ARGS = ("host", "folder", "task", "hours", "idempotency_key", "name", "origin", "permission_mode", "max_cost_usd", "model", "follow_up_of",
              "parent_run", "allow_children", "gpu", "thread", "notify", "dry_run")

# What each refusal says (what happened and what to do). `{d}` is the detail the caller adds.
_TEXT = {
    "R_OFF": "This app may not start unattended runs yet: the person turns that on in Orbit (Settings > Helpers > Unattended runs)",
    "R_PAUSED": "Unattended runs are paused by the person; nothing can start, change or extend until they resume them. Tell them and carry on with other work",
    "R_COOLING": "The person has said no to your last requests; wait or ask them in your own words before asking again",
    "R_RATE": "Too many start attempts in the last hour; wait and try again later",
    "R_BAD_ARGS": "The request is not valid; fix the argument and call again",
    "R_SECRET": "The request contains something that looks like a secret; remove it and give a file path instead",
    "R_KEY_REUSED": "This idempotency_key was already used for different arguments. Use a new key for new work, or repeat the original call",
    "R_HOST": "That host is not one you may use; call orbit_run_hosts for the hosts you have",
    "R_FOLDER": "That folder is not allowed; use one inside the folders orbit_run_hosts lists",
    "R_MODEL": "Only Claude models run on a server (sonnet, opus, haiku or a claude-... id); leave model out for the host default",
    "R_MODE": "That permission mode is above what you may request; ask for a lower one, or ask the person",
    "R_HOURS": "That many hours is not allowed; ask for fewer",
    "R_COST": "That cost limit is not allowed; ask for less",
    "R_GPU": "GPU use is not allowed for you here; leave gpu out",
    "R_PARENT": "That parent or earlier run cannot be used; it must be your own, on the same host",
    "R_DEPTH": "Runs may not be nested that deep; start this one without a parent_run",
    "R_CHILDREN": "That many sub-runs are not allowed",
    "R_CAP_APP": "Too many of your runs are active already; wait for one with orbit_run_wait or ask the person to allow more",
    "R_CAP_HOST": "That host is full; wait for one of its runs to end, or use another host",
    "R_CAP_GLOBAL": "Orbit is running as many unattended runs as the person allows; wait for one to end",
    "R_CAP_DAY": "Your daily budget for unattended runs is used up; try again tomorrow or ask the person",
    "R_CAP_CARDS": "Too many of your requests are waiting for the person's yes; wait for them to answer",
    "R_LOGIN": "Claude is not signed in on that host; the person must sign in there first",
    "R_STATE": "The run's state does not allow that",
    "R_NOT_FOUND": "No such run; use orbit_runs to list yours",
    "R_SEND_RATE": "Too many notes for this run; wait before sending more",
    "R_SEND_SIZE": "That note is too long",
    "R_EXTEND_LIMIT": "That extension is not allowed",
    "R_WAIT_CAP": "You already have as many orbit_run_wait calls waiting as are allowed; use the one you have",
}


def refusal_body(code: str, detail: str = "") -> str:
    """`<what and what to do>[: detail]. [R_CODE]` (the bridge turns it into `Error: ...` through BridgeError)."""
    base = _TEXT.get(code, "Refused")
    d = " ".join(str(detail or "").split())[:300]
    return (base + (": " + d if d else "")).rstrip(".") + ". [" + code + "]"


def refusal_text(code: str, detail: str = "") -> str:
    """`Error: <what and what to do>. [R_CODE]` for a code of REFUSAL_CODES."""
    return "Error: " + refusal_body(code, detail)


class PolicyError(Exception):
    """A refusal with a code of REFUSAL_CODES and a plain sentence (the text ends with `[CODE]`)."""

    def __init__(self, code: str, detail: str = ""):
        self.code = code
        self.message = refusal_body(code, detail)
        super().__init__(self.message)


# ---- small helpers --------------------------------------------------------------------------------------------------------------------

def _is_int(v) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def _has_control(s: str) -> bool:
    return any(unicodedata.category(ch) in ("Cc", "Cf", "Zl", "Zp") for ch in s)


def run_id_for(client: str, key: str) -> str:
    """`"r_" + sha256("<client>:<key>").hexdigest()[:8]` (section 1, row 30; 7.7): a run's id comes from the app and its idempotency key."""
    return "r_" + hashlib.sha256(("%s:%s" % (client, key)).encode()).hexdigest()[:8]


def op_id_for(client: str, key: str, namespace: str = "") -> str:
    """`"o_" + sha256("<client>:<key>").hexdigest()[:10]` for starts (namespace ""), `"<client>:send:<key>"` for sends and
    `"<client>:extend:<key>"` for extensions (7.7). A start key may not begin `send:` or `extend:`, so the three cannot collide."""
    return "o_" + hashlib.sha256((("%s:%s:%s" % (client, namespace, key)) if namespace else ("%s:%s" % (client, key))).encode()).hexdigest()[:10]


def sha12(text: str) -> str:
    return hashlib.sha256((text or "").strip().encode("utf-8", "replace")).hexdigest()[:12]


def fmt_ago(seconds: float) -> str:
    s = max(0, int(seconds))
    if s < 90:
        return "%d s" % s if s >= 5 else "a moment"
    if s < 5400:
        return "%d min" % (s // 60)
    if s < 172800:
        return "%d h" % (s // 3600)
    return "%d days" % (s // 86400)


def fmt_span(seconds: float) -> str:
    s = max(0, int(seconds))
    if s < 60:
        return "%d s" % s
    if s < 3600:
        return "%d min" % (s // 60)
    h, m = s // 3600, (s % 3600) // 60
    return "%d h %d min" % (h, m) if m else "%d h" % h


def bare_folder(path) -> bool:
    """True for `/`, a bare top-level system folder, or anything with fewer than two segments (7.3)."""
    try:
        c = canon_folder(path)
    except ValueError:
        return True
    segs = [s for s in c.split("/") if s]
    return c in BARE_FOLDERS or len(segs) < 2


def _good_folder(path) -> bool:
    return isinstance(path, str) and not bare_folder(path)


def canon_json(obj) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


# ---- pure functions -------------------------------------------------------------------------------------------------------------------

def validate_client_settings(s: dict, registry: Optional[dict] = None) -> dict:
    """7.3: validate and normalise the per-app run keys of `s` (unknown mode, hours 0 or 337, cost 501, concurrent 9, depth 3,
    bool-as-int, relative folder, folder outside host roots, unknown host, more than 8 hosts are refused). `registry` maps host
    id -> host profile (write_roots); None skips the checks that need it. Returns the normalised dict of the run keys given;
    raises PolicyError(R_BAD_ARGS)."""
    if not isinstance(s, dict):
        raise PolicyError("R_BAD_ARGS", "settings must be an object")
    out: Dict = {}

    def bad(key, why):
        raise PolicyError("R_BAD_ARGS", "%s %s" % (key, why))

    for k, v in s.items():
        if k not in CLIENT_RUN_KEYS:
            continue
        if k == "grant_epoch":
            bad(k, "is not a setting (replacing the app's token bumps it)")
        if k in CLIENT_CHOICES:
            if v not in CLIENT_CHOICES[k]:
                bad(k, "is one of " + ", ".join(CLIENT_CHOICES[k]))
            out[k] = v
        elif k == "run_hosts":
            if not isinstance(v, list) or len(v) > HARD["hosts_per_app"] or not all(isinstance(x, str) and HOST_RE.match(x) for x in v):
                bad(k, "is a list of at most %d host ids" % HARD["hosts_per_app"])
            if len(set(v)) != len(v):
                bad(k, "lists a host twice")
            if registry is not None:
                for x in v:
                    if x not in registry:
                        bad(k, "names a host that does not exist (%s)" % x)
            out[k] = list(v)
        elif k == "run_folders":
            if not isinstance(v, dict) or len(v) > HARD["hosts_per_app"]:
                bad(k, "maps a host id to a list of folders")
            folders: Dict = {}
            for h, lst in v.items():
                if not isinstance(h, str) or not HOST_RE.match(h) or not isinstance(lst, list) or len(lst) > HARD["folders_per_host"]:
                    bad(k, "maps a host id to at most %d folders" % HARD["folders_per_host"])
                if registry is not None and h not in registry:
                    bad(k, "names a host that does not exist (%s)" % h)
                roots = [r for r in ((registry or {}).get(h) or {}).get("write_roots") or [] if _good_folder(r)]
                clean = []
                for p in lst:
                    if not isinstance(p, str):
                        bad(k, "folders are absolute paths")
                    try:
                        c = canon_folder(p)
                    except ValueError:
                        bad(k, "folders are absolute paths without .. or ~ (%s)" % str(p)[:60])
                    if bare_folder(c):
                        bad(k, "folder %s is too broad (use a project folder with at least two parts)" % c)
                    if roots and not inside(c, roots):
                        bad(k, "folder %s is outside the host's write roots" % c)
                    if c not in clean:
                        clean.append(c)
                folders[h] = clean
            out[k] = folders
        else:                                                           # the integers
            if not _is_int(v):
                bad(k, "must be a whole number")
            lo, hi = _INT_MIN.get(k, 0), CLIENT_CEILINGS.get(k)
            if v < lo or (hi is not None and v > hi):
                bad(k, "must be from %d to %s%s" % (lo, hi, " (0 means none)" if lo == 0 else ""))
            out[k] = v
    return out


def folder_ok(path, host_roots, app_folders) -> bool:
    """7.3 R_FOLDER: `path` is a valid folder (not `/` or a bare system folder, at least 2 segments), inside one of `app_folders`,
    AND inside `host_roots` when that list is non-empty (`run_text.inside(path, [])` stays False, so the host list is consulted
    only when non-empty). A host list whose every root is too broad refuses everything (fail closed)."""
    try:
        p = canon_folder(path)
    except ValueError:
        return False
    if bare_folder(p):
        return False
    good_apps = [f for f in (app_folders or []) if _good_folder(f)]
    if not good_apps or not inside(p, good_apps):
        return False
    if host_roots:
        good_roots = [r for r in host_roots if _good_folder(r)]
        if not good_roots or not inside(p, good_roots):
            return False
    return True


def normalise_start(args: dict, client: dict, registry: dict) -> dict:
    """7.2 argument schema -> the normalised start request (types, lengths, control characters; defaults from the app keys).
    Range checks that belong to a named refusal (hours, cost, mode) are left to `evaluate`; this only refuses what is malformed."""
    if not isinstance(args, dict):
        raise PolicyError("R_BAD_ARGS", "the arguments must be an object")
    for k in args:
        if k not in START_ARGS:
            raise PolicyError("R_BAD_ARGS", "unknown argument %s" % str(k)[:40])

    def text(k, maxlen, required=False, control=True):
        v = args.get(k)
        if v is None or v == "":
            if required:
                raise PolicyError("R_BAD_ARGS", "%s is required" % k)
            return ""
        if not isinstance(v, str):
            raise PolicyError("R_BAD_ARGS", "%s must be text" % k)
        v = v.strip()
        if len(v) > maxlen:
            raise PolicyError("R_BAD_ARGS", "%s is at most %d characters" % (k, maxlen))
        if control and _has_control(v):
            raise PolicyError("R_BAD_ARGS", "%s contains control or hidden characters" % k)
        return v

    host = text("host", 24, True)
    if not HOST_RE.match(host):
        raise PolicyError("R_BAD_ARGS", "host is a host id from orbit_run_hosts")
    folder_raw = args.get("folder")
    if not isinstance(folder_raw, str) or not folder_raw.strip():
        raise PolicyError("R_BAD_ARGS", "folder is required")
    if _has_control(folder_raw):
        raise PolicyError("R_BAD_ARGS", "folder contains control or hidden characters")
    try:
        folder = canon_folder(folder_raw.strip())
    except ValueError as e:
        raise PolicyError("R_BAD_ARGS", "folder: " + str(e))
    task = args.get("task")
    if not isinstance(task, str) or not task.strip():
        raise PolicyError("R_BAD_ARGS", "task is required: the complete brief")
    task = task.strip()
    if len(task) > HARD["task"] or "\x00" in task:
        raise PolicyError("R_BAD_ARGS", "task is at most %d characters and has no NUL" % HARD["task"])
    hours = args.get("hours")
    if not _is_int(hours):
        raise PolicyError("R_BAD_ARGS", "hours is a whole number")
    key = args.get("idempotency_key")
    if not isinstance(key, str) or not KEY_RE.match(key):
        raise PolicyError("R_BAD_ARGS", "idempotency_key is 8 to 80 letters, digits or . _ : -")
    if key.startswith("send:") or key.startswith("extend:"):
        raise PolicyError("R_BAD_ARGS", "idempotency_key may not start with send: or extend:")
    name, origin = text("name", 60), text("origin", 80)
    mode = args.get("permission_mode")
    if mode is None:
        mode = "acceptEdits"
    if not isinstance(mode, str):
        raise PolicyError("R_BAD_ARGS", "permission_mode must be text")
    cost = args.get("max_cost_usd")
    if cost is None:
        cost = client.get("run_max_cost_usd", CLIENT_DEFAULTS["run_max_cost_usd"])
    if not _is_int(cost):
        raise PolicyError("R_BAD_ARGS", "max_cost_usd is a whole number")
    model = args.get("model")
    if model is not None and not isinstance(model, str):
        raise PolicyError("R_BAD_ARGS", "model must be text")
    model = (model or "").strip()
    if len(model) > 60 or _has_control(model):
        raise PolicyError("R_BAD_ARGS", "model is at most 60 characters")
    refs = {}
    for k in ("follow_up_of", "parent_run"):
        v = args.get(k)
        if v in (None, ""):
            refs[k] = ""
        elif isinstance(v, str) and RUN_RE.match(v):
            refs[k] = v
        else:
            raise PolicyError("R_BAD_ARGS", "%s is a run id like r_0123abcd" % k)
    kids = args.get("allow_children", 0)
    if kids is None:
        kids = 0
    if not _is_int(kids) or kids < 0:
        raise PolicyError("R_BAD_ARGS", "allow_children is a whole number from 0")
    for k in ("gpu", "dry_run"):
        if args.get(k) is not None and not isinstance(args.get(k), bool):
            raise PolicyError("R_BAD_ARGS", "%s is true or false" % k)
    thread = args.get("thread")
    if thread in (None, ""):
        thread = ""
    elif not isinstance(thread, str) or not THREAD_RE.match(thread):
        raise PolicyError("R_BAD_ARGS", "thread is the name of one of your orbit_talk threads")
    notify = args.get("notify") or client.get("run_notify", "always")
    if notify not in CLIENT_CHOICES["run_notify"]:
        raise PolicyError("R_BAD_ARGS", "notify is one of never, done, failed, always")
    return {"host": host, "folder": folder, "task": task, "hours": hours, "mode": mode, "cost": cost, "model": model, "name": name,
            "origin": origin, "follow_up_of": refs["follow_up_of"], "parent_run": refs["parent_run"], "allow_children": kids,
            "gpu": bool(args.get("gpu")), "thread": thread, "notify": notify, "key": key, "dry_run": bool(args.get("dry_run"))}


def args_sha(s: dict) -> str:
    """The canonical hash of a start: host, folder, task (stripped), hours, mode, cost, model, follow_up_of, parent_run,
    allow_children, gpu. name, origin, thread, notify and dry_run do not change it (7.4)."""
    keys = ("host", "folder", "task", "hours", "mode", "cost", "model", "follow_up_of", "parent_run", "allow_children", "gpu")
    d = {k: s.get(k) for k in keys}
    d["task"] = (d["task"] or "").strip()
    return hashlib.sha256(canon_json(d).encode()).hexdigest()


class Decision:
    """Result of `evaluate`: refused (code, text), replay (an earlier job or run), covered (grant id) or needs a card."""

    def __init__(self, kind: str = "", **kw):
        self.kind: str = kind                       # "refused" | "replay" | "covered" | "card"
        self.code: str = ""
        self.text: str = ""                         # refused: the message ending in [CODE]; others: the sentence a dry run says
        self.grant: Optional[str] = None
        self.card: Optional[dict] = None
        self.start: Optional[dict] = None
        self.card_ctx: Optional[dict] = None         # what make_card read (plain JSON), kept on the job so the card can be recomputed at decide time
        self.args_sha: str = ""
        self.job: str = ""
        self.run: str = ""
        self.dry: bool = False
        self.reasons: List[str] = []                # not_covered_because
        self.warnings: List[dict] = []
        self.__dict__.update(kw)


def _host_modes(host: dict) -> List[str]:
    allowed = host.get("modes_allowed")
    modes = [m for m in MODES if (not allowed or m in allowed)]
    if host.get("bypass_ok") is not True:
        modes = [m for m in modes if m != "bypassPermissions"]
    return modes


def evaluate(start: dict, ctx: dict) -> "Decision":
    """7.3: run the 19 checks of ENFORCEMENT_ORDER in order; the first failing check wins. `start` is the raw tool arguments
    (step 5 normalises them). `evaluate` writes nothing: the caller records counters, jobs and audit lines (so `dry_run` has no
    side effect). `ctx` is documented by the keys it reads (see Policy.context in the bridge)."""
    try:
        return _evaluate(start, ctx)
    except PolicyError as e:
        d = Decision("refused", code=e.code, text=e.message)
        d.dry = bool(isinstance(start, dict) and start.get("dry_run") is True)
        return d


def _evaluate(raw: dict, ctx: dict) -> "Decision":
    c, now = ctx["client"], ctx["now"]
    registry = ctx.get("registry") or {}
    if c.get("runs") != "ask":                                                                      # 1
        raise PolicyError("R_OFF")
    if ctx.get("paused") or ctx.get("app_paused"):                                                  # 2
        raise PolicyError("R_PAUSED")
    if (ctx.get("cooling_until") or 0) > now:                                                       # 3
        raise PolicyError("R_COOLING")
    limit = c.get("run_requests_per_hour", CLIENT_DEFAULTS["run_requests_per_hour"])
    if (ctx.get("attempts") or 0) >= limit:                                                         # 4
        raise PolicyError("R_RATE", "%d allowed an hour" % limit if limit else "the person allows none")
    s = normalise_start(raw, c, registry)                                                           # 5
    bad = [k for k, v in (("task", s["task"]), ("name", s["name"]), ("origin", s["origin"])) if find_secrets(v)]
    if bad:                                                                                         # 6
        kinds = sorted(set(k for key in bad for k in find_secrets(s[key])))
        raise PolicyError("R_SECRET", "the %s looks like it holds a %s" % (" and ".join(bad), ", ".join(kinds)))
    sha = args_sha(s)
    d_base = {"start": s, "args_sha": sha, "dry": s["dry_run"]}
    prior = ctx["idem_get"](s["key"]) if ctx.get("idem_get") else None                              # 7
    if prior:
        if prior.get("args_sha") != sha:
            raise PolicyError("R_KEY_REUSED")
        return Decision("replay", job=prior.get("job", ""), run=prior.get("run", ""), text="the same request as before", **d_base)
    taken = ctx["run_taken"](run_id_for(c.get("id", ""), s["key"])) if ctx.get("run_taken") else None      # 7: the record aged out, the run id did not
    if taken:
        if not taken.get("args_sha") or taken.get("args_sha") != sha:
            raise PolicyError("R_KEY_REUSED")
        return Decision("replay", job=taken.get("job", ""), run=taken.get("run", ""), text="the same request as before", **d_base)
    fold = ctx["idem_same"](sha) if ctx.get("idem_same") else None
    if fold:
        return Decision("replay", job=fold.get("job", ""), run=fold.get("run", ""), text="an identical request is already waiting", **d_base)
    hid = s["host"]                                                                                 # 8
    host = registry.get(hid)
    if hid not in (c.get("run_hosts") or []) or not host or host.get("enabled") is False:
        raise PolicyError("R_HOST", hid)
    folders = (c.get("run_folders") or {}).get(hid) or []
    if not folder_ok(s["folder"], host.get("write_roots") or [], folders):                          # 9
        raise PolicyError("R_FOLDER", s["folder"])
    m = s["model"]                                                                                  # 10
    if m and not MODEL_RE.match(m):
        raise PolicyError("R_MODEL", m)
    mode = s["mode"]                                                                                # 11
    if mode not in MODES:
        raise PolicyError("R_MODE", "%s is not a permission mode" % mode[:30])
    ceiling = c.get("run_mode_max", CLIENT_DEFAULTS["run_mode_max"])
    if power(mode) > power(ceiling):
        raise PolicyError("R_MODE", "your ceiling is %s" % ceiling)
    if mode not in _host_modes(host):
        raise PolicyError("R_MODE", "%s is not allowed on %s" % (mode, hid))
    hours = s["hours"]                                                                              # 12
    max_h = min(c.get("run_max_hours", CLIENT_DEFAULTS["run_max_hours"]), host.get("max_hours") or HARD["hours"], HARD["hours"])
    if hours < 1 or hours > max_h:
        raise PolicyError("R_HOURS", "you may ask for 1 to %d hours here" % max_h)
    cost = s["cost"]                                                                                # 13
    if cost < 1 or cost > c.get("run_max_cost_usd", CLIENT_DEFAULTS["run_max_cost_usd"]):
        raise PolicyError("R_COST", "your limit is $%d" % c.get("run_max_cost_usd", CLIENT_DEFAULTS["run_max_cost_usd"]))
    if s["gpu"]:                                                                                    # 14
        if c.get("run_gpu") != "ask" or host.get("gpu", "never") == "never":
            raise PolicyError("R_GPU")
    depth, parent, follow = 0, None, None                                                           # 15
    run_info = ctx.get("run_info") or (lambda rid: None)
    for k in ("parent_run", "follow_up_of"):
        rid = s[k]
        if not rid:
            continue
        info = run_info(rid)
        if not info:
            raise PolicyError("R_PARENT", "%s %s is not one of your runs" % (k, rid))
        if info.get("host") != hid:
            raise PolicyError("R_PARENT", "%s %s is on another host" % (k, rid))
        if k == "parent_run":
            if now - (info.get("created") or 0) > PARENT_MAX_AGE_S:
                raise PolicyError("R_PARENT", "%s %s is older than 7 days" % (k, rid))
            parent = info
        else:
            if not inside(s["folder"], [info.get("folder") or "/nonexistent-folder"]):
                raise PolicyError("R_PARENT", "the folder must be the earlier run's folder or inside it")
            if not info.get("session_id"):
                raise PolicyError("R_PARENT", "%s has no session to resume" % rid)
            if not info.get("terminal", True):
                raise PolicyError("R_PARENT", "%s is still going; use orbit_run_send to steer it" % rid)
            follow = info
    depth_limit = c.get("run_depth", CLIENT_DEFAULTS["run_depth"])                                  # 16
    if parent is not None:
        depth = (parent.get("depth") or 0) + 1
        if depth > depth_limit:
            raise PolicyError("R_DEPTH", "your depth limit is %d" % depth_limit)
        if (parent.get("children") or 0) >= c.get("run_max_children", CLIENT_DEFAULTS["run_max_children"]):
            raise PolicyError("R_CHILDREN", "%s already has its %d sub-runs" % (s["parent_run"], c.get("run_max_children", 0)))
        if (parent.get("tree") or 1) >= c.get("run_tree_max", CLIENT_DEFAULTS["run_tree_max"]):
            raise PolicyError("R_CHILDREN", "the tree is at its limit of %d runs" % c.get("run_tree_max", 0))
        left = parent.get("left_hours")
        if left is not None and hours > left:
            raise PolicyError("R_HOURS", "a sub-run cannot outlast its tree (%s h left)" % left)
        cl = parent.get("cost_left")
        if cl is not None and cost > cl:
            raise PolicyError("R_COST", "a sub-run's limit comes out of the parent's remaining $%s" % cl)
    kids = s["allow_children"]
    if kids:
        if c.get("run_spawn") != "on":
            raise PolicyError("R_CHILDREN", "you may not ask for sub-runs")
        if depth >= depth_limit:
            raise PolicyError("R_CHILDREN", "this run is at your depth limit, so it may have none")
        if kids > min(c.get("run_max_children", CLIENT_DEFAULTS["run_max_children"]), HARD["children"]):
            raise PolicyError("R_CHILDREN", "at most %d" % min(c.get("run_max_children", 0), HARD["children"]))
    counts = ctx["counts"](hid) if ctx.get("counts") else {"app": 0, "host": 0, "global": 0}        # 17
    app_lim = c.get("run_max_concurrent", CLIENT_DEFAULTS["run_max_concurrent"])
    if counts.get("app", 0) >= app_lim:
        raise PolicyError("R_CAP_APP", "%d are active or waiting; your limit is %d" % (counts.get("app", 0), app_lim))
    host_lim = min(host.get("limit") or HARD["per_host"], HARD["per_host"])
    if counts.get("host", 0) >= host_lim:
        raise PolicyError("R_CAP_HOST", "%s has %d of %d" % (hid, counts.get("host", 0), host_lim))
    glob_lim = min(ctx.get("global_limit") or HARD["global_concurrent"], HARD["global_concurrent"])
    if counts.get("global", 0) >= glob_lim:
        raise PolicyError("R_CAP_GLOBAL", "%d of %d" % (counts.get("global", 0), glob_lim))
    day = ctx.get("day") or {"starts": 0, "hours": 0}
    if day["starts"] >= c.get("run_max_per_day", CLIENT_DEFAULTS["run_max_per_day"]):
        raise PolicyError("R_CAP_DAY", "%d starts in 24 hours is your limit" % c.get("run_max_per_day", 0))
    if day["hours"] + hours > c.get("run_max_hours_per_day", CLIENT_DEFAULTS["run_max_hours_per_day"]):
        raise PolicyError("R_CAP_DAY", "%d hours a day is your limit (%d used)" % (c.get("run_max_hours_per_day", 0), day["hours"]))
    login = ctx["login"](hid) if ctx.get("login") else {"logged_in": None, "checked_at": 0}          # 18
    if login.get("logged_in") is False and now - (login.get("checked_at") or 0) < LOGIN_FRESH_S:
        raise PolicyError("R_LOGIN", "the person must run `claude auth login` on %s first" % (host.get("label") or hid))
    # 19 coverage
    req = cover_request(c, s, host, ctx.get("channel") or "local", bool(ctx.get("app_paused")))
    best, why = best_grant(ctx.get("grants") or [], req, now, c.get("grant_epoch", 0), ctx.get("grant_active") or (lambda gid: 0))
    d = Decision(**d_base)
    d.reasons = why
    d.warnings = card_warnings(s, host, ctx, depth)
    if best:
        d.kind, d.grant = "covered", best["id"]
        d.text = "would start at once under pre-approval %s" % best["id"]
    else:
        if ctx.get("open_cards", 0) >= min(c.get("run_waiting_max", CLIENT_DEFAULTS["run_waiting_max"]), HARD["run_waiting_max"]):
            raise PolicyError("R_CAP_CARDS", "%d are waiting" % ctx.get("open_cards", 0))
        d.kind = "card"
        d.text = "would wait for the person's yes" + (" because " + why[0] if why else " because no pre-approval covers it")
    if not s["dry_run"]:
        d.card_ctx = card_snapshot(ctx, host, hid, depth, counts, why, best["id"] if best else None)
        d.card = make_card(s, d.card_ctx)
    return d


def _login_in(ctx: dict, hid: str) -> dict:
    lg = ctx.get("login")
    if callable(lg):
        lg = lg(hid)
    return lg or {}


def card_snapshot(ctx: dict, host: dict, hid: str, depth: int, counts: dict, why: list, covered_by: Optional[str]) -> dict:
    """Everything `make_card` reads, as plain JSON, so the card can be recomputed byte for byte when the person decides (7.6)."""
    c = ctx["client"]
    return {"client": {"name": c.get("name", ""), "run_mode_max": c.get("run_mode_max", CLIENT_DEFAULTS["run_mode_max"]),
                       "run_max_concurrent": c.get("run_max_concurrent", CLIENT_DEFAULTS["run_max_concurrent"])},
            "host": dict(host), "login": dict(_login_in(ctx, hid)), "counts": dict(counts), "global_limit": ctx.get("global_limit") or HARD["global_concurrent"],
            "channel": ctx.get("channel") or "local", "depth": depth, "app_last_seen": ctx.get("app_last_seen"), "not_covered_because": list(why),
            "covered_by": covered_by, "quota_high": bool(ctx.get("quota_high")), "known_folders": ctx.get("known_folders"), "now": ctx["now"]}


def cover_request(c: dict, s: dict, host: dict, channel: str, app_paused: bool = False) -> dict:
    """What a grant is asked to cover: the normalised start `s` of app `c` on `host`, arriving over `channel` (`local` or `relay`)."""
    return {"client": c["id"], "host": s["host"], "folder": s["folder"], "mode": s["mode"], "hours": s["hours"], "cost": s["cost"],
            "children": s["allow_children"], "gpu": s["gpu"], "channel": channel, "host_grant_ok": host.get("grant_ok") is not False,
            "host_confirm_every_run": bool(host.get("confirm_every_run")), "app_paused": app_paused, "app_runs": c.get("runs")}


def covers(grant: dict, req: dict, now: float, app_epoch: int, active_under_grant: int) -> Tuple[bool, str]:
    """7.4: (True, "") or (False, why) naming the first failing dimension. `req`: client, host, folder, mode, hours, cost, children,
    gpu, channel (and, when known, host_grant_ok, host_confirm_every_run, app_paused, app_runs)."""
    for ok, why in _cover_checks(grant, req, now, app_epoch, active_under_grant):
        if not ok:
            return False, why
    return True, ""


def _cover_checks(g: dict, req: dict, now: float, app_epoch: int, active: int) -> List[Tuple[bool, str]]:
    return [
        (g.get("client") == req["client"], "it belongs to another app"),
        (g.get("epoch") == app_epoch, "the app's token was replaced"),
        (not g.get("revoked"), "it was revoked"),
        (now < g.get("expires", 0), "it has expired"),
        (g.get("host") == req["host"], "it is for another host"),
        (inside(req["folder"], g.get("folders") or []), "the folder is outside the pre-approval"),
        (req["mode"] in (g.get("modes") or []) or req["mode"] == "plan", "mode %s is not listed" % req["mode"]),
        (req["hours"] <= g.get("max_hours", 0), "more hours than allowed per run"),
        (req["cost"] <= g.get("max_cost_usd", 0), "more cost than allowed per run"),
        (g.get("runs_used", 0) < g.get("max_runs", 0), "all its runs are used"),
        (g.get("hours_used", 0) + req["hours"] <= g.get("max_total_hours", 0), "its hour budget is used"),
        (active < g.get("max_concurrent", 0), "its concurrent runs are busy"),
        (req.get("children", 0) <= g.get("allow_children", 0), "sub-runs are not covered"),
        (not req.get("gpu"), "GPU is never covered"),
        (req.get("host_grant_ok", True), "this host needs the person's yes for every run"),
        (not req.get("host_confirm_every_run"), "this host asks the person about every run"),
        (req.get("channel") in (g.get("channels") or []), "it is for another channel"),
        (not req.get("app_paused"), "the app is paused"),
        (req.get("app_runs", "ask") == "ask", "unattended runs are off for this app"),
    ]


def best_grant(grants: list, req: dict, now: float, app_epoch: int, active_fn: Callable) -> Tuple[Optional[dict], List[str]]:
    """The grant that covers `req` (earliest expiry first), or (None, reasons) naming why the nearest one does not."""
    mine = [g for g in grants if g.get("client") == req["client"]]
    covering, near = [], None
    for g in mine:
        checks = _cover_checks(g, req, now, app_epoch, active_fn(g["id"]))
        passed = 0
        for ok, _why in checks:
            if not ok:
                break
            passed += 1
        if passed == len(checks):
            covering.append(g)
        elif near is None or passed > near[0]:
            near = (passed, g, checks[passed][1])
    if covering:
        covering.sort(key=lambda g: (g.get("expires", 0), g["id"]))
        return covering[0], []
    if near is None:
        return None, []
    return None, ["%s (pre-approval %s)" % (near[2], near[1]["id"])]


def card_warnings(s: dict, host: dict, ctx: dict, depth: int = 0) -> List[dict]:
    """Generated warnings (never agent text). Codes of CARD_WARNING_CODES."""
    out: List[dict] = []

    def w(code, level, text):
        out.append({"code": code, "level": level, "text": text})

    mode = s["mode"]
    if mode == "bypassPermissions":
        w("bypass", "danger", "This run can change or delete anything this account can on the host, with nobody watching.")
    elif mode == "auto":
        w("auto_mode", "warn", "Auto mode lets a classifier decide permission prompts; it needs a working Claude login on the host.")
    if host.get("shared_account"):
        w("shared_account", "warn", "This host uses a shared account; the run acts as that account.")
    login = _login_in(ctx, s["host"])
    if login.get("logged_in") is False:
        w("login_missing", "danger", "Claude is not signed in on this host; the run cannot start until someone signs in.")
    elif login.get("logged_in") is None or ctx["now"] - (login.get("checked_at") or 0) > LOGIN_FRESH_S:
        w("login_unknown", "info", "Whether Claude is signed in on this host has not been checked lately.")
    if s["hours"] > 24:
        w("long_run", "warn", "This run may go on for %d hours." % s["hours"])
    if s["allow_children"]:
        w("children", "warn", "It may start up to %d sub-runs of its own on the host." % s["allow_children"])
    if s["gpu"]:
        w("gpu", "warn", "It asks to use a GPU (%s)." % ("only you can allow this, per run" if host.get("gpu") == "ask_person" else "the host allows it"))
    if ctx.get("channel") == "relay":
        w("via_relay", "info", "This request came through the Orbit service, not from this Mac.")
    hidden = visible_text(s["task"])[1] + visible_text(s["name"])[1] + visible_text(s["origin"])[1]
    if hidden:
        w("hidden_chars", "warn", "The brief has %d hidden or control characters; they are shown in the text below." % hidden)
    if ctx.get("quota_high"):
        w("quota_high", "warn", "The server's Claude usage is already high.")
    if ctx.get("known_folders") is not None and s["folder"] not in ctx["known_folders"]:
        w("new_folder", "info", "This app has not worked in this folder before.")
    if s["follow_up_of"]:
        w("continue", "info", "It resumes the last session of an earlier run, %s." % s["follow_up_of"])
    return out


def make_card(start: dict, ctx: dict) -> dict:
    """7.4: the approval card (generated text only; host label and ids from Orbit's config, never from the agent)."""
    host = ctx.get("host") or (ctx.get("registry") or {}).get(start["host"]) or {}
    c = ctx["client"]
    login = _login_in(ctx, start["host"])
    li = login.get("logged_in")
    counts = ctx.get("counts") or {}
    if callable(counts):
        counts = counts(start["host"])
    task = start["task"].strip()
    shown, hidden = visible_text(task)
    lines = shown.split("\n")
    head = "\n".join(lines[:12])
    truncated = len(lines) > 12 or len(head) > 1500
    head = head[:1500]
    modes = _host_modes(host)
    if start["mode"] == "bypassPermissions" and "bypassPermissions" not in modes and host.get("bypass_ok") is True:
        modes.append("bypassPermissions")
    card = {
        "kind": "run_start", "app": c.get("name", ""), "app_last_seen": ctx.get("app_last_seen"), "via": ctx.get("channel") or "local",
        "origin": visible_text(start["origin"])[0], "origin_note": "agent-claimed",
        "name": visible_text(start["name"])[0],
        "host": {"id": start["host"], "label": host.get("label") or start["host"], "kind": host.get("kind") or "", "shared_account": bool(host.get("shared_account")),
                 "login": "yes" if li is True else "no" if li is False else "unknown", "login_checked": login.get("checked_at") or 0},
        "folder": start["folder"], "write_roots": list(host.get("write_roots") or []),
        "model": start["model"], "model_note": "Claude, on the server's own login",
        "hours": start["hours"], "ends_after": "%d h from the moment it starts" % start["hours"], "mac_off_ok": host.get("kind") != "local",
        "mode": {"requested": start["mode"], "chosen": start["mode"], "ceiling": c.get("run_mode_max", CLIENT_DEFAULTS["run_mode_max"]),
                 "choices": modes, "bypass_possible": host.get("bypass_ok") is True and (not host.get("modes_allowed") or "bypassPermissions" in host["modes_allowed"])},
        "prompts": {"kind": "never_ask", "minutes": 0},
        "budget": {"max_cost_usd": start["cost"], "children": start["allow_children"], "depth": ctx.get("depth", 0), "gpu": start["gpu"],
                   "gpu_needs_tick": bool(start["gpu"] and host.get("gpu") == "ask_person")},
        "load": {"app_active": counts.get("app", 0), "app_limit": c.get("run_max_concurrent", 0), "host_active": counts.get("host", 0),
                 "host_limit": host.get("limit") or 0, "global_active": counts.get("global", 0), "global_limit": ctx.get("global_limit") or HARD["global_concurrent"]},
        "task": {"head": head, "chars": len(task), "sha12": sha12(task), "hidden_chars": hidden, "truncated": bool(truncated)},
        "delivery": {"thread": start["thread"] or None, "notify": start["notify"]},
        "lineage": {"parent_run": start["parent_run"] or None, "follow_up_of": start["follow_up_of"] or None, "depth": ctx.get("depth", 0)},
        "warnings": card_warnings(start, host, ctx, ctx.get("depth", 0)),
        "covered_by": ctx.get("covered_by"), "not_covered_because": list(ctx.get("not_covered_because") or []),
    }
    card["card_hash"] = card_hash(card)
    return card


def make_extend_card(client: dict, run: dict, hours: int, reason: str, ctx: dict) -> dict:
    """The card of an extension request (`run_extend`): the run, old end to new end, the reason (agent-claimed), cost so far, the mode in force."""
    card = {
        "kind": "run_extend", "app": client.get("name", ""), "via": ctx.get("channel") or "local", "run": run["id"], "name": visible_text(run.get("name") or "")[0],
        "host": {"id": run.get("host") or "", "label": run.get("host_label") or run.get("host") or ""},
        "hours_add": hours, "old_end": run.get("ends_at"), "new_end": (run.get("ends_at") or 0) + hours * 3600 if run.get("ends_at") else None,
        "total_hours_after": run.get("hours_total", 0) + hours, "extensions_used": run.get("extends", 0),
        "reason": visible_text(reason or "")[0], "reason_note": "agent-claimed", "cost_so_far": run.get("cost_usd"), "cost_note": "estimated at list price",
        "mode_in_force": run.get("mode") or "", "warnings": list(ctx.get("warnings") or []),
        "covered_by": ctx.get("covered_by"), "not_covered_because": list(ctx.get("not_covered_because") or []),
    }
    card["card_hash"] = card_hash(card)
    return card


def make_note_card(client: dict, run: dict, text: str, ctx: dict) -> dict:
    """The small card for the first note into a run in auto or bypass mode (7.6)."""
    shown, hidden = visible_text(text.strip())
    card = {
        "kind": "run_note", "app": client.get("name", ""), "via": ctx.get("channel") or "local", "run": run["id"], "name": visible_text(run.get("name") or "")[0],
        "host": {"id": run.get("host") or "", "label": run.get("host_label") or run.get("host") or ""}, "mode_in_force": run.get("mode") or "",
        "note": {"head": shown[:1500], "chars": len(text.strip()), "sha12": sha12(text), "hidden_chars": hidden, "truncated": len(shown) > 1500},
        "warnings": [{"code": "bypass" if run.get("mode") == "bypassPermissions" else "auto_mode", "level": "danger" if run.get("mode") == "bypassPermissions" else "warn",
                      "text": "A note is the one way an app can change what an approved run in this mode does."}],
    }
    card["card_hash"] = card_hash(card)
    return card


def card_hash(card: dict) -> str:
    """sha256 hex of the canonical JSON of the card minus its `card_hash` key."""
    return hashlib.sha256(canon_json({k: v for k, v in card.items() if k != "card_hash"}).encode()).hexdigest()


def agent_state(rec: dict, overlay_offline: bool = False) -> str:
    """7.5: the agent-facing state of a ledger record (AGENT_STATES). `rec` has `state` (the ledger state) and optionally
    `attention` (a list of strings or {"kind": ...} entries) or `needs_you` (a non-empty list)."""
    st = rec.get("state") or ""
    terminal = st in LEDGER_TERMINAL
    if overlay_offline and not terminal:
        return "unreachable"
    if not terminal:
        att = rec.get("attention") or []
        kinds = {(a.get("kind") if isinstance(a, dict) else str(a)) for a in att}
        if st in AGENT_STATES["needs_you"] or kinds & {"question", "blocked"} or rec.get("needs_you"):
            return "needs_you"
    for name, states in AGENT_STATES.items():
        if st in states:
            return name
    return "running"


# ---- persistence ----------------------------------------------------------------------------------------------------------------------

def _write_private(path: str, data: bytes) -> None:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp = path + ".tmp.%d" % os.getpid()
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "wb") as f:
        f.write(data)
        f.flush()
        try:
            os.fsync(f.fileno())
        except OSError:
            pass
    os.replace(tmp, path)
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass


class _State:
    """One JSON file with a lock: the state of grants, idempotency, rates and per-run metadata (POLICY_FILE)."""

    def __init__(self, path: str):
        self.path = path
        self.lock = threading.RLock()
        self.data: dict = {}
        self.load()

    def load(self) -> None:
        d: dict = {}
        try:
            with open(self.path, encoding="utf-8") as f:
                d = json.load(f)
        except (OSError, ValueError):
            d = {}
        if not isinstance(d, dict):
            d = {}
        d.setdefault("v", 1)
        for k, v in (("global", dict(GLOBAL_DEFAULTS)), ("grants", {}), ("idem", {}), ("apps", {}), ("runs", {}), ("seen", {}), ("cards", {}),
                     ("notes_ok", {}), ("sends", {}), ("pointers", {})):
            if not isinstance(d.get(k), dict):
                d[k] = v
        for k, v in GLOBAL_DEFAULTS.items():
            d["global"].setdefault(k, v)
        self.data = d

    def save(self) -> None:
        with self.lock:
            _write_private(self.path, json.dumps(self.data, indent=1, sort_keys=True).encode())


class Grants:
    """Pre-approvals in POLICY_FILE: create, revoke, covers, reserve, refund; atomic writes, mode 0600."""

    def __init__(self, path: str = "", now: Callable = time.time, state: Optional[_State] = None):
        self.path = path or POLICY_FILE
        self.now = now
        self.state = state or _State(self.path)

    @property
    def lock(self):
        return self.state.lock

    def _all(self) -> dict:
        return self.state.data["grants"]

    def get(self, gid: str) -> Optional[dict]:
        g = self._all().get(gid)
        return dict(g) if g else None

    def list(self, client: Optional[str] = None, live_only: bool = False, epoch: Optional[int] = None) -> List[dict]:
        now = self.now()
        out = []
        for g in self._all().values():
            if client and g.get("client") != client:
                continue
            if live_only and (g.get("revoked") or now >= g.get("expires", 0) or (epoch is not None and g.get("epoch") != epoch)):
                continue
            out.append(dict(g))
        out.sort(key=lambda g: (-g.get("created", 0), g["id"]))
        return out

    def create(self, client: str, epoch: int, host: str, folders: list, modes: list, max_hours: int, max_cost_usd: int, max_runs: int = 3,
               max_total_hours: Optional[int] = None, max_concurrent: int = 1, allow_children: int = 0, channels: Optional[list] = None,
               lifetime_h: float = HARD["grant_default_h"], note: str = "", created_via: str = "settings", allow_bypass: bool = False) -> dict:
        """A grant is made only by the person (a card's checkbox or the Settings editor). Never GPU; bypass only with `allow_bypass`
        (the Settings editor, after its typed host-id confirmation)."""
        if not isinstance(host, str) or not HOST_RE.match(host):
            raise PolicyError("R_BAD_ARGS", "a pre-approval names one host")
        if not isinstance(folders, list) or not folders or len(folders) > HARD["folders_per_host"] or not all(_good_folder(f) for f in folders):
            raise PolicyError("R_BAD_ARGS", "a pre-approval needs one to %d project folders (not /, not a system folder)" % HARD["folders_per_host"])
        folders = [canon_folder(f) for f in folders]
        if not isinstance(modes, list) or not modes or not all(m in MODES for m in modes):
            raise PolicyError("R_BAD_ARGS", "modes is a list of permission modes")
        if "bypassPermissions" in modes and not allow_bypass:
            raise PolicyError("R_BAD_ARGS", "a pre-approval cannot cover bypass unless the person makes it in Settings")
        for k, v, hi in (("max_hours", max_hours, HARD["hours"]), ("max_cost_usd", max_cost_usd, HARD["cost"]), ("max_runs", max_runs, 100),
                         ("max_concurrent", max_concurrent, HARD["run_max_concurrent"])):
            if not _is_int(v) or not 1 <= v <= hi:
                raise PolicyError("R_BAD_ARGS", "%s is a whole number from 1 to %d" % (k, hi))
        if not _is_int(allow_children) or not 0 <= allow_children <= HARD["children"]:
            raise PolicyError("R_BAD_ARGS", "allow_children is from 0 to %d" % HARD["children"])
        if max_total_hours is None:
            max_total_hours = max_hours * max_runs
        if not _is_int(max_total_hours) or not 1 <= max_total_hours <= HARD["hours"] * 100:
            raise PolicyError("R_BAD_ARGS", "max_total_hours is a whole number")
        chans = list(channels) if channels else list(GRANT_CHANNELS)
        if not all(ch in GRANT_CHANNELS for ch in chans):
            raise PolicyError("R_BAD_ARGS", "channels are local and relay")
        try:
            life = float(lifetime_h)
        except (TypeError, ValueError):
            raise PolicyError("R_BAD_ARGS", "lifetime_h is a number of hours")
        if not 0 < life <= HARD["grant_days"] * 24:
            raise PolicyError("R_BAD_ARGS", "a pre-approval lasts from 1 hour to %d days" % HARD["grant_days"])
        now = self.now()
        with self.lock:
            gid = GRANT_ID_PREFIX + secrets.token_hex(4)
            while gid in self._all():
                gid = GRANT_ID_PREFIX + secrets.token_hex(4)
            g = {"id": gid, "client": client, "epoch": epoch, "created": now, "created_via": created_via, "note": " ".join(str(note or "").split())[:120],
                 "expires": now + life * 3600, "revoked": None, "host": host, "folders": folders, "modes": list(dict.fromkeys(modes)),
                 "max_hours": max_hours, "max_cost_usd": max_cost_usd, "max_runs": max_runs, "runs_used": 0, "max_total_hours": max_total_hours,
                 "hours_used": 0, "max_concurrent": max_concurrent, "allow_children": allow_children, "channels": chans}
            self._all()[gid] = g
            self.state.save()
            return dict(g)

    def revoke(self, gid: str, by: str = "ui") -> bool:
        with self.lock:
            g = self._all().get(gid)
            if not g or g.get("revoked"):
                return False
            g["revoked"] = {"at": self.now(), "by": by}
            self.state.save()
            return True

    def revoke_client(self, client: str, by: str = "ui") -> List[str]:
        out = []
        with self.lock:
            for gid, g in self._all().items():
                if g.get("client") == client and not g.get("revoked"):
                    g["revoked"] = {"at": self.now(), "by": by}
                    out.append(gid)
            if out:
                self.state.save()
        return out

    def best(self, req: dict, app_epoch: int, active_fn: Callable) -> Tuple[Optional[dict], List[str]]:
        return best_grant(self.list(req["client"]), req, self.now(), app_epoch, active_fn)

    def reserve(self, gid: str, req: dict, app_epoch: int, active: int) -> bool:
        """Atomic: check that the grant still covers `req` and, if so, count the run and its hours and write the file BEFORE the caller
        starts anything. False when it no longer covers (another start took the last slot)."""
        with self.lock:
            g = self._all().get(gid)
            if not g:
                return False
            ok, _why = covers(g, req, self.now(), app_epoch, active)
            if not ok:
                return False
            g["runs_used"] += 1
            g["hours_used"] += req["hours"]
            self.state.save()
            return True

    def refund(self, gid: str, hours: int) -> bool:
        """Give back one run and its hours (the backend never launched it). The caller guarantees it asks once per reservation."""
        with self.lock:
            g = self._all().get(gid)
            if not g or g["runs_used"] < 1:
                return False
            g["runs_used"] -= 1
            g["hours_used"] = max(0, g["hours_used"] - hours)
            self.state.save()
            return True

    def unreserve_hours(self, gid: str, hours: int) -> None:
        with self.lock:
            g = self._all().get(gid)
            if g:
                g["hours_used"] = max(0, g["hours_used"] - hours)
                self.state.save()

    def reserve_hours(self, gid: str, hours: int, new_total: int, epoch: int) -> bool:
        """An extension under a grant: the run's new total must stay within `max_hours` and the grant's hour budget within `max_total_hours`."""
        with self.lock:
            g = self._all().get(gid)
            now = self.now()
            if (not g or g.get("revoked") or now >= g.get("expires", 0) or g.get("epoch") != epoch or new_total > g["max_hours"]
                    or g["hours_used"] + hours > g["max_total_hours"]):
                return False
            g["hours_used"] += hours
            self.state.save()
            return True

    def sweep(self) -> List[str]:
        """Grants that expired since the last sweep (once each), so the audit says `grant_expired` once."""
        now, out = self.now(), []
        with self.lock:
            for gid, g in self._all().items():
                if not g.get("revoked") and now >= g.get("expires", 0) and not g.get("expiry_noted"):
                    g["expiry_noted"] = now
                    out.append(gid)
            if out:
                self.state.save()
        return out


class Idem:
    """Idempotency keys `"<client>:<key>"` -> {args_sha, job, run, created}, kept 7 days (2000 entries). Sends and extensions use
    `"<client>|send|<key>"` and `"<client>|extend|<key>"`: the `|` is outside the key alphabet, so the namespaces cannot collide."""

    def __init__(self, now: Callable = time.time, state: Optional[_State] = None, path: str = ""):
        self.now = now
        self.state = state or _State(path or POLICY_FILE)

    @staticmethod
    def make_key(client: str, key: str, ns: str = "") -> str:
        return "%s:%s" % (client, key) if not ns else "%s|%s|%s" % (client, ns, key)

    def _prune(self) -> None:
        d, cutoff = self.state.data["idem"], self.now() - HARD["idem_days"] * 86400
        for k in [k for k, v in d.items() if v.get("created", 0) < cutoff]:
            del d[k]
        if len(d) > HARD["idem_entries"]:
            for k, _v in sorted(d.items(), key=lambda kv: kv[1].get("created", 0))[:len(d) - HARD["idem_entries"]]:
                del d[k]

    def get(self, client: str, key: str, ns: str = "") -> Optional[dict]:
        with self.state.lock:
            e = self.state.data["idem"].get(self.make_key(client, key, ns))
            if e and e.get("created", 0) >= self.now() - HARD["idem_days"] * 86400:
                return dict(e)
            return None

    def put(self, client: str, key: str, sha: str, job: str = "", run: str = "", ns: str = "") -> dict:
        with self.state.lock:
            e = {"args_sha": sha, "job": job, "run": run, "created": self.now(), "client": client}
            self.state.data["idem"][self.make_key(client, key, ns)] = e
            self._prune()
            self.state.save()
            return dict(e)

    def update(self, client: str, key: str, ns: str = "", **kw) -> None:
        with self.state.lock:
            e = self.state.data["idem"].get(self.make_key(client, key, ns))
            if e:
                e.update(kw)
                self.state.save()

    def delete(self, client: str, key: str, ns: str = "") -> None:
        with self.state.lock:
            if self.state.data["idem"].pop(self.make_key(client, key, ns), None) is not None:
                self.state.save()

    def same(self, client: str, sha: str, job_state: Callable, within_s: float = RATES["same_request_fold_s"]) -> Optional[dict]:
        """An identical request (any key) of this app within 15 minutes whose job is still waiting or was denied: fold into it."""
        now, best = self.now(), None
        with self.state.lock:
            for k, e in self.state.data["idem"].items():
                if e.get("client") != client or e.get("args_sha") != sha or "|" in k or now - e.get("created", 0) > within_s or not e.get("job"):
                    continue
                if job_state(e["job"]) in ("waiting", "denied") and (best is None or e["created"] > best["created"]):
                    best = e
        return dict(best) if best else None

    def count(self) -> int:
        return len(self.state.data["idem"])


class Events:
    """Per-app events in EVENTS_FILE: ring of 500, `seq` increasing per app."""

    def __init__(self, path: str = "", now: Callable = time.time):
        self.path = path or EVENTS_FILE
        self.now = now
        self.lock = threading.RLock()
        self.data: dict = {"v": 1, "apps": {}}
        try:
            with open(self.path, encoding="utf-8") as f:
                d = json.load(f)
            if isinstance(d, dict) and isinstance(d.get("apps"), dict):
                self.data = d
        except (OSError, ValueError):
            pass

    def _app(self, client: str) -> dict:
        return self.data["apps"].setdefault(client, {"seq": 0, "events": []})

    def add(self, client: str, run: str, kind: str, state: str = "", text: str = "") -> dict:
        if kind not in EVENT_KINDS:
            raise ValueError("unknown event kind %s" % kind)
        with self.lock:
            a = self._app(client)
            a["seq"] += 1
            ev = {"seq": a["seq"], "t": self.now(), "run": run, "kind": kind, "state": state, "text": " ".join(str(text).split())[:EVENT_TEXT_MAX]}
            a["events"].append(ev)
            del a["events"][:-HARD["events_ring"]]
            _write_private(self.path, json.dumps(self.data).encode())
            return dict(ev)

    def latest(self, client: str) -> int:
        with self.lock:
            return int(self._app(client)["seq"])

    def since(self, client: str, since="", runs: Optional[list] = None, limit: int = 200) -> Tuple[List[dict], str]:
        """Events of `client` with seq > since (a decimal string or number; anything unreadable means "from the start of the ring").
        -> (events, cursor): the cursor is the highest seq in the ring (or in the answer when `limit` cut it)."""
        try:
            n = int(str(since).strip()) if str(since).strip() else 0
        except ValueError:
            n = 0
        with self.lock:
            a = self._app(client)
            evs = [dict(e) for e in a["events"] if e["seq"] > n and (not runs or e["run"] in runs)][:limit]
            return evs, str(evs[-1]["seq"] if evs else n)


_AUDIT_KEYS = ("app", "client", "run", "job", "grant", "via", "host", "folder", "mode", "hours", "cost", "task_sha12", "task_head", "detail")
_DENY_DETAIL_KEYS = ("token", "secret", "password", "task", "text", "report", "note", "body", "authorization")


def _scrub(v, depth: int = 0):
    if isinstance(v, str):
        return redact(" ".join(v.split()))[:160]
    if isinstance(v, (int, float, bool)) or v is None:
        return v
    if depth > 2:
        return None
    if isinstance(v, dict):
        return {str(k)[:40]: _scrub(x, depth + 1) for k, x in list(v.items())[:20] if not any(w in str(k).lower() for w in _DENY_DETAIL_KEYS)}
    if isinstance(v, (list, tuple)):
        return [_scrub(x, depth + 1) for x in list(v)[:20]]
    return str(v)[:80]


class Audit:
    """AUDIT_FILE: append, tail, verify, rotate; hash chained, 0600. Never holds a token, a full task or report text: `task_head` is
    cut to 160 characters and secret-scrubbed, `detail` values are scrubbed and keys that look like text or secrets are dropped."""

    def __init__(self, path: str = "", now: Callable = time.time):
        self.path = path or AUDIT_FILE
        self.now = now
        self.lock = threading.RLock()
        self.rotate_bytes = AUDIT_ROTATE_BYTES
        self._seq: Optional[int] = None
        self._prev: Optional[str] = None
        self._head_stale = False

    @staticmethod
    def _hash(line: str) -> str:
        return hashlib.sha256(line.encode("utf-8")).hexdigest()[:16]

    def _files(self) -> List[str]:
        return [self.path + ".%d" % i for i in range(AUDIT_KEEP, 0, -1)] + [self.path]          # oldest first

    @staticmethod
    def _read_lines(path: str) -> List[str]:
        try:
            with open(path, encoding="utf-8") as f:
                return [ln.rstrip("\n") for ln in f if ln.strip()]
        except OSError:
            return []

    def _init(self) -> None:
        if self._seq is not None:
            return
        self._seq, self._prev = 0, ""
        for p in reversed(self._files()):
            lines = self._read_lines(p)
            if lines:
                try:
                    self._seq = int(json.loads(lines[-1]).get("seq", 0))
                except (ValueError, AttributeError):
                    self._seq = len(lines)
                self._prev = self._hash(lines[-1])
                return

    @property
    def anchor_path(self) -> str:
        return os.path.join(os.path.dirname(self.path), "anchor_" + os.path.basename(self.path) + ".json")

    def _read_anchor(self) -> Optional[dict]:
        try:
            with open(self.anchor_path, encoding="utf-8") as f:
                d = json.load(f)
            return d if isinstance(d, dict) and isinstance(d.get("tail"), dict) and isinstance(d.get("head"), dict) else None
        except (OSError, ValueError):
            return None

    def _first_retained(self) -> Optional[dict]:
        """seq and prev of the oldest line still on disk."""
        for p in self._files():
            for ln in self._read_lines(p)[:1]:
                try:
                    o = json.loads(ln)
                    return {"seq": o.get("seq"), "prev": o.get("prev", "")}
                except ValueError:
                    return None
        return None

    def _save_anchor(self, tail: dict, refresh_head: bool) -> None:
        """The ends of the chain, kept beside it: what the newest line was, and where the oldest retained line began. A line edited or cut off at either
        end no longer matches. (Still not tamper-proof against someone who rewrites the anchor too.)"""
        a = self._read_anchor()
        head = a["head"] if a and not refresh_head else self._first_retained()
        if head is None:
            return
        try:
            _write_private(self.anchor_path, json.dumps({"v": 1, "head": head, "tail": tail}, sort_keys=True).encode())
        except OSError:
            pass

    def _rotate(self) -> None:
        self._head_stale = True
        for i in range(AUDIT_KEEP, 0, -1):
            src = self.path if i == 1 else self.path + ".%d" % (i - 1)
            dst = self.path + ".%d" % i
            if os.path.exists(src):
                if i == AUDIT_KEEP and os.path.exists(dst):
                    os.remove(dst)
                os.replace(src, dst)

    def append(self, ev: str, **fields) -> dict:
        if ev not in AUDIT_EVENTS:
            raise ValueError("unknown audit event %s" % ev)
        with self.lock:
            self._init()
            line_obj = {"seq": self._seq + 1, "t": round(self.now(), 3), "ev": ev}
            for k in _AUDIT_KEYS:
                v = fields.get(k)
                if v is None:
                    continue
                if k == "task_head":
                    v = redact(" ".join(str(v).split()))[:160]
                elif k == "detail":
                    v = _scrub(v)
                elif isinstance(v, str):
                    v = v[:300]
                line_obj[k] = v
            line_obj.setdefault("detail", {})
            line_obj["prev"] = self._prev or ""
            line = json.dumps(line_obj, sort_keys=True, separators=(",", ":"))
            try:
                if os.path.getsize(self.path) >= self.rotate_bytes:
                    self._rotate()
            except OSError:
                pass
            os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
            fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
            with os.fdopen(fd, "a", encoding="utf-8") as f:
                f.write(line + "\n")
            try:
                os.chmod(self.path, 0o600)
            except OSError:
                pass
            self._seq += 1
            self._prev = self._hash(line)
            self._save_anchor({"seq": self._seq, "hash": self._prev}, refresh_head=self._head_stale or self._read_anchor() is None)
            self._head_stale = False
            return line_obj

    def tail(self, limit: int = 200, client: Optional[str] = None, run: Optional[str] = None) -> List[dict]:
        """Newest first."""
        out: List[dict] = []
        with self.lock:
            for p in reversed(self._files()):
                for ln in reversed(self._read_lines(p)):
                    try:
                        o = json.loads(ln)
                    except ValueError:
                        continue
                    if (client and o.get("client") != client) or (run and o.get("run") != run):
                        continue
                    out.append(o)
                    if len(out) >= limit:
                        return out
        return out

    def verify(self) -> dict:
        """{"ok": bool, "broken_at": seq or None, "lines": n}: a deleted or edited line breaks the chain, and the anchor beside it catches an edited
        newest line and lines cut off either end (not tamper-proof against someone with write access to the files who also rewrites the anchor)."""
        prev, n, first, last, last_prev = None, 0, None, None, None
        with self.lock:
            for p in self._files():
                for ln in self._read_lines(p):
                    n += 1
                    try:
                        o = json.loads(ln)
                    except ValueError:
                        return {"ok": False, "broken_at": None, "lines": n}
                    if prev is not None and o.get("prev") != prev:
                        return {"ok": False, "broken_at": o.get("seq"), "lines": n}
                    if first is None:
                        first = {"seq": o.get("seq"), "prev": o.get("prev", "")}
                    last, last_prev = {"seq": o.get("seq"), "hash": self._hash(ln)}, o.get("prev", "")
                    prev = last["hash"]
            a = self._read_anchor()
            if a is not None:                                    # no anchor: an install from before it (the next append writes one)
                t, h = a["tail"], a["head"]
                if last is None:
                    return {"ok": False, "broken_at": t.get("seq"), "lines": 0}
                if first != h:
                    return {"ok": False, "broken_at": first["seq"], "lines": n}
                one_ahead = last["seq"] == (t.get("seq") or 0) + 1 and last_prev == t.get("hash")      # a crash between the line and the anchor
                if last != t and not one_ahead:
                    return {"ok": False, "broken_at": last["seq"], "lines": n}
        return {"ok": True, "broken_at": None, "lines": n}


class Policy:
    """The persistent object holding grants, audit, idempotency, events, seen markers, rates, cooling and per-run metadata; `api`
    implements OPS. `Policy(dir)` keeps its three files in `dir`; without `dir` the module variables name them."""

    def __init__(self, dir: str = "", now: Callable = time.time):
        self.dir = dir
        self.now = now
        if dir:
            os.makedirs(dir, exist_ok=True)
            pol, aud, evs = (os.path.join(dir, n) for n in ("run_policy.json", "run_audit.jsonl", "run_events.json"))
        else:
            pol, aud, evs = POLICY_FILE, AUDIT_FILE, EVENTS_FILE
        self.state = _State(pol)
        self.lock = self.state.lock
        self.grants = Grants(pol, now, self.state)
        self.idem = Idem(now, self.state)
        self.events = Events(evs, now)
        self.audit = Audit(aud, now)
        self._waits: Dict[str, int] = {}
        self._wlock = threading.Lock()

    # ---- the apps' own state ------------------------------------------------------------------------------------------------
    def _app(self, client: str) -> dict:
        a = self.state.data["apps"].setdefault(client, {})
        for k, v in (("paused", False), ("paused_why", ""), ("cooling_until", 0), ("denials", []), ("refusals", []), ("attempts", []),
                     ("starts", []), ("reads", []), ("notifies", [])):
            a.setdefault(k, v if not isinstance(v, list) else [])
        return a

    @staticmethod
    def _recent(lst: list, now: float, window: float, key=None) -> list:
        return [x for x in lst if (key(x) if key else x) > now - window]

    def global_get(self) -> dict:
        with self.lock:
            return dict(self.state.data["global"])

    def global_set(self, **kw) -> dict:
        with self.lock:
            g = self.state.data["global"]
            if "approval_wait_s" in kw:
                v = kw["approval_wait_s"]
                if not _is_int(v) or not 60 <= v <= HARD["approval_wait_s"]:
                    raise PolicyError("R_BAD_ARGS", "approval_wait_s is from 60 to %d" % HARD["approval_wait_s"])
                g["approval_wait_s"] = v
            if "paused" in kw:
                g["paused"] = bool(kw["paused"])
            self.state.save()
            return dict(g)

    def approval_wait_s(self) -> int:
        return int(self.global_get().get("approval_wait_s") or GLOBAL_DEFAULTS["approval_wait_s"])

    def mirror_paused(self) -> bool:
        return bool(self.global_get().get("paused"))

    def set_mirror_paused(self, on: bool) -> bool:
        """Mirror of the kill switch (the truth is Runs.kill_switch). Returns True when this changed the mirror."""
        with self.lock:
            if bool(self.state.data["global"].get("paused")) == bool(on):
                return False
            self.state.data["global"]["paused"] = bool(on)
            self.state.save()
            return True

    def app_paused(self, client: str) -> bool:
        with self.lock:
            return bool(self._app(client)["paused"])

    def pause_app(self, client: str, why: str = "") -> bool:
        with self.lock:
            a = self._app(client)
            if a["paused"]:
                return False
            a["paused"], a["paused_why"] = True, why[:80]
            self.state.save()
            return True

    def resume_app(self, client: str) -> bool:
        with self.lock:
            a = self._app(client)
            was = a["paused"] or a["cooling_until"] > self.now()
            a["paused"], a["paused_why"], a["cooling_until"], a["denials"], a["refusals"] = False, "", 0, [], []
            self.state.save()
            return bool(was)

    def cooling_until(self, client: str) -> float:
        with self.lock:
            return float(self._app(client)["cooling_until"])

    def clear_cooling(self, client: str) -> None:
        with self.lock:
            a = self._app(client)
            a["cooling_until"], a["denials"] = 0, []
            self.state.save()

    def note_denial(self, client: str) -> bool:
        """A card was denied or expired. 3 within 24 h turn on cooling for 1 h. True when cooling just began."""
        with self.lock:
            a, now = self._app(client), self.now()
            a["denials"] = self._recent(a["denials"], now, RATES["cooling_window_s"]) + [now]
            began = False
            if len(a["denials"]) >= RATES["cooling_denials"] and a["cooling_until"] <= now:
                a["cooling_until"] = now + RATES["cooling_s"]
                a["denials"] = []
                began = True
            self.state.save()
            return began

    def note_attempt(self, client: str) -> None:
        with self.lock:
            a, now = self._app(client), self.now()
            a["attempts"] = self._recent(a["attempts"], now, 3600) + [now]
            self.state.save()

    def attempts_last_hour(self, client: str) -> int:
        with self.lock:
            return len(self._recent(self._app(client)["attempts"], self.now(), 3600))

    def note_refusal(self, client: str, code: str) -> bool:
        """A refusal for a secret or bad arguments counts toward the breaker: 5 in an hour pause the app. True when the app was paused now."""
        if code not in ("R_SECRET", "R_BAD_ARGS"):
            return False
        with self.lock:
            a, now = self._app(client), self.now()
            a["refusals"] = self._recent(a["refusals"], now, RATES["pause_window_s"]) + [now]
            tripped = len(a["refusals"]) >= RATES["pause_refusals"] and not a["paused"]
            if tripped:
                a["paused"], a["paused_why"], a["refusals"] = True, "five refused requests in an hour", []
            self.state.save()
            return tripped

    def starts_in_24h(self, client: str) -> dict:
        with self.lock:
            a = self._app(client)
            cur = self._recent(a["starts"], self.now(), 86400, key=lambda x: x[0])
            return {"starts": len(cur), "hours": sum(x[1] for x in cur)}

    def note_start(self, client: str, hours: int) -> list:
        with self.lock:
            a = self._app(client)
            a["starts"] = self._recent(a["starts"], self.now(), 86400, key=lambda x: x[0]) + [[self.now(), hours]]
            self.state.save()
            return a["starts"][-1]

    def unnote_start(self, client: str, hours: int) -> None:
        with self.lock:
            a = self._app(client)
            for i in range(len(a["starts"]) - 1, -1, -1):
                if a["starts"][i][1] == hours:
                    del a["starts"][i]
                    break
            self.state.save()

    def rate_ok(self, client: str, what: str) -> bool:
        """`reads` (600 an hour) and `notifies` (12 an hour): count the call and say whether it is within the limit."""
        limit = {"reads": RATES["read_calls_per_hour"], "notifies": RATES["notify_per_hour"]}[what]
        with self.lock:
            a, now = self._app(client), self.now()
            a[what] = self._recent(a[what], now, 3600)
            if len(a[what]) >= limit:
                return False
            a[what].append(now)
            return True

    def wait_acquire(self, client: str) -> bool:
        with self._wlock:
            if self._waits.get(client, 0) >= RATES["wait_concurrent_per_app"]:
                return False
            self._waits[client] = self._waits.get(client, 0) + 1
            return True

    def wait_release(self, client: str) -> None:
        with self._wlock:
            self._waits[client] = max(0, self._waits.get(client, 0) - 1)

    # ---- runs, seen markers, cards, notes, pointers ---------------------------------------------------------------------------
    def run_meta(self, run: str) -> Optional[dict]:
        with self.lock:
            m = self.state.data["runs"].get(run)
            return dict(m) if m else None

    def set_run_meta(self, run: str, **kw) -> dict:
        with self.lock:
            m = self.state.data["runs"].setdefault(run, {"created": self.now(), "extends": 0})
            m.update(kw)
            self.state.save()
            return dict(m)

    def runs_of(self, client: str) -> List[str]:
        with self.lock:
            return [r for r, m in self.state.data["runs"].items() if m.get("client") == client]

    def owner(self, run: str) -> str:
        m = self.run_meta(run)
        return (m or {}).get("client", "")

    def folders_used(self, client: str) -> List[str]:
        with self.lock:
            return sorted({m.get("folder") for m in self.state.data["runs"].values() if m.get("client") == client and m.get("folder")})

    def runs_under_grant(self, gid: str) -> List[str]:
        with self.lock:
            return [r for r, m in self.state.data["runs"].items() if m.get("grant") == gid]

    def tree(self, run: str) -> dict:
        """depth, children and tree size of a run from the metadata of this app's runs."""
        with self.lock:
            runs = self.state.data["runs"]
            depth, cur, seen = 0, run, set()
            while True:
                p = (runs.get(cur) or {}).get("parent")
                if not p or p in seen or p not in runs:
                    break
                seen.add(cur)
                depth, cur = depth + 1, p
            root = cur
            members, stack = set(), [root]
            while stack:
                x = stack.pop()
                if x in members:
                    continue
                members.add(x)
                stack.extend(r for r, m in runs.items() if m.get("parent") == x)
            return {"depth": depth, "children": sum(1 for m in runs.values() if m.get("parent") == run), "tree": len(members), "root": root}

    def mark_seen(self, run: str) -> None:
        with self.lock:
            now = self.now()
            self.state.data["seen"][run] = now
            cutoff = now - RATES["seen_days"] * 86400
            for r in [r for r, t in self.state.data["seen"].items() if t < cutoff]:
                del self.state.data["seen"][r]
            self.state.save()

    def is_seen(self, run: str) -> bool:
        with self.lock:
            return run in self.state.data["seen"]

    def card_open(self, client: str, job: str) -> None:
        with self.lock:
            self.state.data["cards"][job] = client
            self.state.save()

    def card_close(self, job: str) -> None:
        with self.lock:
            if self.state.data["cards"].pop(job, None) is not None:
                self.state.save()

    def open_cards(self, client: str) -> int:
        with self.lock:
            return sum(1 for c in self.state.data["cards"].values() if c == client)

    def note_window(self, run: str) -> float:
        with self.lock:
            return float(self.state.data["notes_ok"].get(run, 0))

    def open_note_window(self, run: str) -> None:
        with self.lock:
            self.state.data["notes_ok"][run] = self.now() + RATES["note_window_after_yes_s"]
            self.state.save()

    def send_ok(self, run: str, size: int) -> Optional[str]:
        """None when one more note of `size` bytes is within the limits (30 an hour and 200 KB per run), else the refusal code (R_SEND_RATE)."""
        with self.lock:
            s = self.state.data["sends"].setdefault(run, {"times": [], "bytes": 0})
            s["times"] = self._recent(s["times"], self.now(), 3600)
            if len(s["times"]) >= RATES["send_per_hour_per_run"] or s["bytes"] + size > RATES["send_bytes_per_run"]:
                return "R_SEND_RATE"
            return None

    def note_sent(self, run: str, size: int) -> None:
        with self.lock:
            s = self.state.data["sends"].setdefault(run, {"times": [], "bytes": 0})
            s["times"] = self._recent(s["times"], self.now(), 3600) + [self.now()]
            s["bytes"] += size
            self.state.save()

    def add_pointer(self, client: str, thread: str, text: str) -> None:
        with self.lock:
            k = "%s|%s" % (client, thread.lower())
            lst = self.state.data["pointers"].setdefault(k, [])
            lst.append({"t": self.now(), "text": text})
            del lst[:-50]
            self.state.save()

    def take_pointers(self, client: str, thread: str) -> List[str]:
        with self.lock:
            lst = self.state.data["pointers"].pop("%s|%s" % (client, thread.lower()), None)
            if lst:
                self.state.save()
            return [p["text"] for p in lst or []]

    def has_pointers(self, client: str, thread: str) -> bool:
        with self.lock:
            return bool(self.state.data["pointers"].get("%s|%s" % (client, thread.lower())))

    def sweep(self) -> List[str]:
        """Write `grant_expired` once for each grant that ran out; returns their ids."""
        ids = self.grants.sweep()
        for gid in ids:
            g = self.grants.get(gid) or {}
            self.audit.append("grant_expired", client=g.get("client"), grant=gid, via="supervisor", host=g.get("host"))
        return ids

    # ---- the /api/runs policy ops ------------------------------------------------------------------------------------------
    def api(self, d: dict, ctx: dict) -> Tuple[int, dict]:
        """The /api/runs ops of OPS. ctx carries `runs`, `bridge`, `via`, `by`. -> (status, body)."""
        via = (ctx or {}).get("via") or "ui"
        bridge = (ctx or {}).get("bridge")
        try:
            op = d.get("op")
            if op not in OPS:
                return 400, {"error": "unknown request"}
            return self._api(op, d, bridge, via, ctx or {})
        except PolicyError as e:
            return 400, {"error": e.message, "code": e.code}
        except ValueError as e:
            return 400, {"error": str(e)}
        except Exception as e:                                           # never raise out of a route
            return 500, {"error": "Orbit could not do that (%s)" % type(e).__name__, "code": "internal"}

    def _client(self, bridge, cid) -> dict:
        c = next((c for c in (bridge.cfg["clients"] if bridge else []) if c["id"] == cid), None)
        if c is None:
            raise ValueError("no such app")
        return c

    def _app_view(self, c: dict) -> dict:
        a = self.state.data["apps"].get(c["id"]) or {}
        return {"id": c["id"], "name": c.get("name"), "runs": c.get("runs", "off"), "paused": bool(a.get("paused")), "paused_why": a.get("paused_why", ""),
                "cooling_until": a.get("cooling_until", 0), "settings": {k: c.get(k, CLIENT_DEFAULTS[k]) for k in CLIENT_RUN_KEYS},
                "active_runs": len(self.runs_of(c["id"])), "open_cards": self.open_cards(c["id"]),
                "grants": len(self.grants.list(c["id"], live_only=True, epoch=c.get("grant_epoch", 0)))}

    def _api(self, op: str, d: dict, bridge, via: str, ctx: dict) -> Tuple[int, dict]:
        if op == "policy_get":
            c = self._client(bridge, d.get("client"))
            return 200, {"client": self._app_view(c), "global": self.global_get(), "hard": {k: v for k, v in HARD.items() if not isinstance(v, tuple)}}
        if op == "policy_set":
            if isinstance(d.get("global"), dict):
                g = d["global"]
                bad = [k for k in g if k not in ("approval_wait_s",)]
                if bad:
                    raise PolicyError("R_BAD_ARGS", "%s is not a global setting (the kill switch is stop_all)" % bad[0])
                out = self.global_set(**g)
                self.audit.append("policy_changed", via=via, detail={"global": sorted(g)})
                return 200, {"global": out}
            c = self._client(bridge, d.get("client"))
            s = d.get("settings")
            if not isinstance(s, dict):
                raise ValueError("settings is an object")
            bridge.configure(client=c["id"], settings=s)
            self.audit.append("policy_changed", client=c["id"], app=c.get("name"), via=via, detail={"keys": sorted(k for k in s if k in CLIENT_RUN_KEYS)})
            return 200, {"client": self._app_view(self._client(bridge, c["id"]))}
        if op == "grants":
            c = self._client(bridge, d.get("client"))
            self.sweep()
            return 200, {"grants": self.grants.list(c["id"]), "epoch": c.get("grant_epoch", 0)}
        if op == "grant_create":
            return self._grant_create(d, bridge, via)
        if op == "grant_revoke":
            gid = d.get("id")
            g = self.grants.get(gid) if isinstance(gid, str) else None
            if not g:
                raise ValueError("no such pre-approval")
            self.grants.revoke(gid, via)
            self.audit.append("grant_revoked", client=g["client"], grant=gid, via=via, host=g["host"])
            stopped = 0
            if d.get("stop_runs") is True and bridge is not None:
                for r in self.runs_under_grant(gid):
                    try:
                        bridge.backend.run_stop(g["client"], r, "stop", "pre-approval revoked")
                        stopped += 1
                    except Exception:
                        pass
            return 200, {"ok": True, "stopped": stopped}
        if op == "audit":
            lim = d.get("limit")
            lim = lim if _is_int(lim) and 1 <= lim <= 1000 else 200
            return 200, {"lines": self.audit.tail(lim, client=d.get("client") or None, run=d.get("run") or None)}
        if op == "audit_verify":
            return 200, self.audit.verify()
        if op == "pause_app":
            c = self._client(bridge, d.get("client"))
            if self.pause_app(c["id"], "paused by the person"):
                self.audit.append("app_paused", client=c["id"], app=c.get("name"), via=via, detail={"stop_runs": d.get("stop_runs") is True})
            stopped = 0
            if d.get("stop_runs") is True:
                for r in self.runs_of(c["id"]):
                    try:
                        bridge.backend.run_stop(c["id"], r, "stop", "the app was paused")
                        stopped += 1
                    except Exception:
                        pass
            return 200, {"ok": True, "stopped": stopped}
        if op == "resume_app":
            c = self._client(bridge, d.get("client"))
            if self.resume_app(c["id"]):
                self.audit.append("app_resumed", client=c["id"], app=c.get("name"), via=via)
            return 200, {"ok": True}
        if op == "apps":
            return 200, {"apps": [self._app_view(c) for c in (bridge.cfg["clients"] if bridge else [])], "paused": self.mirror_paused()}
        return 400, {"error": "unknown request"}

    def _grant_create(self, d: dict, bridge, via: str) -> Tuple[int, dict]:
        c = self._client(bridge, d.get("client"))
        host = d.get("host")
        modes = d.get("modes") or ["acceptEdits"]
        reg = {}
        try:
            reg = {h["id"]: h for h in bridge.backend.run_hosts(None)["hosts"]}
        except Exception:
            reg = {}
        prof = reg.get(host)
        if prof is None:
            raise PolicyError("R_HOST", str(host)[:30])
        if prof.get("grant_ok") is False:
            raise PolicyError("R_BAD_ARGS", "this host does not allow pre-approvals")
        bypass = isinstance(modes, list) and "bypassPermissions" in modes
        if bypass:
            ack = d.get("ack") if isinstance(d.get("ack"), dict) else {}
            if ack.get("host") != host or prof.get("bypass_ok") is not True:
                raise PolicyError("R_BAD_ARGS", "a pre-approval for bypass needs the host id typed in and a host that allows bypass")
        roots = [r for r in prof.get("write_roots") or [] if _good_folder(r)]
        for f in d.get("folders") or []:
            if roots and not inside(f, roots):
                raise PolicyError("R_FOLDER", "%s is outside the host's write roots" % str(f)[:60])
        g = self.grants.create(
            c["id"], c.get("grant_epoch", 0), host, d.get("folders") or [], modes, d.get("max_hours", 6), d.get("max_cost_usd", 10),
            d.get("max_runs", 3), d.get("max_total_hours"), d.get("max_concurrent", 1), d.get("allow_children", 0), d.get("channels"),
            d.get("lifetime_h", HARD["grant_default_h"]), d.get("note", ""), "settings", allow_bypass=bypass)
        self.audit.append("grant_created", client=c["id"], app=c.get("name"), grant=g["id"], via=via, host=host, mode=",".join(g["modes"]), hours=g["max_hours"],
                          cost=g["max_cost_usd"], detail={"created_via": "settings", "max_runs": g["max_runs"], "bypass": bypass})
        return 200, {"grant": g}
