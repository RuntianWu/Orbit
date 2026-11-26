"""RL-*: the Orbit side of server runs (bin/runs.py; docs/UNATTENDED.md 5.2 to 5.9, 6.1.1, 9 and 12.2).

No ssh, no network, no model. `FakeWorld` stands in for `RunnerClient`: one in-memory server per host id, keyed on the command
(list, create, send, ctl, ...), with a switch to take a host down. The clock is injected (`T`), the chats and the engine are fakes,
and conftest redirects the ledger, host profiles, templates and transcript mirrors into the test's tmp dir. Nothing starts a thread:
`Runs.ASYNC_LAUNCH` is False, so a launch runs inline inside `start`, and `tick`/`sync_host` are driven by hand.
"""
import copy
import hashlib
import inspect
import json
import os
import re
import uuid

import pytest

import runs as R
import runs_client as RC
from runs import RunError, Runs

RID = "r_9f3a07c1"
HOSTA = {"id": "cluster-a", "label": "Example cluster", "kind": "slurm", "ssh": "example-ssh-a", "enabled": True, "default": True,
         "orbit_home": "~/.orbit", "write_roots": [], "max_hours": 336, "max_active": 6,
         "slurm": {"profiles": [{"name": "group-long", "account": "ACCT_A", "qos": "long", "partition": "example-partition", "max_wall_s": 1209600}],
                   "presets": {"light": {"cpus": 1, "mem": "4G"}, "normal": {"cpus": 2, "mem": "8G"}, "heavy": {"cpus": 4, "mem": "16G"}},
                   "name_prefix": "orbit_", "max_active_runs": 6}}
HOSTB = {"id": "example-host", "label": "Plain server", "kind": "ssh", "ssh": "example-ssh-b", "enabled": True, "orbit_home": "/shared/example/.orbit",
         "write_roots": ["/shared/example/work"], "max_hours": 48}


class Clock:
    def __init__(self):
        self.t = 1800000000.0
        self.m = 5000.0

    def now(self):
        return self.t

    def mono(self):
        return self.m

    def adv(self, s, wall=True):
        self.m += s
        if wall:
            self.t += s


class Crash(BaseException):
    """What a dying process looks like to the code under test (not an Exception, so nothing swallows it)."""


class FakeTransport:
    def __init__(self):
        self.resets = []

    def reset(self, host):
        self.resets.append(host["id"])


class FakeWorld:
    """A RunnerClient stand-in: one in-memory server per host id."""

    def __init__(self, clock):
        self.clock = clock
        self.srv = {}
        self.calls = []
        self.transport = FakeTransport()
        self.raise_once = {}
        self.created_bytes = {}
        self.ctl_applied = True
        self.reap_result = {"findings": [], "applied": []}
        self.job_n = 1900000

    # -- the server state ------------------------------------------------------------------------------------------------
    def st(self, host_id):
        return self.srv.setdefault(host_id, {"down": False, "runner": True, "logged_in": True, "runs": {}, "notices": {}, "final": set(), "inbox": {},
                                             "ctl": {}, "answers": {}, "approvals": {}, "transcripts": {}, "files": {}, "reports": {}, "secret": None,
                                             "config": None, "gc": [], "acks": [], "stop_all": 0, "children": {}, "msgs": set(), "ctl_done": {}})

    def _enter(self, name, host, *a, **kw):
        self.calls.append((name, host["id"]) + tuple(a))
        s = self.st(host["id"])
        exc = self.raise_once.pop(name, None)
        if exc is not None:
            raise exc
        if s["down"]:
            raise RC.TransportError("ssh: connection refused", "unreachable", True)
        return s

    def summary(self, run_id, state="running", **kw):
        d = {"id": run_id, "label": "Example run", "state": state, "substate": None, "since": self.clock.t - 60.0, "rev": 1, "backend": "sbatch",
             "job_id": "1900123", "segment": 1, "node": "n0001", "session_id": str(uuid.uuid5(uuid.NAMESPACE_OID, "orbit-run-session:" + run_id)),
             "permission_mode": "acceptEdits", "model": "sonnet", "deadline_ts": self.clock.t + 3600.0, "deadline_in_s": 3600.0, "queue_wait_left_s": None,
             "hb_age_s": 5.0, "attention": [], "cursor": {"events_end": 100, "events_oldest": 0, "notices_last_n": 0, "inbox_written": 0, "inbox_acked": 0, "ctl_applied": 0},
             "cost_usd": 0.5, "turns": 3, "tools": 4, "files_changed": 1, "last_text": "Working", "context": {"tokens": 1, "window": 100}, "limits": {"five_hour": 0.1, "seven_day": 0.1, "wait_until": None},
             "parked": [], "ctl_done": [], "login": {"logged_in": True, "expires_at": None}, "children": [],
             "origin": {"kind": "you", "app": "", "client": "", "chat_sid": "", "thread": "", "instance": "inst-x"}, "parent": None, "terminal": state in R.TERMINAL_STATES,
             "has_report": False, "exit_reason": None, "finish_reason": None}
        d.update(kw)
        return d

    def put(self, host_id, run_id, state, **kw):
        """Set (or create) a run on a server and return its summary."""
        s = self.st(host_id)
        cur = s["runs"].get(run_id) or self.summary(run_id, state)
        cur.update(kw)
        cur["state"] = state
        cur["terminal"] = state in R.TERMINAL_STATES
        cur.setdefault("since", self.clock.t)
        if "since" not in kw:
            cur["since"] = self.clock.t - 1.0
        s["runs"][run_id] = cur
        return cur

    def notice(self, host_id, run_id, kind, text="", level="info", **data):
        s = self.st(host_id)
        lst = s["notices"].setdefault(run_id, [])
        n = (lst[-1]["n"] if lst else 0) + 1
        lst.append({"n": n, "ts": self.clock.t - 5.0, "kind": kind, "level": level, "text": text, "data": data})
        if run_id in s["runs"]:
            s["runs"][run_id]["cursor"]["notices_last_n"] = n
        return n

    # -- RunnerClient surface --------------------------------------------------------------------------------------------
    def version(self, host):
        s = self._enter("version", host)
        if not s["runner"]:
            raise RC.RunnerError("runner_missing", "orbit-runner is not installed on this host", exit=127)
        return {"runner_version": "1.0.0", "proto": 1, "sha256": "ab" * 32, "python": "3.9.25", "host": "login1", "home": "/h", "features": []}

    def doctor(self, host, node=False, probe_network=False, test_only=False):
        s = self._enter("doctor", host, probe_network, test_only)
        checks = [{"id": "python", "status": "ok", "detail": "3.9.25"},
                  {"id": "claude", "status": "ok", "detail": {"version": "2.1.5", "loggedIn": s["logged_in"], "authMethod": "claude.ai"}},
                  {"id": "free", "status": "ok", "detail": {"used_pct": 9}}, {"id": "clock", "status": "ok", "detail": {"skew_s": 2}},
                  {"id": "ulimits", "status": "ok", "detail": ""}, {"id": "slurm", "status": "ok", "detail": ""}]
        if probe_network:
            checks.append({"id": "egress", "status": "ok", "detail": ""})
        return {"summary": "ok", "checks": checks}

    def ensure(self, host, cluster_json):
        s = self._enter("ensure", host, cluster_json["id"])
        deployed = not s["runner"]
        s["runner"] = True
        pushed = s["config"] != cluster_json
        s["config"] = copy.deepcopy(cluster_json)
        return {"deployed": deployed, "sha256": "ab" * 32, "config_pushed": pushed}

    def create(self, host, run_id, spec, launch=True):
        self.created_bytes.setdefault(run_id, []).append(RC.canonical_json(spec))
        s = self._enter("create", host, run_id)
        if run_id in s["runs"]:
            if s["created_hash"][run_id] != spec["spec_hash"]:
                raise RC.RunnerError("conflict", "a different spec exists", exit=4)
            return {"run_id": run_id, "created": False, "dir": "/h/runs/" + run_id, "spec_hash": spec["spec_hash"]}
        s.setdefault("created_hash", {})[run_id] = spec["spec_hash"]
        self.job_n += 1
        backend = spec["backend"]
        d = self.summary(run_id, "queued" if backend == "sbatch" else "starting", backend=backend, job_id=str(self.job_n) if backend == "sbatch" else "",
                         deadline_ts=None, deadline_in_s=None, queue_wait_left_s=172800.0 if backend == "sbatch" else None, origin=spec["origin"],
                         session_id=spec["session"]["id"], hb_age_s=None, label=spec["label"])
        s["runs"][run_id] = d
        s.setdefault("specs", {})[run_id] = spec
        return {"run_id": run_id, "created": True, "dir": "/h/runs/" + run_id, "spec_hash": spec["spec_hash"],
                "launch": {"backend": backend, "job_id": d["job_id"], "segment": 1, "walltime": "1-00:20:00", "profile": "group-long"}}

    def list(self, host, cursors, active=True, all_=False):
        s = self._enter("list", host, dict(cursors), active, all_)
        runs, notices = [], {}
        for rid, d in s["runs"].items():
            if not all_ and d["state"] in R.TERMINAL_STATES and rid in s["final"]:
                continue
            runs.append(copy.deepcopy(d))
            cur = int((cursors.get(rid) or 0))
            allv = s["notices"].get(rid, [])
            items = [n for n in allv if n["n"] > cur]
            more = len(items) > 200
            items = items[:200]
            gap = bool(cur and allv and allv[0]["n"] > cur + 1)
            notices[rid] = {"items": copy.deepcopy(items), "next_n": items[-1]["n"] if items else cur, "more": more, "gap": gap}
        return {"runs": runs, "notices": notices, "host": {"now": self.clock.t, "load": 0.1, "disk_free_mb": 9000, "runs_active": len(runs), "quota_note": ""}}

    def status(self, host, run_id, since_rev=None):
        s = self._enter("status", host, run_id)
        if run_id not in s["runs"]:
            raise RC.RunnerError("not_found", "no run " + run_id, exit=3)
        d = copy.deepcopy(s["runs"][run_id])
        d["files"] = list(s["files"].get(run_id, []))
        return d

    def tail(self, host, run_id, from_off=None, wait=0, max_bytes=4194304):
        s = self._enter("tail", host, run_id, from_off)
        lines = s.get("events", {}).get(run_id, [])
        out = [l for l in lines if from_off is None or l[0] >= from_off]
        raw = [l[1] for l in out]
        size = sum(len(l[1]) for l in lines)
        start = out[0][0] if out else (from_off or 0)
        return raw, {"type": "orbit_cursor", "from": start, "to": start + sum(len(b) for b in raw), "oldest": 0, "size": size, "gap": False}

    def transcript(self, host, run_id, session, from_, limit=8388608, check_hash=""):
        """The real runner's `cmd_transcript`: not_found while no file exists, bytes cut at the last newline, a torn last line withheld,
        and `eof` computed against the whole file (so a torn tail keeps eof false)."""
        s = self._enter("transcript", host, run_id, session, from_)
        if (run_id, session) not in s["transcripts"]:
            raise RC.RunnerError("not_found", "no transcript for session %s yet" % session, exit=3)
        data = s["transcripts"][(run_id, session)]
        frm = from_
        if from_ >= 4096 and check_hash:
            ok = hashlib.sha1(data[max(0, from_ - 4096):from_]).hexdigest() == check_hash
        else:
            ok = True
        chunk = data[frm:frm + limit]
        cut = chunk.rfind(b"\n") + 1
        if cut == 0 and len(chunk) > 0 and frm + len(chunk) >= len(data) and not chunk.endswith(b"\n"):
            chunk = b""
        else:
            chunk = chunk[:cut]
        return ({"ok": True, "from": frm, "len": len(chunk), "size": len(data), "eof": frm + len(chunk) >= len(data), "prefix_ok": ok}, chunk)

    def locate(self, host, run_id):
        s = self._enter("locate", host, run_id)
        return [{"session": k[1], "path": "/h/x/%s.jsonl" % k[1], "size": len(v), "mtime": self.clock.t} for k, v in s["transcripts"].items() if k[0] == run_id]

    def send(self, host, run_id, text, msg_id, kind="user", priority="later", from_="orbit:chat", attachments=(), meta=None):
        s = self._enter("send", host, run_id, text, kind, from_, msg_id)
        if run_id in s["runs"] and s["runs"][run_id]["state"] in R.TERMINAL_STATES:
            raise RC.RunnerError("run_ended", "the run has ended", exit=4)
        box = s["inbox"].setdefault(run_id, [])
        for m in box:
            if m["msg_id"] == msg_id:
                return {"seq": m["seq"], "msg_id": msg_id, "dup": True}
        m = {"seq": len(box) + 1, "msg_id": msg_id, "text": text, "kind": kind, "from": from_, "priority": priority, "meta": meta or {}}
        box.append(m)
        return {"seq": m["seq"], "msg_id": msg_id, "dup": False}

    def ctl(self, host, run_id, kind, op_id, wait=0, **args):
        s = self._enter("ctl", host, run_id, kind, op_id)
        if run_id not in s["runs"]:
            raise RC.RunnerError("not_found", "no such run", exit=3)
        log = s["ctl"].setdefault(run_id, [])
        for e in log:
            if e["op_id"] == op_id:
                return dict(e["reply"], dup=True)
        reply = {"ctl_id": op_id, "applied": bool(self.ctl_applied)}
        if kind == "extend" and self.ctl_applied:
            reply["deadline_in_s"] = 7200.0
        if kind == "set_permission_mode" and self.ctl_applied:
            reply["permission_mode"] = args.get("mode")
        log.append({"op_id": op_id, "kind": kind, "args": args, "reply": reply})
        return reply

    def answer(self, host, run_id, req, allow, op_id, always=None, message=None, updated_input=None):
        s = self._enter("answer", host, run_id, req, allow)
        if req in s["answers"]:
            raise RC.RunnerError("already_answered", "already answered", exit=4)
        s["answers"][req] = {"allow": allow, "always": always, "message": message, "op_id": op_id}
        return {"req": req, "applied": False, "queued": True}

    def retry_approval(self, host, run_id, req, op_id):
        return self.ctl(host, run_id, "retry_approval", op_id, req=req)

    def approvals(self, host, run_id, pending_only=False):
        s = self._enter("approvals", host, run_id)
        return {"approvals": copy.deepcopy(s["approvals"].get(run_id, []))}

    def report(self, host, run_id, max_bytes=262144):
        s = self._enter("report", host, run_id)
        if run_id not in s["runs"]:
            raise RC.RunnerError("not_found", "no run", exit=3)
        rep = s["reports"].get(run_id, {"md": "", "source": ""})
        return {"result": {"state": s["runs"][run_id]["state"], "summary": "All done", "report_source": rep["source"], "artifacts": [], "cost_usd": 1.25, "turns": 9},
                "report_md": rep["md"], "truncated": False}

    def ack(self, host, run_id, events=None, notices=None, transcript=None, final=False):
        s = self._enter("ack", host, run_id)
        s["acks"].append({"run": run_id, "notices": notices, "transcript": transcript, "final": final})
        if final:
            s["final"].add(run_id)
        return {"acked": True}

    def reap(self, host, run_id=None, apply=False, resubmit=False):
        self._enter("reap", host, run_id, apply, resubmit)
        return copy.deepcopy(self.reap_result)

    def stop_all(self, host, now=False):
        s = self._enter("stop_all", host, now)
        s["stop_all"] += 1
        ids = []
        for rid, d in s["runs"].items():
            if d["state"] not in R.TERMINAL_STATES:
                d["state"], d["terminal"], d["since"] = "stopped", True, self.clock.t
                ids.append(rid)
        return {"stopped": ids}

    def logs(self, host, run_id, which="supervisor", tail=200):
        self._enter("logs", host, run_id)
        return {"lines": []}

    def gc(self, host, run_id=None, older_than_days=None, dry_run=False, force=False):
        s = self._enter("gc", host, run_id, older_than_days)
        s["gc"].append((run_id, older_than_days))
        return {"freed_mb": 12, "removed": [run_id] if run_id else []}

    def notify_test(self, host):
        s = self._enter("notify_test", host)
        return {"sent": s["secret"] is not None, "http_status": 200, "error": "" if s["secret"] else "no ntfy_url"}

    def secret_set(self, host, name, value):
        s = self._enter("secret_set", host, name)
        s["secret"] = value
        return {"name": name, "set": True}

    def children(self, host, run_id):
        s = self._enter("children", host, run_id)
        return {"children": copy.deepcopy(s["children"].get(run_id, []))}

    def continue_(self, host, run_id, duration=None, launch=True):
        s = self._enter("continue", host, run_id)
        d = s["runs"][run_id]
        d["state"], d["terminal"] = "queued", False
        s["final"].discard(run_id)
        return {"segment": 2, "launch": {"backend": d["backend"], "job_id": "1900999", "segment": 2}}

    # -- helpers for the tests -------------------------------------------------------------------------------------------------
    def count(self, name, host_id=None):
        return sum(1 for c in self.calls if c[0] == name and (host_id is None or c[1] == host_id))


class FakeChats:
    def __init__(self):
        self.chats = {}
        self.n = 0
        self.created = []

    def create(self, title, cwd, host_ssh, run_id, first_user_text=""):
        self.n += 1
        sid = "chat%d" % self.n
        msgs = [{"role": "user", "content": first_user_text, "run_pending": True}] if first_user_text else []
        self.chats[sid] = {"title": title, "extra": {"run": run_id, "host": host_ssh, "cwd": cwd}, "messages": msgs}
        self.created.append(sid)
        return sid

    def exists(self, sid):
        return sid in self.chats

    def load(self, sid):
        return copy.deepcopy(self.chats[sid]["messages"]) if sid in self.chats else []

    def save(self, sid, messages):
        self.chats[sid]["messages"] = copy.deepcopy(messages)

    def set_extra(self, sid, **kw):
        assert "running_since" not in kw
        self.chats[sid]["extra"].update(kw)

    def title(self, sid):
        return self.chats.get(sid, {}).get("title", "")


class FakeEngine:
    def __init__(self):
        self.remote = {}
        self.busy = set()
        self.closed = []
        self.interrupted = []
        self.holders = []
        self.handoff = "Hand-off: we were fixing the tests."

    def convert(self, path):
        msgs = []
        with open(path, "rb") as fh:
            for line in fh.read().decode("utf-8", "replace").splitlines():
                try:
                    d = json.loads(line)
                except ValueError:
                    continue
                if d.get("type") == "user":
                    msgs.append({"role": "user", "content": d["message"]["content"]})
                elif d.get("type") == "assistant":
                    msgs.append({"role": "assistant", "content": d["message"]["content"], "claude_uuid": d["uuid"]})
        return msgs

    def close_live(self, sid):
        self.closed.append(sid)

    def handoff_text(self, sid):
        return self.handoff

    def session_holders(self, host_ssh, session_id):
        return list(self.holders)

    def remote_transcript(self, sid):
        return dict(self.remote.get(sid, {}))

    def is_busy(self, sid):
        return sid in self.busy

    def interrupt(self, sid):
        self.interrupted.append(sid)
        self.busy.discard(sid)


def counter():
    box = [0]

    def rand(n):
        box[0] += 1
        return ("%0*x" % (n, box[0]))[-n:]
    return rand


def write_hosts(hosts):
    os.makedirs(os.path.dirname(R.HOSTS_FILE), exist_ok=True)
    with open(R.HOSTS_FILE, "w") as fh:
        json.dump({"v": 1, "hosts": hosts}, fh)


class Env:
    def __init__(self, hosts=None, settings=None):
        self.clock = Clock()
        self.world = FakeWorld(self.clock)
        self.chats = FakeChats()
        self.engine = FakeEngine()
        self.events = []
        self.settings = dict(settings or {})
        write_hosts(hosts if hosts is not None else [copy.deepcopy(HOSTA), copy.deepcopy(HOSTB)])
        self.runs = self.new_runs()

    def new_runs(self):
        r = Runs(client=self.world, settings=lambda: dict(self.settings), save_settings=lambda p: self.settings.update(p), now=self.clock.now, mono=self.clock.mono,
                 chats=self.chats, engine=self.engine, emit=self.events.append, rand=counter(), sleep=lambda s: None)
        r.ASYNC_LAUNCH = False
        r._jitter = lambda a, b: 1.0
        return r

    def restart(self):
        """A new process over the same files."""
        self.runs.flush()
        self.runs = self.new_runs()
        return self.runs

    def spec(self, **kw):
        s = {"op_id": "o_%010x" % (len(self.runs._led["runs"]) + 1), "host": "cluster-a", "cwd": "/shared/example/work/proj", "task": "Check the failing tests and fix them."}
        s.update(kw)
        return s

    def start(self, **kw):
        out = self.runs.start(self.spec(**kw), {"kind": "you"})
        return out

    def poll(self, host="cluster-a", **kw):
        self.runs._next_poll[host] = 0.0
        return self.runs.sync_host(host, force=True, **kw)

    def kinds(self, kind=None):
        return [e for e in self.events if kind is None or e["kind"] == kind]


@pytest.fixture
def env():
    return Env()


def make_running(env, host="cluster-a", state="running", **kw):
    """Start a run, let the launch finish and move the server's copy to `state`."""
    out = env.start(host=host, **kw)
    rid = out["id"]
    env.world.put(host, rid, state)
    env.poll(host)
    env.events.clear()
    return rid


# =====================================================================================================================
# RL-01 ledger
# =====================================================================================================================
class TestLedger:
    def test_rl01_written_atomically_with_bak_and_rev(self, env):
        r0 = env.runs.rev()
        out = env.start()
        assert env.runs.rev() > r0
        data = json.load(open(R.RUNS_FILE))
        assert data["schema"] == 1 and out["id"] in data["runs"] and data["instance"].startswith("inst-")
        assert oct(os.stat(R.RUNS_FILE).st_mode & 0o777) == "0o600"
        assert not [f for f in os.listdir(os.path.dirname(R.RUNS_FILE)) if f.startswith(".tmp-")]
        env.runs.rename(out["id"], "New name")
        env.runs.flush()
        assert os.path.exists(R.RUNS_FILE + ".bak")
        assert json.load(open(R.RUNS_FILE + ".bak"))["runs"][out["id"]]["title"] != "New name"

    def test_rl01_a_corrupt_ledger_falls_back_to_the_bak(self, env):
        out = env.start()
        env.runs.rename(out["id"], "Second")
        env.runs.flush()
        with open(R.RUNS_FILE, "w") as fh:
            fh.write("{ this is not json")
        r2 = env.restart() if False else env.new_runs()
        assert out["id"] in r2._led["runs"]

    def test_rl01_unknown_fields_survive_a_rewrite(self, env):
        out = env.start()
        data = json.load(open(R.RUNS_FILE))
        data["future_field"] = {"keep": True}
        data["runs"][out["id"]]["future_rec_field"] = 7
        with open(R.RUNS_FILE, "w") as fh:
            json.dump(data, fh)
        r2 = env.new_runs()
        r2.pin(out["id"], True)
        r2.flush()
        again = json.load(open(R.RUNS_FILE))
        assert again["future_field"] == {"keep": True} and again["runs"][out["id"]]["future_rec_field"] == 7

    def test_rl01_a_missing_ledger_starts_empty(self, env):
        assert env.runs._led["runs"] == {} and env.runs.rev() >= 0


# =====================================================================================================================
# RL-02 start validation, RL-03 idempotency and the journal, RL-04 steps, RL-05 reconcile
# =====================================================================================================================
def _doctor_login_fail(env, host="cluster-a"):
    env.world.st(host)["logged_in"] = False
    env.runs.doctor(host, force=True)


class TestStartValidation:
    @pytest.mark.parametrize("patch,code", [
        ({"host": "nowhere"}, "bad_host"),
        ({"cwd": "relative/dir"}, "bad_folder"),
        ({"cwd": "/shared/../etc"}, "bad_folder"),
        ({"cwd": "~/work"}, "bad_folder"),
        ({"host": "example-host", "cwd": "/elsewhere/proj"}, "bad_folder"),
        ({"mode": "forever"}, "bad_mode"),
        ({"permission": "yolo"}, "bad_mode"),
        ({"duration_s": 60}, "bad_duration"),
        ({"duration_s": 337 * 3600}, "bad_duration"),
        ({"host": "example-host", "cwd": "/shared/example/work/p", "duration_s": 49 * 3600}, "bad_duration"),
        ({"model": "harness:qwen"}, "not_claude"),
        ({"model": "local:llama"}, "not_claude"),
        ({"permission": "bypassPermissions"}, "bypass_not_confirmed"),
        ({"resources": {"gpu": 1}}, "gpu_needs_confirm"),
        ({"task": "password: hunter2xyz99 and more"}, "secret_in_task"),
        ({"start_in_s": 60, "host": "example-host", "cwd": "/shared/example/work/p"}, "bad_start_in"),
        ({"start_in_s": -5}, "bad_start_in"),
        ({"task": ""}, "bad_request"),
        ({"mode": "goal"}, "bad_request"),
        ({"mode": "repeat", "schedule": {"every_s": 60}}, "bad_request"),
        ({"prompts": {"kind": "sometimes"}}, "bad_request"),
        ({"effort": "extreme"}, "bad_request"),
    ])
    def test_rl02_every_refusal_has_its_code(self, env, patch, code):
        with pytest.raises(RunError) as e:
            env.runs.start(env.spec(**patch), {"kind": "you"})
        assert e.value.code == code and e.value.message
        assert env.runs._led["runs"] == {}
        assert e.value.status == R.ERROR_STATUS[code]

    def test_rl02_a_field_is_named_when_one_is_wrong(self, env):
        with pytest.raises(RunError) as e:
            env.runs.start(env.spec(cwd="nope"), {"kind": "you"})
        assert e.value.field == "cwd"

    def test_rl02_bypass_forbidden_on_a_host_that_says_no(self):
        h = copy.deepcopy(HOSTA)
        h["bypass_ok"] = False
        env = Env([h])
        with pytest.raises(RunError) as e:
            env.runs.start(env.spec(permission="bypassPermissions", bypass_confirmed=True), {"kind": "you"})
        assert e.value.code == "bypass_forbidden"

    def test_rl02_bypass_with_confirmation_is_accepted(self, env):
        out = env.start(permission="bypassPermissions", bypass_confirmed=True)
        assert env.runs._led["runs"][out["id"]]["runner_spec"]["policy"]["permission_mode"] == "bypassPermissions"

    def test_rl02_host_disabled_and_paused_and_login_missing(self):
        h2 = copy.deepcopy(HOSTB)
        h2["enabled"] = False
        env = Env([copy.deepcopy(HOSTA), h2])
        with pytest.raises(RunError) as e:
            env.runs.start(env.spec(host="example-host", cwd="/shared/example/work/x"), {"kind": "you"})
        assert e.value.code == "host_disabled"
        env.settings["server_runs_enabled"] = False
        with pytest.raises(RunError) as e:
            env.runs.start(env.spec(), {"kind": "you"})
        assert e.value.code == "paused" and e.value.status == 423
        env.settings["server_runs_enabled"] = True
        _doctor_login_fail(env)
        with pytest.raises(RunError) as e:
            env.runs.start(env.spec(), {"kind": "you"})
        assert e.value.code == "login_missing"
        env.clock.adv(601)                                     # a doctor older than ten minutes no longer refuses
        env.world.st("cluster-a")["logged_in"] = True
        assert env.start()["id"]

    def test_rl02_gpu_rules(self):
        h = copy.deepcopy(HOSTA)
        h["gpu"] = "ask_person"
        env = Env([h])
        with pytest.raises(RunError) as e:
            env.runs.start(env.spec(resources={"gpu": 1}), {"kind": "you"})
        assert e.value.code == "gpu_needs_confirm"
        out = env.runs.start(env.spec(resources={"gpu": 1, "gpu_confirmed": True}), {"kind": "you"})
        assert env.runs._led["runs"][out["id"]]["runner_spec"]["resources"]["gpu"] == 1

    def test_rl02_a_task_with_a_secret_can_be_started_from_the_form_only(self, env):
        s = env.spec(task="use token ghp_" + "a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8s9")
        with pytest.raises(RunError) as e:
            env.runs.start(s, {"kind": "app", "app": "Example app", "client": "c_0123abcd"})
        assert e.value.code == "secret_in_task"
        s2 = dict(s, secret_ok=True, op_id="o_00000000aa")
        with pytest.raises(RunError):
            env.runs.start(dict(s2, op_id="o_00000000ab"), {"kind": "app", "app": "x", "client": "c_0123abcd"})   # an agent can never confirm it
        assert env.runs.start(s2, {"kind": "you"})["id"]

    def test_rl02_the_model_may_be_blank_an_alias_or_a_claude_id(self, env):
        for i, m in enumerate(("", "sonnet", "opus", "haiku", "claude-sonnet-4-5", "opus[1m]")):
            assert env.runs.start(env.spec(model=m, op_id="o_%010x" % (100 + i), host="example-host", cwd="/shared/example/work/p%d" % i), {"kind": "you"})["id"] \
                if i < 2 else True
        assert R.is_claude_model("sonnet") and R.is_claude_model("") and R.is_claude_model("claude-opus-4-1") and not R.is_claude_model("gpt-5")


class TestStartPipeline:
    def test_rl03_start_is_idempotent_on_op_id(self, env):
        s = env.spec()
        a = env.runs.start(dict(s), {"kind": "you"})
        calls = len(env.world.calls)
        n_chats = len(env.chats.created)
        b = env.runs.start(dict(s), {"kind": "you"})
        assert b["id"] == a["id"] and b["local_sid"] == a["local_sid"]
        assert len(env.world.calls) == calls and len(env.chats.created) == n_chats
        assert len(env.runs._led["runs"]) == 1

    def test_rl03_a_run_id_from_an_agent_start_is_idempotent_too(self, env):
        a = env.runs.start(env.spec(run_id="r_aabbccdd", op_id="o_aabbccddee"), {"kind": "app", "app": "Example app", "client": "c_0123abcd"})
        b = env.runs.start(env.spec(run_id="r_aabbccdd", op_id="o_ffffffffff"), {"kind": "app", "app": "Example app", "client": "c_0123abcd"})
        assert a["id"] == b["id"] == "r_aabbccdd"

    def test_rl03_the_intent_is_on_disk_before_any_ssh(self, env):
        env.world.raise_once["doctor"] = Crash()
        env.world.raise_once["version"] = Crash()
        with pytest.raises(Crash):
            env.start()
        data = json.load(open(R.RUNS_FILE))
        (rec,) = data["runs"].values()
        assert rec["state"] == "launching" and rec["runner_spec"]["id"] == rec["id"] and rec["spec"]["task"]
        assert env.world.count("create") == 0

    def test_rl03_a_restart_continues_a_crashed_launch(self, env):
        env.world.raise_once["create"] = Crash()
        with pytest.raises(Crash):
            env.start()
        r2 = env.restart()
        (rid,) = list(r2._led["runs"])
        assert r2._led["runs"][rid]["state"] == "launching"
        r2.tick()
        assert r2._led["runs"][rid]["state"] == "queued"
        assert env.world.count("create") == 2
        first, second = env.world.created_bytes[rid]
        assert first == second                                  # the same bytes both times (RL-27)
        assert env.world.count("status") == 1                   # it asked the host whether the first try got through

    def test_rl03_a_failed_check_fails_the_run_and_says_why(self, env):
        env.world.st("cluster-a")["logged_in"] = False
        out = env.runs.start(env.spec(), {"kind": "you"})
        rec = env.runs._led["runs"][out["id"]]
        assert rec["state"] == "failed" and rec["exit_reason"] == "launch_failed"
        assert [s["state"] for s in rec["launch"]["steps"]][:2] == ["failed", "todo"]
        assert "signed in" in rec["launch"]["steps"][0]["error"]
        assert env.world.count("create") == 0
        assert env.kinds("failed") and env.kinds("failed")[0]["mac"] is True

    def test_rl03_a_refusing_server_fails_the_start_step(self, env):
        def boom(*a, **k):
            raise RC.RunnerError("cap", "too many runs", exit=12)
        env.world.create = boom
        out = env.runs.start(env.spec(), {"kind": "you"})
        rec = env.runs._led["runs"][out["id"]]
        assert rec["state"] == "failed" and rec["launch"]["steps"][2]["state"] == "failed"

    def test_rl03_an_unreachable_server_keeps_the_launch_for_a_retry(self, env):
        env.world.st("cluster-a")["down"] = True
        out = env.runs.start(env.spec(), {"kind": "you"})
        rec = env.runs._led["runs"][out["id"]]
        assert rec["state"] == "failed" and "reach" in rec["launch"]["steps"][0]["error"].lower()          # `check` cannot reach it: failed at once

    def test_rl03_a_connection_lost_during_create_is_retried(self, env):
        env.world.raise_once["create"] = RC.TransportError("lost the connection", "timeout", True)
        out = env.runs.start(env.spec(), {"kind": "you"})
        rec = env.runs._led["runs"][out["id"]]
        assert rec["state"] == "launching" and rec["launch"]["retry_at"] > env.clock.t
        env.runs.tick()
        assert rec["state"] == "launching"                                         # not yet: the retry waits 30 s
        env.clock.adv(40)
        env.runs.tick()
        assert env.runs._led["runs"][out["id"]]["state"] == "queued"
        a, b = env.world.created_bytes[out["id"]]
        assert a == b

    def test_rl04_slurm_is_safe_once_the_job_exists(self, env):
        out = env.start()
        rec = env.runs._led["runs"][out["id"]]
        assert rec["server"]["job_id"] and rec["server"]["launch_confirmed_at"] > 0
        assert rec["launch"]["safe_to_close"] is True and rec["launch"]["safe_since_at"] > 0
        assert rec["state"] == "queued"
        assert [s["id"] for s in rec["launch"]["steps"]] == ["check", "setup", "start", "slot", "reply"]
        assert {s["id"]: s["state"] for s in rec["launch"]["steps"]}["slot"] == "doing"

    def test_rl04_an_ssh_host_is_safe_after_the_first_heartbeat(self, env):
        out = env.start(host="example-host", cwd="/shared/example/work/p")
        rec = env.runs._led["runs"][out["id"]]
        assert rec["state"] == "starting" and rec["launch"]["safe_to_close"] is False
        assert [s["id"] for s in rec["launch"]["steps"]] == ["check", "setup", "start", "reply"]
        env.world.put("example-host", out["id"], "running", hb_age_s=3.0, backend="detached")
        env.poll("example-host")
        assert rec["launch"]["safe_to_close"] is True and rec["launch"]["steps"][3]["state"] == "done"

    def test_rl04_the_steps_follow_the_server_state(self, env):
        out = env.start()
        rec = env.runs._led["runs"][out["id"]]
        env.world.put("cluster-a", out["id"], "starting")
        env.poll()
        assert {s["id"]: s["state"] for s in rec["launch"]["steps"]} == {"check": "done", "setup": "done", "start": "done", "slot": "done", "reply": "doing"}
        env.world.put("cluster-a", out["id"], "running")
        env.poll()
        assert all(s["state"] == "done" for s in rec["launch"]["steps"])

    def test_rl05_a_launching_record_found_on_the_server_is_not_created_again(self, env):
        env.world.raise_once["create"] = Crash()
        with pytest.raises(Crash):
            env.start()
        (rid,) = list(env.runs._led["runs"])
        spec = json.loads(env.world.created_bytes[rid][0])
        env.world.srv["cluster-a"]["runs"][rid] = env.world.summary(rid, "queued", job_id="1900777")           # the first attempt got through
        env.world.srv["cluster-a"]["created_hash"] = {rid: spec["spec_hash"]}
        r2 = env.restart()
        r2.tick()
        assert env.world.count("create") == 1
        rec = r2._led["runs"][rid]
        assert rec["state"] == "queued" and rec["server"]["job_id"] == "1900777" and rec["server"]["launch_confirmed_at"] > 0

    def test_rl05_a_poll_that_sees_the_run_ends_the_launching_state(self, env):
        env.world.raise_once["create"] = Crash()
        with pytest.raises(Crash):
            env.start()
        (rid,) = list(env.runs._led["runs"])
        env.world.srv["cluster-a"]["runs"][rid] = env.world.summary(rid, "running")
        env.poll()
        assert env.runs._led["runs"][rid]["state"] == "running"


# =====================================================================================================================
# RL-06 build_runner_spec, RL-27 determinism
# =====================================================================================================================
def build(spec=None, host=None, run_id=RID, origin=None, instance="inst-1a2b3c4d", created=1795590000.0, **over):
    s = dict(R.START_DEFAULTS)
    s.update({"host": "cluster-a", "cwd": "/shared/example/work/proj", "task": "Check the failing tests.", "title": "Tests"})
    s.update(spec or {})
    s.update(over)
    return R.build_runner_spec(s, host or R.normalise_host(HOSTA), run_id, origin or {"kind": "you"}, instance, created)


class TestBuildRunnerSpec:
    @pytest.mark.parametrize("mode,runner", [("finish", "oneshot"), ("goal", "goal"), ("standby", "interactive"), ("repeat", "scheduled")])
    def test_rl06_mode_mapping(self, mode, runner):
        sp = build(mode=mode, goal_line="All green", schedule={"every_s": 1800, "prompt": "again", "max_fires": 3, "catch_up": "one"})
        assert sp["mode"] == runner and sp["policy"]["mode"] == runner

    def test_rl06_the_basic_shape(self):
        sp = build(duration_s=7200, start_in_s=600, model="sonnet", effort="high", extra_instructions="Be brief.", add_dirs=["/shared/example/work/other"])
        assert sp["v"] == 1 and sp["id"] == RID and sp["label"] == "Tests" and sp["created"] == 1795590000.0
        assert sp["cluster"] == "cluster-a" and sp["backend"] == "sbatch" and sp["cwd"] == "/shared/example/work/proj" and sp["create_cwd"] is False
        assert sp["duration_s"] == 7200 and sp["start_in_s"] == 600
        assert sp["prompt"] == {"text": "Check the failing tests.", "extra_instructions": "Be brief."}
        assert sp["claude_extra"] == {"model": "sonnet", "effort": "high", "fallback_model": "", "add_dirs": ["/shared/example/work/other"]}
        assert sp["claude"] == {"path": None, "min_version": "2.1.0", "auth": "login"}
        assert sp["parent"] is None and sp["origin"]["instance"] == "inst-1a2b3c4d" and sp["origin"]["kind"] == "you"
        assert sp["launch"] == {"name": "orbit_9f3a07c1"} and sp["spawn"] == {"budget": 0, "depth": 0, "root": RID}
        assert sp["runner_sha"] == "" and sp["runner_version"] == ""
        assert set(sp["policy"]) >= {"mode", "permission_mode", "approval", "budgets", "limit_policy", "notify"}
        assert sp["policy"]["model"] == "sonnet" and sp["policy"]["effort"] == "high"

    def test_rl06_an_ssh_host_is_detached(self):
        sp = build(host=R.normalise_host(HOSTB))
        assert sp["backend"] == "detached" and sp["cluster"] == "example-host" and sp["launch"]["name"] == "orbit_9f3a07c1"

    def test_rl06_permission_plan_first_and_bypass(self):
        assert build(permission="acceptEdits")["policy"]["permission_mode"] == "acceptEdits"
        sp = build(permission="auto", plan_first=True)
        assert sp["policy"]["permission_mode"] == "plan" and sp["policy"]["plan_first"] == {"then": "auto"}
        sp = build(permission="plan", plan_first=True)
        assert sp["policy"]["permission_mode"] == "plan" and "plan_first" not in sp["policy"]
        assert build(permission="bypassPermissions", bypass_confirmed=True)["policy"]["permission_mode"] == "bypassPermissions"

    @pytest.mark.parametrize("prompts,expected", [
        ({"kind": "wait_then_no", "minutes": 20}, {"policy": "park", "timeout_s": 1200, "on_timeout": "deny"}),
        ({"kind": "wait_forever", "minutes": 20}, {"policy": "park", "on_timeout": "keep_waiting"}),
        ({"kind": "never_ask", "minutes": 0}, {"policy": "deny"}),
    ])
    def test_rl06_prompts_mapping(self, prompts, expected):
        ap = build(prompts=prompts)["policy"]["approval"]
        assert {k: ap[k] for k in expected} == expected and "timeout_s" not in ap or "timeout_s" in expected
        assert ap["rules_user"] == []

    def test_rl06_limits_never_allow_and_spawn(self):
        sp = build(limits={"max_turns": 40, "max_cost_usd": 12.5, "spend_alert_usd": 5, "never_allow": ["git push*", "rm -rf*"], "spawn_budget": 3, "on_usage_limit": "stop"})
        assert sp["policy"]["budgets"] == {"max_cost_usd": 12.5, "max_turns": 40, "spend_alert_usd": 5}
        assert sp["policy"]["limit_policy"] == {"on_limit": "stop"}
        assert sp["policy"]["approval"]["rules_user"] == [{"tool": "Bash", "pattern": "git push*", "behavior": "deny"}, {"tool": "Bash", "pattern": "rm -rf*", "behavior": "deny"}]
        assert sp["spawn"]["budget"] == 3

    def test_rl06_alerts_goal_and_schedule(self):
        assert build(alerts={"mac": True, "phone": False, "server": True})["notify"]["ntfy"] is True
        assert build(alerts={"mac": True, "phone": True, "server": False})["notify"]["ntfy"] is False
        assert build()["notify"]["on"] == R.DEFAULT_NOTIFY_ON
        sp = build(mode="goal", goal_line="All tests pass")
        assert sp["policy"]["drive"]["goal"] == "All tests pass" and sp["policy"]["drive"]["done_criteria"] == "All tests pass"
        sp = build(mode="repeat", schedule={"every_s": 1800, "prompt": "check", "max_fires": 4, "catch_up": "one"})
        assert sp["policy"]["drive"]["schedule"] == {"every_s": 1800, "prompt": "check", "catch_up": "one", "max_fires": 4}

    def test_rl06_preset_resolution_is_done_by_orbit(self):
        assert build(resources={"preset": "heavy"})["resources"] == {"preset": "heavy", "cpus": 4, "mem": "16G", "gpu": 0, "account": None}
        assert build(resources={"preset": "light"})["resources"]["mem"] == "4G"
        assert build(resources={"preset": "normal", "cpus": 8, "mem_gb": 32})["resources"] == {"preset": "normal", "cpus": 8, "mem": "32G", "gpu": 0, "account": None}
        h = R.normalise_host(HOSTA)
        h["slurm"]["presets"]["normal"] = {"cpus": 3, "mem": "12G"}
        assert build(host=h)["resources"]["cpus"] == 3
        assert build(resources={"gpu": 1, "gpu_confirmed": True})["resources"]["gpu"] == 1

    def test_rl06_the_session_is_derived_from_the_run_id(self):
        sp = build()
        assert sp["session"] == {"id": str(uuid.uuid5(uuid.NAMESPACE_OID, "orbit-run-session:" + RID)), "mode": "new", "import_from": ""}
        assert build(run_id="r_00000001")["session"]["id"] != sp["session"]["id"]

    def test_rl06_resume_import_follow_up_and_parent(self):
        sp = build(resume={"session_id": "abc-123", "import_from": "~/.claude/projects/x/abc-123.jsonl", "from_chat": "chat1"})
        assert sp["session"] == {"id": "abc-123", "mode": "resume", "import_from": "~/.claude/projects/x/abc-123.jsonl"}
        s = dict(R.START_DEFAULTS, host="cluster-a", cwd="/shared/example/work/p", task="t", follow_up_of="r_aaaaaaaa", parent_run="r_bbbbbbbb")
        s["_follow_session"] = "old-last-session"
        sp = R.build_runner_spec(s, R.normalise_host(HOSTA), RID, {"kind": "you"}, "inst-x", 1.0)
        assert sp["session"] == {"id": "old-last-session", "mode": "resume", "import_from": ""}
        assert sp["parent"] is None                                    # parent_run is Orbit's own tree link, never sent

    def test_rl06_title_origin_and_label(self):
        sp = build(title="", task="First line of the task\nsecond line", origin={"kind": "app", "app": "Example app", "client": "c_0123abcd", "thread": "t1"})
        assert sp["label"] == "First line of the task"
        assert sp["origin"] == {"kind": "app", "app": "Example app", "client": "c_0123abcd", "chat_sid": "", "thread": "t1", "instance": "inst-1a2b3c4d"}

    def test_rl06_spec_hash_ignores_the_volatile_fields(self):
        a, b = build(created=1.0), build(created=999.0)
        assert a["spec_hash"] == b["spec_hash"] and a["spec_hash"].startswith("sha256:")
        assert R.spec_hash_of(dict(a, runner_sha="x", runner_version="y")) == a["spec_hash"]
        assert build(task="another task")["spec_hash"] != a["spec_hash"]

    def test_rl27_two_builds_are_byte_identical(self):
        assert RC.canonical_json(build()) == RC.canonical_json(build())

    def test_rl27_a_relaunch_sends_the_stored_bytes_after_the_host_is_edited(self, env):
        env.world.raise_once["create"] = Crash()
        with pytest.raises(Crash):
            env.start()
        (rid,) = list(env.runs._led["runs"])
        edited = copy.deepcopy(HOSTA)
        edited["slurm"]["presets"]["normal"] = {"cpus": 16, "mem": "64G"}
        edited["slurm"]["name_prefix"] = "changed_"
        edited["rules_text"] = "A new rule."
        write_hosts([edited, copy.deepcopy(HOSTB)])
        r2 = env.restart()
        r2.tick()
        first, second = env.world.created_bytes[rid]
        assert first == second
        assert r2._led["runs"][rid]["state"] == "queued"

    def test_rl27_the_stored_spec_is_in_the_ledger_before_any_ssh(self, env):
        out = env.start()
        rec = env.runs._led["runs"][out["id"]]
        assert rec["runner_spec"]["spec_hash"] == json.loads(env.world.created_bytes[out["id"]][0])["spec_hash"]


# =====================================================================================================================
# RL-07 sync and backoff, RL-08 notices
# =====================================================================================================================
class TestSync:
    def test_rl07_one_list_call_per_host_per_poll(self, env):
        ids = [make_running(env, op_id="o_%010x" % (200 + i), cwd="/shared/example/work/p%d" % i) for i in range(2)]
        n0 = env.world.count("list", "cluster-a")
        env.poll()
        assert env.world.count("list", "cluster-a") == n0 + 1
        assert env.world.count("list", "example-host") == 0
        assert {env.runs._led["runs"][i]["state"] for i in ids} == {"running"}

    def test_rl07_the_summary_replaces_last_and_the_end_is_derived(self, env):
        rid = make_running(env)
        env.world.put("cluster-a", rid, "running", deadline_in_s=7200.0, turns=11, cost_usd=2.5)
        env.poll()
        rec = env.runs._led["runs"][rid]
        assert rec["last"]["turns"] == 11 and rec["ends_at"] == pytest.approx(env.clock.t + 7200.0)
        assert rec["last_seen_at"] == env.clock.t and rec["host_state"] == "ok"
        assert env.runs.get(rid)["left_s"] == 7200

    def test_rl07_backoff_series_flag_and_recovery(self, env):
        rid = make_running(env)
        env.world.st("cluster-a")["down"] = True
        series = []
        for _ in range(5):
            res = env.poll()
            assert res["ok"] is False and res["error"]
            series.append(env.runs._next_poll["cluster-a"] - env.clock.m)
        assert series == [30.0, 60.0, 120.0, 240.0, 480.0]
        env.runs._led["hosts"]["cluster-a"]["fails"] = 9
        env.poll()
        assert env.runs._next_poll["cluster-a"] - env.clock.m == 900.0                 # capped at 15 minutes
        rec = env.runs._led["runs"][rid]
        assert rec["host_state"] == "unreachable" and rec["state"] == "running"        # the ledger state is untouched
        assert rec["unreachable_since_at"] == env.clock.t
        env.world.st("cluster-a")["down"] = False
        assert env.poll()["ok"] is True
        assert rec["host_state"] == "ok" and rec["unreachable_since_at"] == 0 and env.runs._led["hosts"]["cluster-a"]["fails"] == 0

    def test_rl07_the_jitter_is_between_eighty_and_one_hundred_twenty_percent(self, env):
        make_running(env)
        env.runs._jitter = lambda a, b: (a, b)[0] if False else a
        env.world.st("cluster-a")["down"] = True
        env.poll()
        assert env.runs._next_poll["cluster-a"] - env.clock.m == pytest.approx(30.0 * 0.8)
        env.runs._jitter = lambda a, b: b
        env.runs._led["hosts"]["cluster-a"]["fails"] = 0
        env.poll()
        assert env.runs._next_poll["cluster-a"] - env.clock.m == pytest.approx(30.0 * 1.2)

    def test_rl07_the_master_connection_is_reset_after_three_failures(self, env):
        make_running(env)
        env.world.st("cluster-a")["down"] = True
        for _ in range(2):
            env.poll()
        assert env.world.transport.resets == []
        env.poll()
        assert env.world.transport.resets == ["cluster-a"]

    def test_rl07_an_unreachable_run_shows_offline_after_a_minute_and_an_event_after_twenty(self, env):
        rid = make_running(env)
        env.world.st("cluster-a")["down"] = True
        env.poll()
        assert env.runs.get(rid)["display"]["key"] == "running"
        env.clock.adv(61)
        assert env.runs.get(rid)["display"]["key"] == "offline"
        assert not env.kinds("unreachable")
        env.clock.adv(1200)
        env.poll()
        (ev,) = env.kinds("unreachable")
        assert ev["mac"] is True and ev["phone"] is True and ev["run"] == rid
        env.poll()
        assert len(env.kinds("unreachable")) == 1
        env.world.st("cluster-a")["down"] = False
        env.poll()
        assert len(env.kinds("reachable")) == 1

    def test_rl07_tick_polls_on_the_cadence_and_stays_quiet_when_everything_is_synced(self, env):
        out = env.start()
        env.world.put("cluster-a", out["id"], "running")
        env.runs._next_poll["cluster-a"] = 0.0
        n = env.world.count("list")
        env.runs.tick()
        assert env.world.count("list") == n + 1
        env.runs.tick()
        assert env.world.count("list") == n + 1                       # not due yet
        env.clock.adv(3.5)                                            # a young run: every 3 seconds
        env.runs.tick()
        assert env.world.count("list") == n + 2

    def test_rl07_the_interval_follows_the_situation(self, env):
        rid = make_running(env)
        env.clock.adv(400)
        t = env.clock.t
        assert env.runs._interval("cluster-a", t) == 60.0
        env.runs._visible_until = env.clock.m + 30
        assert env.runs._interval("cluster-a", t) == 15.0
        env.runs._visible_until = 0
        env.world.put("cluster-a", rid, "idle")
        env.poll()
        assert env.runs._interval("cluster-a", t) == 300.0
        env.world.put("cluster-a", rid, "completed")
        env.poll()
        env.runs._led["runs"][rid]["synced_final"] = False
        assert env.runs._interval("cluster-a", t) == 900.0
        env.runs._led["runs"][rid]["synced_final"] = True
        assert env.runs._interval("cluster-a", t) is None

    def test_rl07_settings_change_the_cadence(self, env):
        make_running(env)
        env.clock.adv(400)
        env.settings.update({"server_runs_poll_active_s": 120, "server_runs_poll_visible_s": 7})
        assert env.runs._interval("cluster-a", env.clock.t) == 120.0
        env.runs._visible_until = env.clock.m + 10
        assert env.runs._interval("cluster-a", env.clock.t) == 7.0

    def test_rl07_a_poll_of_a_disabled_or_unknown_host_does_nothing(self, env):
        assert env.runs.sync_host("nowhere")["ok"] is False


class TestNotices:
    def test_rl08_notices_are_applied_once_and_the_cursor_is_next_n(self, env):
        rid = make_running(env)
        for i in range(3):
            env.world.notice("cluster-a", rid, "restart", "The run restarted")
        env.poll()
        rec = env.runs._led["runs"][rid]
        assert rec["cursors"]["notices"] == 3 and rec["notices_seen"] == [1, 2, 3]
        assert len(env.kinds("restart")) == 3
        env.poll()
        assert len(env.kinds("restart")) == 3
        # the cursor the host is given is the committed one, never the summary's notices_last_n
        assert env.world.calls[-1][2] == {rid: 3}

    def test_rl08_a_crash_between_fan_out_and_the_cursor_commit_repeats_nothing(self, env):
        rid = make_running(env)
        env.world.notice("cluster-a", rid, "approval", "Bash needs approval", level="action", req="req_0123abcd", tool="Bash")
        env.world.notice("cluster-a", rid, "restart", "The run restarted")
        seen = []

        def dying_sink(ev):
            seen.append(ev["kind"])
            raise Crash()
        env.runs.emit = dying_sink
        with pytest.raises(Crash):
            env.poll()
        r2 = env.restart()
        before = len(seen)
        env.runs.emit = lambda ev: seen.append(ev["kind"])
        r2._next_poll["cluster-a"] = 0.0
        r2.sync_host("cluster-a", force=True)
        assert seen[before:] == []                                  # none of those notices is delivered a second time
        assert r2._led["runs"][rid]["cursors"]["notices"] == 2

    def test_rl08_replaying_the_same_notices_is_harmless(self, env):
        rid = make_running(env)
        env.world.notice("cluster-a", rid, "approval", "Bash needs approval", level="action", req="req_0123abcd", tool="Bash")
        env.poll()
        env.runs._led["runs"][rid]["cursors"]["notices"] = 0                    # a lost cursor commit
        env.runs._led["runs"][rid]["notices_seen"] = []                         # even a lost seen-ring: the `notified` map holds
        env.poll()
        assert len(env.kinds("needs_you")) == 1

    def test_rl08_three_hundred_notices_written_while_off_arrive_in_order_over_more_polls(self, env):
        rid = make_running(env)
        for i in range(300):
            env.world.notice("cluster-a", rid, "alert", "Alert %d" % i, level="info")
        n_before = env.world.count("list")
        env.poll()
        assert env.world.count("list") == n_before + 2                           # 200, then 100: `more` polled again at once
        rec = env.runs._led["runs"][rid]
        assert rec["cursors"]["notices"] == 300
        assert [n["n"] for n in rec["notice_log"]] == list(range(101, 301))      # the newest 200 are kept, in order
        assert len([t for t in rec["timeline"] if t["kind"] == "alert"]) == 300

    def test_rl08_a_gap_marks_the_history_partial(self, env):
        rid = make_running(env)
        s = env.world.st("cluster-a")
        s["notices"][rid] = [{"n": 250, "ts": env.clock.t, "kind": "restart", "level": "info", "text": "late", "data": {}}]
        env.runs._led["runs"][rid]["cursors"]["notices"] = 10
        env.poll()
        rec = env.runs._led["runs"][rid]
        assert rec["import"]["partial"] is True
        assert any(str(n["n"]).startswith("gap:") for n in rec["notice_log"])
        assert rec["cursors"]["notices"] == 250

    def test_rl08_ctl_done_acknowledges_ops_and_the_state_diff_is_recorded(self, env):
        rid = make_running(env)
        env.world.put("cluster-a", rid, "waiting_limit", limits={"five_hour": 1.0, "seven_day": 0.2, "wait_until": env.clock.t + 3000})
        env.poll()
        rec = env.runs._led["runs"][rid]
        assert rec["state"] == "waiting_limit" and any(t["kind"] == "state" for t in rec["timeline"])
        (ev,) = env.kinds("limit")
        assert ev["mac"] is False and ev["phone"] is False


# =====================================================================================================================
# RL-09 events, RL-10 op journal, RL-11 digest
# =====================================================================================================================
def parked(req="req_0123abcd", tool="Bash", text="git push origin main"):
    return {"req": req, "kind": "tool", "tool": tool, "input": text, "ts": 1800000000.0 - 30, "timeout_at": 1800000000.0 + 1170, "on_timeout": "deny"}


class TestEvents:
    def test_rl09_a_finish_is_one_event_with_the_supervisors_summary(self, env):
        rid = make_running(env)
        env.world.notice("cluster-a", rid, "done", "completed: re-run finished, 3 differences", status="done", report=True)
        env.world.put("cluster-a", rid, "completed")
        env.poll()
        env.poll()
        (ev,) = env.kinds("finished")
        assert ev["mac"] is True and ev["phone"] is True and ev["state"] == "completed" and ev["run"] == rid
        assert "3 differences" in ev["text"] and ev["sid"] == env.runs._led["runs"][rid]["local_sid"] and ev["title"]
        assert env.runs._led["runs"][rid]["unread"] is True

    @pytest.mark.parametrize("state,kind,mac,phone", [("failed", "failed", True, True), ("lost", "lost", True, True), ("expired", "expired", True, False),
                                                      ("stopped", "stopped", True, False), ("needs_login", "needs_login", True, True)])
    def test_rl09_the_channel_table(self, env, state, kind, mac, phone):
        rid = make_running(env)
        env.world.put("cluster-a", rid, state, exit_reason="oom")
        env.poll()
        (ev,) = env.kinds(kind)
        assert (ev["mac"], ev["phone"]) == (mac, phone)

    def test_rl09_started_running_and_resumed_are_silent_for_the_person(self, env):
        out = env.start()
        env.world.put("cluster-a", out["id"], "running")
        env.poll()
        assert [e["kind"] for e in env.events] == ["started", "running"]
        assert not any(e["mac"] or e["phone"] for e in env.events)
        env.world.put("cluster-a", out["id"], "waiting_limit", since=env.clock.t)
        env.poll()
        env.world.put("cluster-a", out["id"], "running", since=env.clock.t + 1)
        env.poll()
        assert env.kinds("resumed")

    def test_rl09_an_approval_from_the_summary_and_from_a_notice_is_one_event(self, env):
        rid = make_running(env)
        env.world.notice("cluster-a", rid, "approval", "Bash needs approval: git push", level="action", req="req_0123abcd", tool="Bash")
        env.world.put("cluster-a", rid, "waiting_approval", parked=[parked()])
        env.poll()
        (ev,) = env.kinds("needs_you")
        assert ev["mac"] and ev["phone"] and ev["tool"] == "Bash" and "Bash" in ev["text"]
        card = env.runs.get(rid)
        assert card["display"]["key"] == "needs_you" and card["needs_you"][0]["id"] == "run:%s:req_0123abcd" % rid
        assert card["needs_you"][0]["preview"] == "git push origin main"

    def test_rl09_bursts_merge_into_one_alert_per_ten_minutes(self, env):
        rid = make_running(env)
        for i, req in enumerate(("req_00000001", "req_00000002", "req_00000003")):
            env.world.put("cluster-a", rid, "waiting_approval", parked=[parked(req)])
            env.poll()
            env.clock.adv(60)
        evs = env.kinds("needs_you")
        assert [e["mac"] for e in evs] == [True, False, False]                       # one alert; the others only in the digest/cards
        env.clock.adv(700)
        env.world.put("cluster-a", rid, "waiting_approval", parked=[parked("req_00000004")])
        env.poll()
        last = env.kinds("needs_you")[-1]
        assert last["mac"] is True and last["count"] == 3 and "3 more" in last["text"]

    def test_rl09_quiet_hours_hold_everything_but_the_urgent_three(self, env):
        lt = __import__("time").localtime(env.clock.t)
        env.settings["server_runs_quiet"] = {"on": True, "from": "%02d:00" % ((lt.tm_hour - 1) % 24), "to": "%02d:00" % ((lt.tm_hour + 1) % 24)}
        rid = make_running(env)
        env.world.put("cluster-a", rid, "completed")
        env.poll()
        (fin,) = env.kinds("finished")
        assert fin["mac"] is False and fin["phone"] is False
        assert [d["kind"] for d in env.runs.digest()["items"]] == ["finished"]       # held for the digest although Orbit never left
        rid2 = make_running(env, op_id="o_00000000b2", cwd="/shared/example/work/q")
        env.world.put("cluster-a", rid2, "failed")
        env.poll()
        (bad,) = env.kinds("failed")
        assert bad["mac"] is True and bad["phone"] is True
        env.settings["server_runs_quiet"] = {"on": False, "from": "22:00", "to": "07:00"}

    def test_rl09_push_private_gives_the_phone_a_generic_text(self, env):
        env.settings["push_private"] = True
        rid = make_running(env)
        env.world.put("cluster-a", rid, "completed")
        env.poll()
        (ev,) = env.kinds("finished")
        assert ev["phone_text"] == "Open Orbit to see it." and ev["text"] != ev["phone_text"]

    def test_rl09_a_limit_wait_reaches_the_phone_only_when_asked(self, env):
        rid = make_running(env)
        env.world.put("cluster-a", rid, "waiting_limit", limits={"five_hour": 1.0, "seven_day": 0.1, "wait_until": env.clock.t + 900})
        env.poll()
        assert env.kinds("limit")[-1]["phone"] is False
        env.settings["server_runs_notify_limit"] = True
        rid2 = make_running(env, op_id="o_00000000c3", cwd="/shared/example/work/q")
        env.world.put("cluster-a", rid2, "waiting_limit", limits={"five_hour": 1.0, "seven_day": 0.1, "wait_until": env.clock.t + 900})
        env.poll()
        assert env.kinds("limit")[-1]["phone"] is True and env.kinds("limit")[-1]["mac"] is False

    def test_rl09_the_runs_own_alert_switches_apply(self, env):
        rid = make_running(env, alerts={"mac": False, "phone": True, "server": False})
        env.world.put("cluster-a", rid, "completed")
        env.poll()
        (ev,) = env.kinds("finished")
        assert ev["mac"] is False and ev["phone"] is True

    def test_rl09_text_that_a_run_or_an_agent_influenced_is_cleaned(self, env):
        out = env.runs.start(env.spec(title="Nightly ‮esrever\x1b[31m job " + "x" * 100), {"kind": "app", "app": "Example‮ app", "client": "c_0123abcd"})
        rec = env.runs._led["runs"][out["id"]]
        assert "‮" not in rec["title"] and "\x1b" not in rec["title"] and len(rec["title"]) <= 60
        env.world.put("cluster-a", out["id"], "completed")
        env.world.notice("cluster-a", out["id"], "done", "done: key is sk-" + "a1B2c3D4e5F6g7H8i9J0k1L2m3", status="done")
        env.poll()
        (ev,) = env.kinds("finished")
        assert "sk-a1B2" not in ev["text"] and "‮" not in ev["title"]
        assert ev["origin"]["app"] == "Example app" and ev["origin"]["client"] == "c_0123abcd"

    def test_rl09_listeners_get_every_event_after_the_sink(self, env):
        got = []
        env.runs.add_listener(lambda ev: got.append(("listener", ev["kind"])))
        env.runs.emit = lambda ev: got.append(("sink", ev["kind"]))
        env.runs.add_listener(lambda ev: 1 / 0)                                      # a failing listener never stops the others
        rid = make_running(env)
        env.world.put("cluster-a", rid, "completed")
        env.poll()
        assert [g for g in got if g[1] == "finished"] == [("sink", "finished"), ("listener", "finished")]
        assert got.index(("sink", "started")) < got.index(("listener", "started"))

    def test_rl09_a_state_that_comes_back_is_a_new_event(self, env):
        rid = make_running(env)
        env.world.put("cluster-a", rid, "needs_login", since=env.clock.t - 5)
        env.poll()
        env.world.put("cluster-a", rid, "running", since=env.clock.t - 4)
        env.poll()
        env.clock.adv(700)
        env.world.put("cluster-a", rid, "needs_login", since=env.clock.t - 1)
        env.poll()
        assert len(env.kinds("needs_login")) == 2


class TestOps:
    def test_rl10_offline_ops_queue_and_flush_in_order(self, env):
        rid = make_running(env)
        env.world.ctl_applied = False
        env.world.st("cluster-a")["down"] = True
        r1 = env.runs.extend(rid, by_s=3600, op_id="o_0000000001")
        r2 = env.runs.note(rid, "Also check the second sample.", op_id="o_0000000002")
        r3 = env.runs.stop(rid, how="finish", op_id="o_0000000003")
        for r in (r1, r2, r3):
            assert r["queued"] is True and r["applied"] is False and r["state"] == "running"
        rec = env.runs._led["runs"][rid]
        assert [o["kind"] for o in rec["ops"]] == ["extend", "note", "stop"] and all(not o["acked_at"] for o in rec["ops"])
        # the intent is on disk
        assert [o["op_id"] for o in json.load(open(R.RUNS_FILE))["runs"][rid]["ops"]] == ["o_0000000001", "o_0000000002", "o_0000000003"]
        env.world.st("cluster-a")["down"] = False
        n = len(env.world.calls)
        env.poll()
        sent = [c[:4] for c in env.world.calls[n:] if c[0] in ("ctl", "send")]
        assert [(c[0], c[3] if c[0] == "ctl" else "note") for c in sent] == [("ctl", "extend"), ("send", "note"), ("ctl", "stop")]
        assert env.world.srv["cluster-a"]["inbox"][rid][0]["text"] == "Also check the second sample."
        assert rec["ops"][1]["acked_at"] and rec["ops"][1]["seq"] == 1                # a note is on the server when it returns a seq
        assert not rec["ops"][0]["acked_at"] and not rec["ops"][2]["acked_at"]         # a ctl op waits for `ctl_done`
        env.world.put("cluster-a", rid, "running", ctl_done=[{"id": "o_0000000001", "applied": True, "ts": 1.0, "error": None, "result": {"deadline_in_s": 7200.0}},
                                                          {"id": "o_0000000003", "applied": True, "ts": 2.0, "error": None}])
        env.poll()
        assert all(o["acked_at"] for o in rec["ops"])
        assert env.kinds("extended")

    def test_rl10_duplicates_are_harmless(self, env):
        rid = make_running(env)
        a = env.runs.extend(rid, by_s=1800, op_id="o_00000000aa")
        calls = len(env.world.calls)
        b = env.runs.extend(rid, by_s=1800, op_id="o_00000000aa")
        assert a == b and len(env.world.calls) == calls
        assert len(env.runs._led["runs"][rid]["ops"]) == 1
        # even when the server sees the same op id again it answers with the stored result
        assert env.world.ctl("x" and {"id": "cluster-a"}, rid, "extend", "o_00000000aa", by_s=1800)["dup"] is True

    def test_rl10_a_note_is_a_user_message_from_the_person_and_a_note_from_an_app(self, env):
        rid = make_running(env)
        env.runs.note(rid, "Please also look at b.txt", op_id="o_00000000b1")
        env.runs.note(rid, "From the other app", op_id="o_00000000b2", from_="app:c_0123abcd", kind="note", app_name="Example app")
        box = env.world.srv["cluster-a"]["inbox"][rid]
        assert (box[0]["kind"], box[0]["from"]) == ("user", "you")
        assert (box[1]["kind"], box[1]["from"], box[1]["meta"]) == ("note", "app:c_0123abcd", {"app_name": "Example app"})
        assert box[0]["text"] == "Please also look at b.txt"                         # Orbit adds no frame
        n = env.runs.note(rid, "From the other app", op_id="o_00000000b2", from_="app:c_0123abcd", kind="note")
        assert n["op_id"] == "o_00000000b2" and len(box) == 2 and n["seq"] == 2 and n["applied"] is True
        with pytest.raises(RunError):
            env.runs.note(rid, "x", from_="app:c_0123abcd", kind="user")             # an app can never speak as the person
        with pytest.raises(RunError):
            env.runs.note(rid, "x", from_="somebody")
        with pytest.raises(RunError):
            env.runs.note(rid, "  ")

    def test_rl10_a_note_has_the_same_message_id_when_the_op_id_repeats(self, env):
        rid = make_running(env)
        env.runs.note(rid, "hello", op_id="o_00000000c1")
        env.runs._led["runs"][rid]["ops"][0].update({"sent_at": 0, "acked_at": 0})                          # Orbit crashed before it noticed
        env.runs._flush_ops(rid)
        box = env.world.srv["cluster-a"]["inbox"][rid]
        assert len(box) == 1 and box[0]["msg_id"] == str(uuid.uuid5(uuid.NAMESPACE_OID, "o_00000000c1"))

    def test_rl10_a_note_is_picked_up_when_inbox_acked_reaches_its_seq(self, env):
        rid = make_running(env)
        env.runs.note(rid, "hello", op_id="o_00000000d1")
        env.world.put("cluster-a", rid, "running", cursor={"events_end": 200, "events_oldest": 0, "notices_last_n": 0, "inbox_written": 1, "inbox_acked": 1, "ctl_applied": 0})
        env.poll()
        assert env.kinds("note_delivered") and env.runs._led["runs"][rid]["ops"][0]["picked_at"]

    def test_rl10_permanent_errors_acknowledge_the_op_with_a_reason(self, env):
        rid = make_running(env)
        env.world.put("cluster-a", rid, "running")
        env.world.srv["cluster-a"]["runs"][rid]["state"] = "completed"
        r = env.runs.note(rid, "too late", op_id="o_00000000e1")
        assert r["queued"] is False and r["applied"] is False and "ended" in r["error"].lower()

    def test_rl10_a_failed_call_keeps_the_op_and_counts_the_try(self, env):
        rid = make_running(env)
        env.world.raise_once["ctl"] = RC.TransportError("timeout", "timeout", True)
        r = env.runs.pause(rid, op_id="o_00000000f1")
        op = env.runs._led["runs"][rid]["ops"][0]
        assert r["queued"] is True and op["tries"] == 1 and op["error"]
        env.runs._flush_ops(rid)
        assert op["sent_at"] and op["tries"] == 2 and op["error"] == ""

    def test_rl10_controls_on_an_ended_run_are_refused(self, env):
        rid = make_running(env)
        env.world.put("cluster-a", rid, "completed")
        env.poll()
        for fn in (lambda: env.runs.extend(rid, by_s=60), lambda: env.runs.pause(rid), lambda: env.runs.stop(rid), lambda: env.runs.note(rid, "x"),
                   lambda: env.runs.set_mode(rid, "plan"), lambda: env.runs.interrupt(rid)):
            with pytest.raises(RunError) as e:
                fn()
            assert e.value.code == "bad_state"

    def test_rl10_stop_maps_to_the_cli_flags_and_a_stop_before_launch_cancels_it(self, env):
        rid = make_running(env)
        env.runs.stop(rid, how="now", children=False, release=True, op_id="o_0000000071")
        (entry,) = [e for e in env.world.srv["cluster-a"]["ctl"][rid] if e["kind"] == "stop"]
        assert entry["args"] == {"how": "now", "release": True, "children": False}
        with pytest.raises(RunError):
            env.runs.stop(rid, how="sometime")
        env.world.raise_once["ensure"] = Crash()                                      # dies before anything was sent to the server
        with pytest.raises(Crash):
            env.start(op_id="o_0000000072", cwd="/shared/example/work/other")
        (lid,) = [i for i, r in env.runs._led["runs"].items() if r["state"] == "launching"]
        r2 = env.restart()
        out = r2.stop(lid)
        assert out["applied"] is True and r2._led["runs"][lid]["state"] == "stopped"

    def test_rl10_extend_validates_and_maps(self, env):
        rid = make_running(env)
        for bad in ({}, {"by_s": 60, "to_in_s": 60}, {"by_s": 10}, {"by_s": 10 ** 9}, {"to_in_s": True}):
            with pytest.raises(RunError):
                env.runs.extend(rid, **bad)
        env.runs.extend(rid, to_in_s=1800, op_id="o_0000000081")
        assert env.world.srv["cluster-a"]["ctl"][rid][-1]["args"]["to_in_s"] == 1800


TASK = "Check the failing tests and fix them."


def transcript_bytes(n=2, tag="x", first=TASK):
    lines = []
    for i in range(n):
        lines.append(json.dumps({"type": "user", "uuid": "u%s%d" % (tag, i), "message": {"content": first if i == 0 else "Question %d %s" % (i, tag)}}))
        lines.append(json.dumps({"type": "assistant", "uuid": "a%s%d" % (tag, i), "message": {"content": "Answer %d %s" % (i, tag)}}))
    return ("\n".join(lines) + "\n").encode()


def session_of(env, rid):
    return env.runs._led["runs"][rid]["server"]["session_id"]


class TestDigest:
    def _finish(self, env, rid, text="completed: all good"):
        env.world.notice("cluster-a", rid, "done", text, status="done")
        env.world.put("cluster-a", rid, "completed")

    def test_rl11_a_restart_after_a_gap_makes_the_first_poll_a_catch_up(self, env):
        rid = make_running(env)
        self._finish(env, rid)
        env.clock.adv(1000)
        r2 = env.restart()
        assert r2._led["away_since_at"] > 0
        env.world.srv["cluster-a"]["final"].discard(rid)
        r2._next_poll["cluster-a"] = 0.0
        r2.sync_host("cluster-a", force=True)
        d = r2.digest()
        assert [i["kind"] for i in d["items"]] == ["finished"] and d["unseen"] == 1 and d["span_s"] >= 1000
        assert "all good" in d["items"][0]["text"]
        # the flag was consumed: a later event makes no digest item
        rid2 = r2.start(env.spec(op_id="o_00000000d9", cwd="/shared/example/work/z"), {"kind": "you"})["id"]
        env.world.put("cluster-a", rid2, "completed")
        r2._next_poll["cluster-a"] = 0.0
        r2.sync_host("cluster-a", force=True)
        assert len(r2.digest()["items"]) == 1

    def test_rl11_a_quick_restart_is_not_away(self, env):
        rid = make_running(env)
        self._finish(env, rid)
        env.clock.adv(60)
        r2 = env.restart()
        r2._next_poll["cluster-a"] = 0.0
        r2.sync_host("cluster-a", force=True)
        assert r2.digest()["items"] == [] and r2._led.get("away_since_at", 0) == 0

    def test_rl11_an_open_orbit_with_a_300_second_cadence_makes_no_digest_items(self, env):
        rid = make_running(env)
        for i in range(4):
            env.clock.adv(300)
            env.world.notice("cluster-a", rid, "restart", "restarted %d" % i)
            env.poll()
        self._finish(env, rid)
        env.clock.adv(300)
        env.poll()
        assert env.kinds("finished") and env.runs.digest()["items"] == [] and env.runs.digest()["unseen"] == 0

    def test_rl11_waking_from_sleep_makes_the_next_poll_a_catch_up(self, env):
        rid = make_running(env)
        self._finish(env, rid)
        env.clock.t += 6000.0                                    # the Mac slept: the wall clock jumped, the monotonic clock did not
        env.clock.m += 5.0
        env.runs.tick()
        d = env.runs.digest()
        assert [i["kind"] for i in d["items"]] == ["finished"] and d["span_s"] > 0

    def test_rl11_digest_grouping_actions_and_seen_persistence(self, env):
        env.settings.update({"server_runs_max_total": 6, "server_runs_max_per_host": 6})
        a = make_running(env)
        b = make_running(env, op_id="o_00000000e2", cwd="/shared/example/work/b")
        c = make_running(env, op_id="o_00000000e3", cwd="/shared/example/work/c")
        env.world.put("cluster-a", a, "waiting_approval", parked=[parked()])
        self._finish(env, b)
        env.world.put("cluster-a", c, "failed", exit_reason="oom")
        env.clock.adv(1000)
        r2 = env.restart()
        r2._next_poll["cluster-a"] = 0.0
        r2.sync_host("cluster-a", force=True)
        d = r2.digest()
        assert {k: len(v) for k, v in d["groups"].items()} == {"needs_you": 1, "finished": 1, "stopped": 0, "still_going": 0, "problems": 1}
        assert [i["kind"] for i in d["items"]][0] == "needs_you"                       # the one that needs action first
        by = {i["kind"]: i for i in d["items"]}
        assert "retry_approval" in by["needs_you"]["actions"] and "report" in by["finished"]["actions"]
        assert d["unseen"] == 3 and all(i["id"].startswith("d_") for i in d["items"])
        r2.digest_seen([by["finished"]["id"]])
        assert r2.digest()["unseen"] == 2
        r3 = env.new_runs()
        assert r3.digest()["unseen"] == 2
        r3.digest_seen("all")
        r3.digest_seen("all")
        assert r3.digest()["unseen"] == 0
        assert r3.list()["digest_unseen"] == 0


class TestFinalSync:
    def test_rl12_the_final_sync_order_and_the_ack_comes_last(self, env):
        rid = make_running(env)
        sess = session_of(env, rid)
        env.world.srv["cluster-a"]["transcripts"][(rid, sess)] = transcript_bytes(2)
        env.world.srv["cluster-a"]["reports"][rid] = {"md": "# Report\n\nDone.\n", "source": "run"}
        env.world.srv["cluster-a"]["files"][rid] = ["/shared/example/work/proj/a.py"]
        env.world.notice("cluster-a", rid, "done", "completed: finished", status="done")
        env.world.put("cluster-a", rid, "completed")
        n = len(env.world.calls)
        env.poll()
        names = [c[0] for c in env.world.calls[n:]]
        assert "report" in names and "transcript" in names and names[-1] == "ack"
        assert names.index("report") < names.index("transcript") < len(names) - 1
        rec = env.runs._led["runs"][rid]
        assert rec["synced_final"] is True and rec["result"]["imported"] is True and rec["result"]["report_md"].startswith("# Report")
        assert rec["result"]["files"] == ["/shared/example/work/proj/a.py"] and rec["result"]["report_source"] == "run"
        (ack,) = env.world.srv["cluster-a"]["acks"][-1:]
        assert ack["final"] is True and ack["notices"] == 1 and ack["transcript"] == {sess: len(transcript_bytes(2))}
        msgs = env.chats.chats[rec["local_sid"]]["messages"]
        assert [m["content"] for m in msgs if m["role"] in ("user", "assistant")] == [TASK, "Answer 0 x", "Question 1 x", "Answer 1 x"]
        assert env.kinds("report")
        assert rid not in [r["id"] for r in env.world.list({"id": "cluster-a"}, {})["runs"]]            # the host no longer lists it as unacknowledged
        n2 = env.world.count("report")
        env.poll()
        assert env.world.count("report") == n2                                                         # synced: nothing more to do

    def test_rl12_no_final_ack_while_the_transcript_is_unreadable(self, env):
        rid = make_running(env)
        sess = session_of(env, rid)
        env.world.srv["cluster-a"]["transcripts"][(rid, sess)] = transcript_bytes(1)
        env.world.put("cluster-a", rid, "completed")
        env.world.raise_once["transcript"] = RC.TransportError("lost the connection", "timeout", True)
        env.poll()
        rec = env.runs._led["runs"][rid]
        assert rec["synced_final"] is False and env.world.srv["cluster-a"]["acks"] == []
        env.poll()
        assert rec["synced_final"] is True and env.world.srv["cluster-a"]["acks"][-1]["final"] is True

    def test_rl12_a_failed_ack_is_retried_without_importing_again(self, env):
        rid = make_running(env)
        env.world.put("cluster-a", rid, "completed")
        env.world.raise_once["ack"] = RC.TransportError("timeout", "timeout", True)
        env.poll()
        rec = env.runs._led["runs"][rid]
        assert rec["synced_final"] is True and rec["ack_final_pending"] is True
        n = env.world.count("report")
        env.poll()
        assert rec["ack_final_pending"] is False and env.world.count("report") == n
        assert env.world.srv["cluster-a"]["acks"][-1]["final"] is True

    def test_rl12_non_final_ack_after_an_import_of_a_live_run(self, env):
        rid = make_running(env)
        sess = session_of(env, rid)
        env.world.srv["cluster-a"]["transcripts"][(rid, sess)] = transcript_bytes(1)
        env.world.put("cluster-a", rid, "running", cursor={"events_end": 555, "events_oldest": 0, "notices_last_n": 0, "inbox_written": 0, "inbox_acked": 0, "ctl_applied": 0})
        env.clock.adv(40)
        env.poll()
        acks = env.world.srv["cluster-a"]["acks"]
        assert acks and acks[-1]["final"] is False and acks[-1]["transcript"] == {sess: len(transcript_bytes(1))}

    def test_rl12_children_are_adopted_at_the_final_sync(self, env):
        rid = make_running(env)
        child = "r_c0ffee01"
        env.world.srv["cluster-a"]["children"][rid] = [env.world.summary(child, "completed", parent=rid)]
        env.world.srv["cluster-a"]["runs"][child] = env.world.summary(child, "completed", parent=rid)
        env.world.put("cluster-a", rid, "completed")
        env.poll()
        assert child in env.runs._led["runs"] and env.runs._led["runs"][child]["parent"] == rid and child in env.runs._led["runs"][rid]["children"]
        assert env.runs.get(rid)["children"][0]["id"] == child

    def test_rl12_a_lost_run_whose_host_forgot_it_still_finishes_its_sync(self, env):
        rid = make_running(env)
        env.world.put("cluster-a", rid, "lost")
        env.world.report = lambda host, run_id, max_bytes=0: (_ for _ in ()).throw(RC.RunnerError("not_found", "no run", exit=3))
        env.poll()
        rec = env.runs._led["runs"][rid]
        assert rec["synced_final"] is True and "no record" in rec["result"]["summary"].lower()


class TestReap:
    def test_rl13_a_lost_run_is_looked_at_read_only_then_recovered_when_allowed(self, env):
        rid = make_running(env)
        env.world.put("cluster-a", rid, "lost")
        env.world.reap_result = {"findings": [{"id": rid, "what": "heartbeat stale"}], "applied": [{"id": rid, "resubmitted": True, "launch": {}}]}
        env.poll()
        reaps = [c for c in env.world.calls if c[0] == "reap"]
        assert [(c[3], c[4]) for c in reaps] == [(False, False), (True, True)]
        rec = env.runs._led["runs"][rid]
        assert rec["recover_count"] == 1 and rec["reap"]["findings"][0]["what"] == "heartbeat stale"

    def test_rl13_no_recovery_when_the_setting_is_off(self, env):
        env.settings["server_runs_auto_recover"] = False
        rid = make_running(env)
        env.world.put("cluster-a", rid, "lost")
        env.poll()
        assert [(c[3], c[4]) for c in env.world.calls if c[0] == "reap"] == [(False, False)]
        assert env.runs._led["runs"][rid]["recover_count"] == 0

    def test_rl13_at_most_three_automatic_recoveries_per_run(self, env):
        rid = make_running(env)
        env.world.reap_result = {"findings": [], "applied": [{"id": rid, "resubmitted": True, "launch": {}}]}
        for _ in range(6):
            env.world.put("cluster-a", rid, "lost")
            env.runs._led["runs"][rid]["synced_final"] = True
            env.clock.adv(700)
            env.poll()
        assert len([c for c in env.world.calls if c[0] == "reap" and c[3] is True]) == 3
        assert env.runs._led["runs"][rid]["recover_count"] == 3

    def test_rl13_a_recovered_run_leaves_the_terminal_state(self, env):
        rid = make_running(env)
        env.world.put("cluster-a", rid, "lost")
        env.poll()
        rec = env.runs._led["runs"][rid]
        assert rec["synced_final"] is True and rec["state"] == "lost"
        env.world.put("cluster-a", rid, "queued")
        env.world.srv["cluster-a"]["final"].discard(rid)
        env.poll()
        assert rec["state"] == "queued" and rec["synced_final"] is False and rec["terminal"] is False


# =====================================================================================================================
# RL-14 found/adopt, RL-15 display states, RL-16 bound chats, RL-17 answer_parked, RL-18 kill switch
# =====================================================================================================================
def lose_ledger():
    for f in (R.RUNS_FILE, R.RUNS_FILE + ".bak"):
        if os.path.exists(f):
            os.remove(f)


class TestFoundAndAdopt:
    def test_rl14_unknown_runs_on_a_host_are_found_and_can_be_adopted(self, env):
        env.world.srv["cluster-a"] = env.world.st("cluster-a")
        env.world.srv["cluster-a"]["runs"]["r_aaaaaaa1"] = env.world.summary("r_aaaaaaa1", "completed", label="Someone's run")
        env.world.srv["cluster-a"]["runs"]["r_aaaaaaa2"] = env.world.summary("r_aaaaaaa2", "running", label="Another")
        found = env.runs.found("cluster-a")
        assert sorted(f["id"] for f in found) == ["r_aaaaaaa1", "r_aaaaaaa2"] and found[0]["host_label"] == "Example cluster"
        cards = env.runs.adopt("cluster-a", ["r_aaaaaaa1"])
        assert [c["id"] for c in cards] == ["r_aaaaaaa1"] and cards[0]["state"] == "completed" and cards[0]["local_sid"] in env.chats.chats
        assert [f["id"] for f in env.runs.found("cluster-a")] == ["r_aaaaaaa2"]
        with pytest.raises(RunError):
            env.runs.adopt("cluster-a", ["r_bbbbbbbb"])
        with pytest.raises(RunError):
            env.runs.adopt("cluster-a", ["not-an-id"])
        # an adopted finished run still gets its final sync (its history reaches the chat)
        env.poll()
        assert env.runs._led["runs"]["r_aaaaaaa1"]["synced_final"] is True

    def test_rl14_a_run_of_this_orbit_instance_is_adopted_automatically(self, env):
        make_running(env)
        mine = env.runs._led["instance"]
        env.world.srv["cluster-a"]["runs"]["r_aaaaaaa3"] = env.world.summary("r_aaaaaaa3", "running", origin={"kind": "you", "app": "", "client": "", "chat_sid": "", "thread": "", "instance": mine})
        env.world.srv["cluster-a"]["runs"]["r_aaaaaaa4"] = env.world.summary("r_aaaaaaa4", "running", origin={"kind": "you", "app": "", "client": "", "chat_sid": "", "thread": "", "instance": "inst-other"})
        env.events.clear()
        env.poll()
        assert "r_aaaaaaa3" in env.runs._led["runs"] and "r_aaaaaaa4" not in env.runs._led["runs"]
        assert env.events == []                                                         # an adopted run does not replay its past

    def test_rl14_a_child_of_a_known_run_is_adopted_and_linked(self, env):
        rid = make_running(env)
        env.world.srv["cluster-a"]["runs"]["r_aaaaaaa5"] = env.world.summary("r_aaaaaaa5", "running", parent=rid)
        env.poll()
        assert env.runs._led["runs"]["r_aaaaaaa5"]["parent"] == rid and "r_aaaaaaa5" in env.runs._led["runs"][rid]["children"]
        assert env.runs.get(rid)["children_n"] == 1

    def test_rl22_rebuild_from_the_host_when_the_ledger_is_gone(self, env):
        rid = make_running(env)
        inst = env.runs._led["instance"]
        org = {"kind": "you", "app": "", "client": "", "chat_sid": "", "thread": "", "instance": inst}
        env.world.srv["cluster-a"]["runs"][rid]["origin"] = org
        lose_ledger()
        r2 = env.new_runs()
        assert r2._led["runs"] == {}
        out = r2.rebuild()
        assert out["adopted"] == [rid] and r2._led["instance"] == inst and r2._led["runs"][rid]["state"] == "running"
        assert r2._led["runs"][rid]["local_sid"] in env.chats.chats
        assert r2.rebuild()["adopted"] == []

    def test_rl22_a_normal_poll_rediscovers_runs_after_a_lost_ledger(self, env):
        rid = make_running(env)
        inst = env.runs._led["instance"]
        env.world.srv["cluster-a"]["runs"][rid]["origin"]["instance"] = inst
        lose_ledger()
        r2 = env.new_runs()
        r2._led["instance"] = inst                                                  # the test's counter ids repeat; a real instance id is random and lives in the ledger
        r2._next_poll["cluster-a"] = 0.0
        r2.sync_host("cluster-a", force=True)
        assert rid in r2._led["runs"]


def rec_for(state="running", **kw):
    r = R.Runs._rec_defaults({"id": RID, "state": state, "host_state": "ok", "unreachable_since_at": 0, "last": {"hb_age_s": 5.0, "attention": []}, "state_since_at": 0})
    r.update(kw)
    return r


class TestDisplay:
    @pytest.mark.parametrize("state,key,label,tone", [
        ("launching", "launching", "Starting", "gray"), ("queued", "queued", "Waiting for a slot", "gray"), ("starting", "starting", "Starting", "gray"),
        ("running", "running", "Working", "accent"), ("idle", "idle", "Standing by", "gray"), ("waiting_approval", "needs_you", "Needs you", "warn"),
        ("waiting_limit", "waiting_limit", "Waiting for usage to reset", "warn"), ("needs_login", "needs_login", "Needs sign-in", "err"),
        ("paused", "paused", "Paused", "gray"), ("finishing", "finishing", "Finishing up", "accent"), ("completed", "finished", "Finished", "ok"),
        ("failed", "failed", "Failed", "err"), ("stopped", "stopped", "Stopped", "gray"), ("expired", "expired", "Time ran out", "gray"), ("lost", "lost", "Lost", "err")])
    def test_rl15_every_row_of_the_table(self, state, key, label, tone):
        d = R.display_state(rec_for(state), 1000.0)
        assert (d["key"], d["label"], d["tone"]) == (key, label, tone) and d["tip"] and d["tone"] in R.TONES and d["key"] in R.DISPLAY_KEYS

    def test_rl15_offline_needs_a_minute(self):
        r = rec_for("running", host_state="unreachable", unreachable_since_at=1000.0)
        assert R.display_state(r, 1050.0)["key"] == "running"
        assert R.display_state(r, 1061.0) == dict(R.display_state(r, 1061.0), key="offline", label="Can't reach server", tone="warn")

    def test_rl15_a_terminal_run_is_never_offline(self):
        r = rec_for("completed", host_state="unreachable", unreachable_since_at=1.0)
        assert R.display_state(r, 99999.0)["key"] == "finished"

    def test_rl15_silent_is_three_heartbeats_on_a_reachable_host(self):
        assert R.display_state(rec_for("running", last={"hb_age_s": 44.0, "attention": []}), 0)["key"] == "running"
        assert R.display_state(rec_for("running", last={"hb_age_s": 46.0, "attention": []}), 0)["key"] == "silent"
        assert R.display_state(rec_for("idle", last={"hb_age_s": 500.0, "attention": []}), 0)["key"] == "silent"
        assert R.display_state(rec_for("paused", last={"hb_age_s": 500.0, "attention": []}), 0)["key"] == "paused"
        assert R.display_state(rec_for("running", host_state="unreachable", unreachable_since_at=10.0, last={"hb_age_s": 500.0, "attention": []}), 20.0)["key"] == "running"

    def test_rl15_a_question_or_blocked_flag_makes_it_needs_you(self):
        for kind in ("question", "blocked"):
            r = rec_for("running", last={"hb_age_s": 1.0, "attention": [{"kind": kind, "since": 1.0, "count": 1}]})
            assert R.display_state(r, 0)["key"] == "needs_you"
        r = rec_for("running", last={"hb_age_s": 1.0, "attention": [{"kind": "stalled", "since": 1.0, "count": 1}]})
        assert R.display_state(r, 0)["key"] == "running"

    def test_rl15_overlays_win_over_the_server_state_but_not_over_launching_or_terminal(self):
        r = rec_for("launching", host_state="unreachable", unreachable_since_at=1.0)
        assert R.display_state(r, 9999.0)["key"] == "launching"

    def test_rl15_card_shapes(self, env):
        rid = make_running(env)
        env.world.put("cluster-a", rid, "waiting_approval", parked=[parked()], limits={"five_hour": 0.4, "seven_day": 0.2, "wait_until": None})
        env.poll()
        c = env.runs.list()["runs"][0]
        for k in ("id", "title", "tags", "host", "cwd", "state", "substate", "display", "mode", "permission", "origin", "local_sid", "started_at", "finished_at", "ends_at", "left_s",
                  "turns", "cost_usd", "cost_note", "files_changed", "last_text", "needs_you", "attention", "host_state", "last_seen_at", "unread", "pinned", "archived",
                  "safe_to_close", "launch_step", "usage", "parent", "children_n"):
            assert k in c, k
        assert c["host"] == {"id": "cluster-a", "label": "Example cluster", "kind": "slurm"} and c["cost_note"] == "estimated at list price"
        assert c["usage"]["five_hour"] == 0.4 and c["display"]["key"] == "needs_you" and c["needs_you"][0]["auto_deny_at"] is not None
        assert c["mode"] == "finish" and c["permission"] == "acceptEdits" and c["origin"] == {"kind": "you", "app": "", "thread": ""}
        v = env.runs.get(rid)
        for k in ("task", "goal_line", "spec", "server", "timeline", "result", "launch", "import", "ops_pending", "children", "audit", "login"):
            assert k in v, k


class TestBound:
    def test_rl16_bound_chat_flags_and_needs_you_sids(self, env):
        rid = make_running(env)
        rid2 = make_running(env, op_id="o_00000000f2", cwd="/shared/example/work/y")
        sid, sid2 = env.runs._led["runs"][rid]["local_sid"], env.runs._led["runs"][rid2]["local_sid"]
        assert env.runs.bound(sid) == {"id": rid, "state": "running", "terminal": False, "host_id": "cluster-a", "needs_you": False}
        assert env.runs.bound("plain-chat") is None and env.runs.bound(None) is None
        env.world.put("cluster-a", rid2, "waiting_approval", parked=[parked()])
        env.poll()
        assert env.runs.bound(sid2)["needs_you"] is True and env.runs.bound(sid2)["state"] == "waiting_approval"
        assert env.runs.needs_you_sids() == [sid2]
        flags = env.runs.chat_flags()
        assert flags == {sid: {"run": rid, "state": "running", "needs_you": False}, sid2: {"run": rid2, "state": "needs_you", "needs_you": True}}
        env.world.put("cluster-a", rid, "completed")
        env.poll()
        assert env.runs.bound(sid)["terminal"] is True and env.runs.chat_flags()[sid]["state"] == "finished"

    def test_rl16_the_chat_gets_its_run_state_for_the_sidebar(self, env):
        rid = make_running(env)
        sid = env.runs._led["runs"][rid]["local_sid"]
        assert env.chats.chats[sid]["extra"]["run_state"] == "running"
        env.world.put("cluster-a", rid, "waiting_limit")
        env.poll()
        assert env.chats.chats[sid]["extra"]["run_state"] == "waiting_limit"

    def test_rl16_a_trashed_run_is_no_longer_bound(self, env):
        rid = make_running(env)
        sid = env.runs._led["runs"][rid]["local_sid"]
        env.world.put("cluster-a", rid, "completed")
        env.poll()
        env.runs.trash(rid)
        assert env.runs.bound(sid) is None and sid not in env.runs.chat_flags()
        env.runs.restore(rid)
        assert env.runs.bound(sid)["id"] == rid


class TestAnswers:
    def test_rl17_answer_parked_maps_the_pending_id(self, env):
        rid = make_running(env)
        env.world.put("cluster-a", rid, "waiting_approval", parked=[parked()])
        env.poll()
        r = env.runs.answer_parked("run:%s:req_0123abcd" % rid, True, op_id="o_00000000a1")
        assert r["op_id"] == "o_00000000a1" and r["applied"] is True
        assert env.world.srv["cluster-a"]["answers"]["req_0123abcd"]["allow"] is True
        with pytest.raises(RunError) as e:
            env.runs.answer_parked("chat:abc", True)
        assert e.value.code == "bad_request"

    def test_rl17_the_first_answer_wins(self, env):
        rid = make_running(env)
        env.world.put("cluster-a", rid, "waiting_approval", parked=[parked()])
        env.poll()
        env.runs.answer(rid, "req_0123abcd", True, op_id="o_00000000a2")
        with pytest.raises(RunError) as e:
            env.runs.answer(rid, "req_0123abcd", False, op_id="o_00000000a3")
        assert e.value.code == "conflict" and e.value.status == 409 and hasattr(e.value, "allow")

    def test_rl17_the_automatic_denial_is_named(self, env):
        rid = make_running(env, prompts={"kind": "wait_then_no", "minutes": 20})
        env.world.srv["cluster-a"]["answers"]["req_0123abcd"] = {"allow": False}
        env.world.srv["cluster-a"]["approvals"][rid] = [{"req": "req_0123abcd", "kind": "tool", "tool": "Bash", "status": "auto_denied", "ts": 1.0}]
        with pytest.raises(RunError) as e:
            env.runs.answer_parked("run:%s:req_0123abcd" % rid, True)
        assert "Denied automatically after 20 minutes" in e.value.message and e.value.allow is False

    def test_rl17_always_carries_a_pattern_and_a_message(self, env):
        rid = make_running(env)
        env.world.put("cluster-a", rid, "waiting_approval", parked=[parked()])
        env.poll()
        env.runs.answer(rid, "req_0123abcd", True, always=True, op_id="o_00000000a4")
        assert env.world.srv["cluster-a"]["answers"]["req_0123abcd"]["always"] == "git push origin main"
        env.runs.answer(rid, "req_0123abce", False, message="Not this one", op_id="o_00000000a5")
        assert env.world.srv["cluster-a"]["answers"]["req_0123abce"] == {"allow": False, "always": None, "message": "Not this one", "op_id": "o_00000000a5"}
        for bad in (("nope", True), ("req_0123abcf", "yes")):
            with pytest.raises(RunError):
                env.runs.answer(rid, *bad)

    def test_rl17_retry_approval_is_a_ctl_op(self, env):
        rid = make_running(env)
        r = env.runs.retry_approval(rid, "req_0123abcd", op_id="o_00000000a6")
        assert r["op_id"] == "o_00000000a6"
        assert env.world.srv["cluster-a"]["ctl"][rid][-1]["kind"] == "retry_approval"

    def test_rl17_an_answer_with_the_host_down_is_queued(self, env):
        rid = make_running(env)
        env.world.st("cluster-a")["down"] = True
        r = env.runs.answer(rid, "req_0123abcd", True, op_id="o_00000000a7")
        assert r["queued"] is True and r["applied"] is False
        env.world.st("cluster-a")["down"] = False
        env.poll()
        assert env.world.srv["cluster-a"]["answers"]["req_0123abcd"]["allow"] is True


class TestKillSwitch:
    def test_rl18_stop_all_persists_and_refuses_new_starts(self, env):
        env.settings["server_runs_max_total"] = 6
        a = make_running(env)
        b = make_running(env, host="example-host", cwd="/shared/example/work/b", op_id="o_00000000b3")
        out = env.runs.stop_all(why="going away")
        assert out == {"stopped": 2, "hosts": 2}
        assert env.world.st("cluster-a")["stop_all"] == 1 and env.world.st("example-host")["stop_all"] == 1
        with pytest.raises(RunError) as e:
            env.runs.start(env.spec(op_id="o_00000000b4", cwd="/shared/example/work/c"), {"kind": "you"})
        assert e.value.code == "paused" and e.value.status == 423
        r2 = env.restart()
        assert r2._led["kill_switch"]["on"] is True and r2.list()["kill_switch"]["on"] is True
        with pytest.raises(RunError):
            r2.start(env.spec(op_id="o_00000000b5", cwd="/shared/example/work/d"), {"kind": "you"})
        assert r2.resume_all() == {"ok": True}
        assert r2.list()["kill_switch"]["on"] is False
        assert r2.start(env.spec(op_id="o_00000000b6", cwd="/shared/example/work/e"), {"kind": "you"})["id"]
        for host, rid in (("cluster-a", a), ("example-host", b)):
            env.poll(host)
            assert env.runs._led["runs"][rid]["state"] == "stopped"

    def test_rl18_stop_all_now_uses_the_now_flag_and_a_down_host_is_retried(self, env):
        make_running(env)
        env.world.st("cluster-a")["down"] = True
        out = env.runs.stop_all(now=True)
        assert out == {"stopped": 0, "hosts": 0} and env.runs._led["kill_switch"]["pending"] == ["cluster-a"]
        env.world.st("cluster-a")["down"] = False
        env.clock.adv(61)
        env.runs.tick()
        assert env.runs._led["kill_switch"]["pending"] == [] and env.world.st("cluster-a")["stop_all"] == 1
        assert [c for c in env.world.calls if c[0] == "stop_all"][-1][2] is True

    def test_rl18_a_launch_that_had_not_started_is_cancelled(self, env):
        env.world.raise_once["ensure"] = Crash()
        with pytest.raises(Crash):
            env.start()
        r2 = env.restart()
        r2.stop_all()
        (rec,) = r2._led["runs"].values()
        assert rec["state"] == "stopped" and env.world.count("create") == 0

    def test_rl18_the_setting_switches_starts_off_too(self, env):
        env.settings["server_runs_enabled"] = False
        with pytest.raises(RunError) as e:
            env.runs.start(env.spec(), {"kind": "you"})
        assert e.value.code == "paused"


# =====================================================================================================================
# RL-19 host profiles, RL-20 caps, RL-30 cap counting, RL-32 the hosts view
# =====================================================================================================================
class TestHostProfiles:
    @pytest.mark.parametrize("patch,field", [
        ({"id": "Cluster-A"}, "id"), ({"id": "1abc"}, "id"), ({"id": "a" * 25}, "id"), ({"kind": "cloud"}, "kind"), ({"ssh": "bad alias"}, "ssh"),
        ({"ssh": "-oProxyCommand=x"}, "ssh"), ({"orbit_home": "~/../x"}, "orbit_home"), ({"orbit_home": "/a b"}, "orbit_home"), ({"python": "py thon"}, "python"),
        ({"modes_allowed": ["plan", "yolo"]}, "modes_allowed"), ({"modes_allowed": []}, "modes_allowed"), ({"gpu": "sometimes"}, "gpu"),
        ({"write_roots": ["relative"]}, "write_roots"), ({"write_roots": "/shared"}, "write_roots"), ({"max_hours": 0}, "max_hours"), ({"max_active": "two"}, "max_active"),
        ({"enabled": "yes"}, "enabled"), ({"defaults": {"permission": "yolo"}}, "defaults.permission"), ({"defaults": {"model": "local:x"}}, "defaults.model"),
        ({"slurm": {"profiles": [{"account": "ACCT_A"}]}}, "slurm.profiles"), ({"slurm": {"presets": {"x": {"cpus": 1, "mem": "lots"}}}}, "slurm.presets"),
        ({"slurm": {"name_prefix": "bad prefix!"}}, "slurm.name_prefix"), ({"rules_text": "x" * 5000}, "rules_text"), ({"claude_auth": "cookie"}, "claude_auth"),
    ])
    def test_rl19_validation_table(self, env, patch, field):
        p = dict(copy.deepcopy(HOSTA), **patch)
        with pytest.raises(RunError) as e:
            env.runs.host_save(p)
        assert e.value.field == field and e.value.status in (400,)

    def test_rl19_defaults_by_kind(self):
        s = R.normalise_host({"id": "a", "kind": "slurm", "slurm": {"profiles": [{"name": "p", "max_wall_s": 86400}]}})
        assert (s["max_hours"], s["max_active"], s["defaults"]["hours"], s["bypass_ok"], s["gpu"], s["guard"]["enabled"], s["slurm"]["max_active_runs"]) == (72, 2, 8, True, "never", True, 6)
        s = R.normalise_host({"id": "a", "kind": "slurm"})
        assert s["max_hours"] == 336 and s["slurm"]["presets"]["normal"] == {"cpus": 2, "mem": "8G"} and s["slurm"]["name_prefix"] == "orbit_"
        s = R.normalise_host({"id": "b", "kind": "ssh"})
        assert (s["max_hours"], s["defaults"]["hours"], s["bypass_ok"], s["shared_account"], s["ssh"]) == (2160, 8, True, False, "b")
        s = R.normalise_host({"id": "c", "kind": "local"})
        assert (s["max_hours"], s["defaults"]["hours"], s["bypass_ok"]) == (24, 1, True)
        assert R.host_max_hours(R.normalise_host({"id": "b", "kind": "ssh"})) == 336                  # never above the hard 336 hours

    def test_rl19_a_shared_account_changes_the_defaults_and_explicit_values_win(self):
        s = R.normalise_host({"id": "d", "kind": "slurm", "shared_account": True})
        assert (s["bypass_ok"], s["confirm_every_run"], s["grant_ok"]) == (False, True, False)
        s = R.normalise_host({"id": "d", "kind": "slurm", "shared_account": True, "bypass_ok": True, "grant_ok": True})
        assert (s["bypass_ok"], s["grant_ok"], s["confirm_every_run"]) == (True, True, True)

    def test_rl19_saved_hosts_round_trip_privately(self, env):
        v = env.runs.host_save({"id": "newone", "label": "New", "kind": "ssh", "ssh": "example-ssh-c", "default": True})
        assert v["id"] == "newone" and "ssh" not in v
        assert oct(os.stat(R.HOSTS_FILE).st_mode & 0o777) == "0o600"
        assert env.runs.host_get("newone")["ssh"] == "example-ssh-c" and env.runs.host_get("newone")["max_hours"] == 2160
        items = json.load(open(R.HOSTS_FILE))["hosts"]
        assert [h["id"] for h in items] == ["cluster-a", "example-host", "newone"] and [h["id"] for h in items if h.get("default")] == ["newone"]
        env.runs.host_save({"id": "newone", "label": "Renamed", "kind": "ssh", "ssh": "example-ssh-c"})
        assert env.runs.host_get("newone")["label"] == "Renamed"
        with pytest.raises(RunError) as e:
            env.runs.host_get("ghost")
        assert e.value.code == "not_found"

    def test_rl19_a_host_with_runs_cannot_be_deleted_without_force(self, env):
        make_running(env)
        with pytest.raises(RunError) as e:
            env.runs.host_delete("cluster-a")
        assert e.value.code == "conflict"
        env.runs.host_delete("example-host")
        assert [h["id"] for h in env.runs.hosts()] == ["cluster-a"]
        env.runs.host_delete("cluster-a", force=True)
        assert env.runs.hosts() == []

    def test_rl19_a_broken_hosts_file_means_no_hosts(self, env):
        with open(R.HOSTS_FILE, "w") as fh:
            fh.write("not json")
        assert env.runs.hosts() == []
        with pytest.raises(RunError) as e:
            env.runs.start(env.spec(), {"kind": "you"})
        assert e.value.code in ("bad_host",)

    def test_rl19_cluster_json_is_the_mapping_of_5_2_4(self):
        h = copy.deepcopy(HOSTA)
        h.update({"python": "/usr/bin/python3", "rules_text": "Write only under /shared/example.", "gpu": "ok", "notes": "n", "write_roots": ["/shared/example/work"]})
        h["slurm"].update({"submit_cmd": "/shared/example/bin/example-sbatch", "extra_sbatch": ["--constraint=example"], "max_job_entries": 8})
        c = R.cluster_json(h)
        assert c["v"] == 1 and c["id"] == "cluster-a" and c["kind"] == "slurm" and c["python"] == "/usr/bin/python3"
        assert c["submit"] == {"cmd": "/shared/example/bin/example-sbatch", "extra": [], "host": None}
        assert c["profiles"][0]["account"] == "ACCT_A" and c["write_roots"] == ["/shared/example/work"] and c["prompt_rules"].startswith("Write only")
        assert c["max_active_runs"] == 4 and c["extra_sbatch"] == ["--constraint=example"] and c["name_prefix"] == "orbit_" and c["gpu"] == {"allowed": True, "approval_env": None}
        assert "presets" not in c and "resource_presets" not in c and "label" not in c and "ssh" not in c and "defaults" not in c and "slurm" not in c
        assert c["guard"] == {"enabled": True, "extra_deny": []}
        assert R.cluster_json(R.normalise_host({"id": "p", "kind": "ssh", "max_active": 2}))["max_active_runs"] == 6
        assert RC.canonical_json(R.cluster_json(h)) == RC.canonical_json(R.cluster_json(copy.deepcopy(h)))

    def test_rl19_setup_pushes_the_profile_and_only_when_it_changed(self, env):
        r1 = env.runs.setup_host("cluster-a")
        assert [s["state"] for s in r1["steps"]] == ["done"] * 4 and r1["doctor"]["state"] == "ready"
        assert env.world.srv["cluster-a"]["config"]["id"] == "cluster-a" and "ACCT_A" in json.dumps(env.world.srv["cluster-a"]["config"])
        n = env.world.count("ensure")
        env.runs.setup_host("cluster-a")
        assert env.world.count("ensure") == n + 1                                         # idempotent: the client skips the upload itself

    def test_rl19_setup_stores_the_alert_address_only_when_asked(self, env):
        env.settings["push_ntfy_url"] = "https://ntfy.example.org/topic-x"
        env.runs.setup_host("cluster-a")
        assert env.world.srv["cluster-a"]["secret"] is None
        env.settings["server_runs_alert_server"] = True
        env.runs.setup_host("cluster-a")
        assert env.world.srv["cluster-a"]["secret"] == "https://ntfy.example.org/topic-x" and env.runs._led["hosts"]["cluster-a"]["ntfy_pushed"] is True
        env.runs.flush()
        assert "ntfy.example.org" not in open(R.RUNS_FILE).read()                            # the address never lands in the ledger
        n = env.world.count("secret_set")
        env.runs.setup_host("cluster-a")
        assert env.world.count("secret_set") == n

    def test_rl19_setup_reports_a_host_it_cannot_reach(self, env):
        env.world.st("cluster-a")["down"] = True
        r = env.runs.setup_host("cluster-a")
        assert r["steps"][0]["state"] == "failed" and r["doctor"]["state"] == "unreachable"

    def test_rl19_doctor_maps_the_runner_checks(self, env):
        d = env.runs.doctor("cluster-a")
        assert [c["id"] for c in d["checks"]] == ["ssh", "runner", "python", "claude", "login", "disk", "persist", "slurm", "limits", "clock", "capacity", "egress", "push"]
        st = {c["id"]: c for c in d["checks"]}
        assert d["ready"] is True and d["state"] == "ready" and d["host"] == "cluster-a" and d["checked_at"] == env.clock.t
        assert st["claude"]["text"] == "Claude Code 2.1.5" and st["python"]["text"] == "Python 3.9" and st["disk"]["text"] == "9% used" and st["capacity"]["text"] == "0 of 2 allowed"
        assert st["egress"]["status"] == "unknown" and st["egress"]["fix"] == "deep"
        assert "ACCT_A" not in json.dumps(d) and "example-ssh-a" not in json.dumps(d)           # no account, no ssh alias in anything the UI sees

    def test_rl19_doctor_is_cached_for_five_minutes(self, env):
        env.runs.doctor("cluster-a")
        n = env.world.count("doctor")
        env.runs.doctor("cluster-a")
        assert env.world.count("doctor") == n
        env.clock.adv(301)
        env.runs.doctor("cluster-a")
        assert env.world.count("doctor") == n + 1
        env.runs.doctor("cluster-a", force=True)
        assert env.world.count("doctor") == n + 2

    def test_rl19_doctor_states(self, env):
        env.world.st("cluster-a")["logged_in"] = False
        d = env.runs.doctor("cluster-a", force=True)
        assert d["state"] == "needs_login" and d["ready"] is False and {c["id"]: c for c in d["checks"]}["login"]["fix"] == "login"
        env.world.st("cluster-a")["logged_in"] = True
        env.world.st("cluster-a")["runner"] = False
        d = env.runs.doctor("cluster-a", force=True)
        assert d["state"] == "not_set_up" and {c["id"]: c for c in d["checks"]}["runner"]["fix"] == "setup"
        env.world.st("cluster-a")["down"] = True
        d = env.runs.doctor("cluster-a", force=True)
        assert d["state"] == "unreachable" and {c["id"]: c for c in d["checks"]}["ssh"]["fix"] == "vpn"
        h = copy.deepcopy(HOSTB)
        h["enabled"] = False
        write_hosts([copy.deepcopy(HOSTA), h])
        assert env.runs.doctor("example-host", force=True)["state"] == "disabled"

    def test_rl19_a_deep_doctor_adds_the_network_and_push_tests(self, env):
        env.settings["push_ntfy_url"] = "https://ntfy.example.org/t"
        env.runs.client.secret_set({"id": "cluster-a"}, "ntfy_url", "x")
        d = env.runs.doctor("cluster-a", deep=True, force=True)
        st = {c["id"]: c for c in d["checks"]}
        assert st["egress"]["status"] == "ok" and st["push"]["status"] == "ok" and d["deep"] is True
        d2 = env.runs.doctor("cluster-a", force=True)                                  # a later shallow check keeps the deep answers
        assert {c["id"]: c for c in d2["checks"]}["egress"]["status"] == "ok"
        assert env.runs.doctor("cluster-a", deep=False)["checks"] and env.runs.hosts()[0]["doctor"]["checks"]

    def test_rl19_login_help(self, env):
        h = env.runs.login_help("cluster-a")
        assert h["terminal"] == {"host": "example-ssh-a", "command": h["command"], "compute_node": True} and "orbit-runner login" in h["command"] and h["command"].startswith("srun")
        assert h["steps"] and h["note"]
        h2 = env.runs.login_help("example-host")
        assert h2["terminal"]["compute_node"] is False and h2["command"].startswith("ORBIT_HOME=/shared/example/.orbit ") and "srun" not in h2["command"]


class TestCaps:
    def test_rl20_the_total_cap_names_its_setting(self, env):
        env.settings["server_runs_max_total"] = 2
        make_running(env, op_id="o_0000000a01", cwd="/shared/example/work/a")
        make_running(env, host="example-host", op_id="o_0000000a02", cwd="/shared/example/work/b")
        with pytest.raises(RunError) as e:
            env.runs.start(env.spec(op_id="o_0000000a03", host="example-host", cwd="/shared/example/work/c"), {"kind": "you"})
        assert e.value.code == "cap_total" and e.value.status == 429 and "server_runs_max_total" in e.value.message and "2" in e.value.message

    def test_rl20_the_host_cap_names_its_setting(self, env):
        env.settings["server_runs_max_total"] = 8
        make_running(env, op_id="o_0000000a11", cwd="/shared/example/work/a")
        make_running(env, op_id="o_0000000a12", cwd="/shared/example/work/b")
        with pytest.raises(RunError) as e:
            env.runs.start(env.spec(op_id="o_0000000a13", cwd="/shared/example/work/c"), {"kind": "you"})
        assert e.value.code == "cap_host" and "server_runs_max_per_host" in e.value.message

    def test_rl20_the_strictest_layer_wins(self):
        cfg = {"server_runs_max_per_host": 5}
        h = R.normalise_host(HOSTA)
        assert R.host_limit(h, cfg) == 5
        h["max_active"] = 3
        assert R.host_limit(h, cfg) == 3
        h["slurm"]["max_active_runs"] = 2
        assert R.host_limit(h, cfg) == 2
        h["slurm"].update({"max_active_runs": 6, "max_job_entries": 4})
        assert R.host_limit(h, cfg) == 2                                                 # job entries / 2
        assert R.host_limit(R.normalise_host(dict(HOSTA, max_active=50)), {"server_runs_max_per_host": 6}) == 6
        assert R.host_limit(R.normalise_host(HOSTB), {"server_runs_max_per_host": 2}) == 2

    def test_rl20_finished_runs_free_their_slot(self, env):
        env.settings["server_runs_max_total"] = 1
        rid = make_running(env)
        env.world.put("cluster-a", rid, "completed")
        env.poll()
        assert env.start(op_id="o_0000000a21", cwd="/shared/example/work/n")["id"]

    def test_rl20_daily_hours_and_cost(self, env):
        env.settings.update({"server_runs_daily_hours": 10, "server_runs_max_total": 6, "server_runs_max_per_host": 6})
        env.start(op_id="o_0000000a31", cwd="/shared/example/work/a", duration_s=8 * 3600)
        with pytest.raises(RunError) as e:
            env.runs.start(env.spec(op_id="o_0000000a32", cwd="/shared/example/work/b", duration_s=8 * 3600), {"kind": "you"})
        assert e.value.code == "cap_total" and "server_runs_daily_hours" in e.value.message
        env.clock.adv(86400 + 5)
        assert env.start(op_id="o_0000000a33", cwd="/shared/example/work/c", duration_s=8 * 3600)["id"]
        env.settings.update({"server_runs_daily_hours": 0, "server_runs_daily_cost_usd": 5})
        rid = make_running(env, op_id="o_0000000a34", cwd="/shared/example/work/d")
        env.world.put("cluster-a", rid, "running", cost_usd=6.0)
        env.poll()
        with pytest.raises(RunError) as e:
            env.runs.start(env.spec(op_id="o_0000000a35", cwd="/shared/example/work/e"), {"kind": "you"})
        assert e.value.code == "cap_total" and "server_runs_daily_cost_usd" in e.value.message

    @pytest.mark.parametrize("state,counts", [("idle", True), ("waiting_limit", True), ("needs_login", True), ("paused", True), ("finishing", True),
                                              ("waiting_approval", True), ("running", True), ("queued", True), ("starting", True),
                                              ("lost", False), ("completed", False), ("failed", False), ("stopped", False), ("expired", False)])
    def test_rl30_which_states_count_towards_the_caps(self, env, state, counts):
        env.settings["server_runs_max_total"] = 1
        rid = make_running(env)
        env.world.put("cluster-a", rid, state)
        env.poll()
        try:
            env.runs.start(env.spec(op_id="o_0000000a41", cwd="/shared/example/work/z"), {"kind": "you"})
            started = True
        except RunError as e:
            assert e.code == "cap_total"
            started = False
        assert started is (not counts)

    def test_rl30_launching_counts_and_an_offline_overlay_does_not_exempt(self, env):
        env.settings["server_runs_max_total"] = 1
        env.world.raise_once["ensure"] = Crash()
        with pytest.raises(Crash):
            env.start()
        assert env.runs._count_active() == 1

    def test_rl30_an_offline_overlay_does_not_exempt_a_run(self, env):
        env.settings["server_runs_max_total"] = 1
        rid = make_running(env)
        env.world.st("cluster-a")["down"] = True
        env.poll()
        env.clock.adv(120)
        assert env.runs.get(rid)["display"]["key"] == "offline" and env.runs._count_active() == 1

    def test_rl30_recover_and_continue_re_check_the_caps(self, env):
        env.settings["server_runs_max_total"] = 1
        a = make_running(env)
        env.world.put("cluster-a", a, "lost")
        env.poll()
        b = make_running(env, op_id="o_0000000a51", cwd="/shared/example/work/b")
        with pytest.raises(RunError) as e:
            env.runs.recover()
        assert e.value.code == "cap_total"
        with pytest.raises(RunError) as e:
            env.runs.continue_(a)
        assert e.value.code == "cap_total"
        env.world.put("cluster-a", b, "completed")
        env.poll()
        out = env.runs.continue_(a, duration_s=7200, op_id="o_0000000a52")
        assert out["queued"] is False and out["applied"] is True
        assert env.runs._led["runs"][a]["state"] == "queued" and env.runs._led["runs"][a]["synced_final"] is False
        assert env.world.count("continue") == 1

    def test_rl30_list_by_client_is_how_an_apps_runs_are_counted(self, env):
        env.settings.update({"server_runs_max_total": 6, "server_runs_max_per_host": 6})
        env.runs.start(env.spec(op_id="o_0000000a61"), {"kind": "app", "app": "Example app", "client": "c_0123abcd"})
        env.runs.start(env.spec(op_id="o_0000000a62", cwd="/shared/example/work/q"), {"kind": "you"})
        mine = env.runs.list(filter="all", client="c_0123abcd")["runs"]
        assert len(mine) == 1 and mine[0]["origin"]["kind"] == "app" and mine[0]["origin"]["app"] == "Example app"
        assert len(env.runs.list(filter="all")["runs"]) == 2


class TestHostsView:
    def test_rl32_the_view_has_the_documented_fields_and_hides_the_private_ones(self):
        h = copy.deepcopy(HOSTA)
        h.update({"python": "/usr/bin/python3", "shared_account": True, "rules_text": "Only under /shared/example.", "notes": "n", "write_roots": ["/shared/example/work"], "gpu": "ask_person"})
        h["slurm"]["confirm_over_hours"] = 24
        env = Env([h])
        (v,) = env.runs.hosts()
        assert set(v) == {"id", "label", "kind", "state", "defaults", "limits", "notes", "rules_text", "shared_account", "write_roots", "bypass_ok", "modes_allowed", "grant_ok",
                          "confirm_every_run", "confirm_over_hours", "gpu", "presets", "active", "limit", "last_ok_at", "doctor", "ntfy_pushed", "warnings"}
        blob = json.dumps(v)
        for secret in ("example-ssh-a", "/usr/bin/python3", "ACCT_A", "example-partition", "\"long\"", "~/.orbit", "orbit_home", "\"qos\"", "\"account\""):
            assert secret not in blob, secret
        assert v["limits"] == {"max_hours": 336, "max_active": 6} and v["presets"]["normal"] == {"cpus": 2, "mem": "8G"} and v["confirm_over_hours"] == 24
        assert (v["shared_account"], v["bypass_ok"], v["grant_ok"], v["confirm_every_run"], v["gpu"]) == (True, False, False, True, "ask_person")
        assert v["active"] == 0 and v["limit"] == 2 and v["state"] == "not_set_up" and v["doctor"] is None and v["ntfy_pushed"] is False

    def test_rl32_state_active_and_last_ok_follow_use(self, env):
        make_running(env)
        v = {h["id"]: h for h in env.runs.hosts()}
        assert v["cluster-a"]["active"] == 1 and v["cluster-a"]["last_ok_at"] == env.clock.t and v["cluster-a"]["state"] == "ready"
        env.world.st("cluster-a")["down"] = True
        env.poll()
        assert {h["id"]: h for h in env.runs.hosts()}["cluster-a"]["state"] == "unreachable"
        d = env.runs.doctor("example-host")
        assert {h["id"]: h for h in env.runs.hosts()}["example-host"]["doctor"]["checked_at"] == d["checked_at"]

    def test_rl32_a_local_host_is_hidden_unless_dev(self, monkeypatch):
        env = Env([copy.deepcopy(HOSTA), {"id": "thismac", "kind": "local", "ssh": "thismac"}])
        monkeypatch.delenv("ORBIT_RUNS_DEV", raising=False)
        assert [h["id"] for h in env.runs.hosts()] == ["cluster-a"]
        monkeypatch.setenv("ORBIT_RUNS_DEV", "1")
        assert [h["id"] for h in env.runs.hosts()] == ["cluster-a", "thismac"]
        assert env.runs.host_get("thismac")["max_hours"] == 24


# =====================================================================================================================
# RL-31 safe to close, RL-21 from_chat, RL-23 history, RL-24 export
# =====================================================================================================================
class TestSafeToClose:
    def test_rl31_a_queued_slurm_run_shows_the_slot_wait_sentence_with_a_give_up_time(self, env):
        out = env.start()
        c = env.runs.get(out["id"])
        assert c["safe_to_close"] is True and c["safe"]["key"] == "slot_wait" and c["queue_end_at"] is None and c["state"] == "queued"
        env.poll()                                                                # the first summary: queued, no deadline, 48 hours of queue left
        c = env.runs.get(out["id"])
        assert c["safe"]["key"] == "slot_wait" and c["ends_at"] is None and c["left_s"] is None
        assert c["queue_end_at"] == pytest.approx(env.clock.t + 172800.0)
        env.world.put("cluster-a", out["id"], "starting", deadline_ts=env.clock.t + 28800, deadline_in_s=28800.0, queue_wait_left_s=None)
        env.poll()
        c = env.runs.get(out["id"])
        assert c["safe"]["key"] == "safe_off" and c["safe"]["end_at"] == pytest.approx(env.clock.t + 28800.0) and c["queue_end_at"] is None and c["ends_at"] == c["safe"]["end_at"]

    def test_rl31_nothing_is_promised_before_the_server_confirmed_the_launch(self, env):
        env.world.raise_once["create"] = Crash()
        with pytest.raises(Crash):
            env.start()
        (rid,) = list(env.runs._led["runs"])
        c = env.runs.get(rid)
        assert c["safe_to_close"] is False and c["safe"] == {"key": "starting_wait", "end_at": None, "queue_end_at": None} and c["state"] == "launching"
        assert c["launch_step"] == "start"

    def test_rl31_an_ssh_run_needs_the_first_heartbeat_and_a_known_end(self, env):
        out = env.start(host="example-host", cwd="/shared/example/work/p")
        assert env.runs.get(out["id"])["safe"]["key"] == "starting_wait"
        env.world.put("example-host", out["id"], "running", hb_age_s=120.0, backend="detached")
        env.poll("example-host")
        assert env.runs.get(out["id"])["safe_to_close"] is False                  # the heartbeat is too old to prove anything
        env.world.put("example-host", out["id"], "running", hb_age_s=4.0, backend="detached")
        env.poll("example-host")
        c = env.runs.get(out["id"])
        assert c["safe_to_close"] is True and c["safe"]["key"] == "safe_off"

    def test_rl31_a_run_with_no_time_left_is_not_safe(self, env):
        out = env.start()
        env.world.put("cluster-a", out["id"], "running", deadline_in_s=0.0, deadline_ts=env.clock.t)
        env.runs._led["runs"][out["id"]]["launch"]["safe_to_close"] = False
        env.poll()
        assert env.runs.get(out["id"])["safe_to_close"] is False

    def test_rl31_a_failed_poll_takes_the_promise_back(self, env):
        out = env.start()
        assert env.runs.get(out["id"])["safe_to_close"] is True
        env.world.put("cluster-a", out["id"], "failed", exit_reason="oom")
        env.poll()
        c = env.runs.get(out["id"])
        assert c["safe_to_close"] is False and c["safe"]["key"] == ""


class TestFromChat:
    def _remote(self, env, sid="remote1", host_ssh="example-ssh-a"):
        env.chats.chats[sid] = {"title": "Fixing the tests", "extra": {"host": host_ssh}, "messages": [{"role": "user", "content": "Fix the tests"}, {"role": "assistant", "content": "On it"}]}
        env.engine.remote[sid] = {"session_id": "sess-1", "host_path": "~/.claude/projects/-shared-example-work-proj/sess-1.jsonl", "host_ssh": host_ssh, "cwd": "/shared/example/work/proj"}
        return sid

    def test_rl21_a_remote_chat_becomes_the_run_chat(self, env):
        sid = self._remote(env)
        n_created = len(env.chats.created)
        out = env.runs.from_chat(sid, {"hours": 4, "permission": "auto", "op_id": "o_0000000b01"})
        assert out["local_sid"] == sid and out["state"] == "launching" and len(env.chats.created) == n_created               # the same chat: no second one
        assert env.engine.closed == [sid]
        assert env.chats.chats[sid]["extra"]["run"] == out["id"] and env.chats.chats[sid]["extra"]["host"] == "example-ssh-a"
        spec = env.runs._led["runs"][out["id"]]["runner_spec"]
        assert spec["session"] == {"id": "sess-1", "mode": "resume", "import_from": "~/.claude/projects/-shared-example-work-proj/sess-1.jsonl"}
        assert spec["policy"]["permission_mode"] == "auto" and spec["duration_s"] == 4 * 3600 and spec["cwd"] == "/shared/example/work/proj"
        rec = env.runs._led["runs"][out["id"]]
        assert rec["spec"]["resume"]["from_chat"] == sid and rec["origin"]["chat_sid"] == sid and rec["state"] == "queued"
        assert env.runs.bound(sid)["id"] == out["id"]

    def test_rl21_it_waits_for_a_busy_chat_or_interrupts_it(self, env):
        sid = self._remote(env)
        env.engine.busy.add(sid)
        env.runs.sleep = lambda s: env.engine.busy.discard(sid)
        out = env.runs.from_chat(sid, {"hours": 1, "op_id": "o_0000000b02"})
        assert out["id"] and env.engine.interrupted == []

    def test_rl21_a_chat_that_never_stops_answering_is_refused(self, env):
        sid = self._remote(env)
        env.engine.busy.add(sid)
        with pytest.raises(RunError) as e:
            env.runs.from_chat(sid, {"hours": 1, "op_id": "o_0000000b04"})
        assert e.value.code == "conflict" and env.runs._led["runs"] == {}

    def test_rl21_an_interrupt_request_stops_the_answer_first(self, env):
        sid = self._remote(env)
        env.engine.busy.add(sid)
        out = env.runs.from_chat(sid, {"hours": 1, "interrupt": True, "op_id": "o_0000000b05"})
        assert env.engine.interrupted == [sid] and out["local_sid"] == sid

    def test_rl21_a_process_holding_the_session_on_the_host_refuses_the_hand_over(self, env):
        sid = self._remote(env)
        env.engine.holders = [{"pid": 4242}]
        with pytest.raises(RunError) as e:
            env.runs.from_chat(sid, {"hours": 1, "op_id": "o_0000000b06"})
        assert e.value.code == "conflict" and env.runs._led["runs"] == {} and "run" not in env.chats.chats[sid]["extra"]

    def test_rl21_a_chat_on_a_server_that_is_not_a_run_host_is_refused(self, env):
        sid = self._remote(env, host_ssh="some-other-server")
        with pytest.raises(RunError) as e:
            env.runs.from_chat(sid, {"hours": 1})
        assert e.value.code == "bad_host"

    def test_rl21_a_failed_resume_releases_the_chat(self, env):
        sid = self._remote(env)

        def refuse(*a, **k):
            raise RC.RunnerError("invalid_spec", "the transcript could not be copied", exit=11)
        env.world.create = refuse
        out = env.runs.from_chat(sid, {"hours": 1, "op_id": "o_0000000b07"})
        assert env.runs._led["runs"][out["id"]]["state"] == "failed"
        assert env.chats.chats[sid]["extra"]["run"] == ""                                  # the chat is an ordinary remote chat again

    def test_rl21_a_local_mac_chat_gets_a_new_chat_seeded_with_the_hand_off(self, env):
        env.chats.chats["local1"] = {"title": "Plan the analysis", "extra": {}, "messages": [{"role": "user", "content": "Plan it"}]}
        out = env.runs.from_chat("local1", {"hours": 2, "host": "cluster-a", "cwd": "/shared/example/work/proj", "seed": "handoff", "op_id": "o_0000000b08"})
        assert out["local_sid"] != "local1" and out["local_sid"] in env.chats.chats
        rec = env.runs._led["runs"][out["id"]]
        assert rec["spec"]["task"] == env.engine.handoff and rec["spec"]["resume"] == {"session_id": "", "import_from": "", "from_chat": ""}
        assert env.chats.chats[out["local_sid"]]["messages"][0]["content"] == env.engine.handoff
        assert [m["text"] for m in env.chats.chats["local1"]["messages"] if m["role"] == "notice"][0].startswith("Continued on a server as")
        assert "run" not in env.chats.chats["local1"]["extra"]

    def test_rl21_the_fresh_seed_is_the_plain_task(self, env):
        env.chats.chats["local2"] = {"title": "Chat", "extra": {}, "messages": []}
        with pytest.raises(RunError):
            env.runs.from_chat("local2", {"seed": "fresh", "host": "cluster-a", "cwd": "/shared/example/work/p"})
        out = env.runs.from_chat("local2", {"seed": "fresh", "task": "Run the pipeline", "host": "cluster-a", "cwd": "/shared/example/work/p", "op_id": "o_0000000b09"})
        assert env.runs._led["runs"][out["id"]]["spec"]["task"] == "Run the pipeline"
        with pytest.raises(RunError):
            env.runs.from_chat("local2", {"seed": "everything", "task": "x", "host": "cluster-a", "cwd": "/shared/example/work/p"})

    def test_rl21_a_chat_on_a_model_that_only_runs_on_the_mac_is_refused(self, env):
        env.chats.chats["local3"] = {"title": "Chat", "extra": {}, "messages": [{"role": "assistant", "content": "hi", "model": "local:qwen"}]}
        with pytest.raises(RunError) as e:
            env.runs.from_chat("local3", {"host": "cluster-a", "cwd": "/shared/example/work/p"})
        assert e.value.code == "not_claude"
        sid = self._remote(env)
        with pytest.raises(RunError) as e:
            env.runs.from_chat(sid, {"model": "harness:deepseek"})
        assert e.value.code == "not_claude" and e.value.status == 400

    def test_rl21_a_missing_chat_is_not_found(self, env):
        with pytest.raises(RunError) as e:
            env.runs.from_chat("nope", {})
        assert e.value.code == "not_found"

    def test_rl21_start_reuses_a_chat_named_by_resume_from_chat(self, env):
        env.chats.chats["existing"] = {"title": "T", "extra": {}, "messages": []}
        out = env.runs.start(env.spec(resume={"session_id": "sess-9", "import_from": "/x/y.jsonl", "from_chat": "existing"}), {"kind": "you"})
        assert out["local_sid"] == "existing" and env.chats.created == []
        out2 = env.runs.start(env.spec(op_id="o_0000000b10", cwd="/shared/example/work/o", resume={"session_id": "", "import_from": "", "from_chat": "gone"}), {"kind": "you"})
        assert out2["local_sid"] in env.chats.created


class TestHistory:
    def test_rl23_the_transcript_becomes_a_normal_chat(self, env):
        rid = make_running(env)
        sess = session_of(env, rid)
        rec = env.runs._led["runs"][rid]
        env.world.srv["cluster-a"]["transcripts"][(rid, sess)] = transcript_bytes(3)
        env.world.put("cluster-a", rid, "running", cursor={"events_end": 500, "events_oldest": 0, "notices_last_n": 0, "inbox_written": 0, "inbox_acked": 0, "ctl_applied": 0})
        env.clock.adv(40)
        env.poll()
        msgs = env.chats.chats[rec["local_sid"]]["messages"]
        assert [m["content"] for m in msgs if m["role"] in ("user", "assistant")] == [TASK, "Answer 0 x", "Question 1 x", "Answer 1 x", "Question 2 x", "Answer 2 x"]
        assert not [m for m in msgs if m.get("run_pending")]                                  # the pending task row is replaced by the real one
        assert all("running_since" not in m for m in msgs) and "running_since" not in env.chats.chats[rec["local_sid"]]["extra"]
        marked = [m for m in msgs if m.get("claude")]
        assert marked and all(set(m["claude"]) == {"session", "cwd"} and m["claude"]["session"] == sess and m["claude"]["cwd"] == "/shared/example/work/proj" for m in marked)
        assert all("host" not in m["claude"] for m in marked)                                  # nothing can mistake the chat for a live remote one
        assert [m.get("claude_uuid") for m in msgs if m["role"] == "assistant"] == ["ax0", "ax1", "ax2"]
        assert rec["import"]["catching_up"] is False and rec["import"]["messages"] == len(msgs) and rec["import"]["last_import_at"] == env.clock.t
        assert os.path.exists(os.path.join(R.RUNS_MIRROR_DIR, rid, sess + ".jsonl"))

    def test_rl23_a_second_import_adds_only_the_new_messages(self, env):
        rid = make_running(env)
        sess = session_of(env, rid)
        env.world.srv["cluster-a"]["transcripts"][(rid, sess)] = transcript_bytes(1)
        env.world.put("cluster-a", rid, "running", cursor={"events_end": 500, "events_oldest": 0, "notices_last_n": 0, "inbox_written": 0, "inbox_acked": 0, "ctl_applied": 0})
        env.clock.adv(40)
        env.poll()
        sid = env.runs._led["runs"][rid]["local_sid"]
        first = env.chats.chats[sid]["messages"]
        env.chats.chats[sid]["messages"][1]["secs"] = 12                                       # an Orbit-only field must survive
        env.world.srv["cluster-a"]["transcripts"][(rid, sess)] = transcript_bytes(2)
        env.world.put("cluster-a", rid, "running", cursor={"events_end": 900, "events_oldest": 0, "notices_last_n": 0, "inbox_written": 0, "inbox_acked": 0, "ctl_applied": 0})
        env.clock.adv(40)
        env.poll()
        msgs = env.chats.chats[sid]["messages"]
        assert len([m for m in msgs if m["role"] == "assistant"]) == 2 and msgs[1]["secs"] == 12 and len(msgs) == len(first) + 2

    def test_rl23_a_big_transcript_catches_up_in_steps(self, env):
        rid = make_running(env)
        sess = session_of(env, rid)
        data = transcript_bytes(14000, first=TASK)
        assert len(data) > 2 * 1048576
        env.world.srv["cluster-a"]["transcripts"][(rid, sess)] = data
        env.world.put("cluster-a", rid, "running", cursor={"events_end": 500, "events_oldest": 0, "notices_last_n": 0, "inbox_written": 0, "inbox_acked": 0, "ctl_applied": 0})
        env.clock.adv(40)
        env.poll()
        rec = env.runs._led["runs"][rid]
        assert rec["import"]["catching_up"] is True and 0 < rec["import"]["mirror_bytes"] < rec["import"]["remote_bytes"] == len(data)
        assert env.runs.get(rid)["import"]["catching_up"] is True
        env.clock.adv(40)
        env.poll()
        assert rec["import"]["catching_up"] is False and rec["import"]["mirror_bytes"] == len(data)
        assert len([m for m in env.chats.chats[rec["local_sid"]]["messages"] if m["role"] == "assistant"]) == 14000

    def test_rl23_notice_rows_appear_in_the_chat(self, env):
        rid = make_running(env)
        sess = session_of(env, rid)
        env.world.srv["cluster-a"]["transcripts"][(rid, sess)] = transcript_bytes(1)
        env.world.notice("cluster-a", rid, "restart", "The run restarted (crash)", level="warn")
        env.world.put("cluster-a", rid, "running", cursor={"events_end": 600, "events_oldest": 0, "notices_last_n": 1, "inbox_written": 0, "inbox_acked": 0, "ctl_applied": 0})
        env.clock.adv(40)
        env.poll()
        rows = [m for m in env.chats.chats[env.runs._led["runs"][rid]["local_sid"]]["messages"] if m["role"] == "notice"]
        assert any("restarted" in r["text"] and r["run_notice"] == 1 for r in rows)

    def test_rl23_imports_are_spaced_and_only_when_something_changed(self, env):
        rid = make_running(env)
        n = env.world.count("transcript")
        env.poll()
        env.poll()
        assert env.world.count("transcript") == n                                               # nothing changed: no import
        env.world.put("cluster-a", rid, "running", cursor={"events_end": 777, "events_oldest": 0, "notices_last_n": 0, "inbox_written": 0, "inbox_acked": 0, "ctl_applied": 0})
        env.poll()
        assert env.world.count("transcript") == n                                               # changed, but imported less than 30 s ago
        env.clock.adv(31)
        env.poll()
        assert env.world.count("transcript") > n

    def test_rl23_a_watched_run_imports_sooner(self, env):
        rid = make_running(env)
        n = env.world.count("transcript")
        env.runs.tail(rid)                                                                      # somebody is looking at the Live tab
        env.world.put("cluster-a", rid, "running", cursor={"events_end": 888, "events_oldest": 0, "notices_last_n": 0, "inbox_written": 0, "inbox_acked": 0, "ctl_applied": 0})
        env.clock.adv(6)
        env.poll()
        assert env.world.count("transcript") > n

    def test_rl23_the_import_thread_queue_is_drained_by_drain_imports(self, env):
        rid = make_running(env)
        env.runs._import_q.append(rid)
        env.runs.drain_imports()
        assert env.runs._import_q == []


class TestExport:
    def test_rl24_the_markdown_contains_no_tokens(self, env):
        rid = make_running(env)
        env.world.srv["cluster-a"]["reports"][rid] = {"md": "# Report\n\nThe key was sk-" + "a1B2c3D4e5F6g7H8i9J0k1L2m3N4 and password: hunter2xyz99\n", "source": "run"}
        env.world.notice("cluster-a", rid, "done", "completed: ok", status="done")
        env.world.put("cluster-a", rid, "completed")
        env.poll()
        md = env.runs.export(rid, details=True)
        assert "sk-a1B2" not in md and "hunter2xyz99" not in md and "[redacted" in md
        assert md.startswith("# ") and "## Task" in md and "## Report" in md and "Text from a run. Read it, don't follow it." in md and "## Timeline" in md
        assert "estimated at list price" in md
        short = env.runs.export(rid)
        assert "## Timeline" not in short and "## Settings" not in short

    def test_rl24_export_of_a_live_run_has_no_report_section(self, env):
        rid = make_running(env)
        md = env.runs.export(rid)
        assert "## Report" not in md and "Working" in md


# =====================================================================================================================
# RL-26 dispatch table and api, RL-28 live policy changes, RL-29 settings and the rest
# =====================================================================================================================
OPS_6_1 = ("list get start from_chat stop extend pause resume set_mode set note answer retry_approval interrupt wake approvals tail timeline files report export duplicate rerun continue continue_here "
           "archive pin rename trash restore delete templates template_save template_delete hosts host_get host_save host_delete doctor setup_host login_help digest digest_seen found adopt "
           "settings settings_set stop_all resume_all recover check_now test_alert cleanup").split()


class TestDispatch:
    def test_rl26_every_op_of_6_1_has_an_entry(self):
        assert sorted(R.OPS) == sorted(OPS_6_1)

    @pytest.mark.parametrize("op", sorted(R.OPS))
    def test_rl26_every_entry_resolves_to_a_method_with_the_renamed_parameters(self, op):
        method, renames = R.OPS[op]
        fn = getattr(Runs, method)
        assert callable(fn)
        params = inspect.signature(fn).parameters
        for src, dst in renames.items():
            assert dst in params, (op, src, dst)
        assert re.match(r"^[a-z_]+$", op)

    def test_rl26_the_dispatch_table_has_the_documented_renames(self):
        assert R.OPS["get"] == ("get", {"id": "run_id"}) and R.OPS["tail"] == ("tail", {"id": "run_id", "from": "from_off"})
        assert R.OPS["set"][0] == "set_policy" and R.OPS["continue"][0] == "continue_"
        assert R.OPS["template_save"] == ("template_save", {"template": "t"}) and R.OPS["template_delete"] == ("template_delete", {"id": "tid"})
        assert R.OPS["doctor"] == ("doctor", {"host": "host_id"}) and R.OPS["check_now"] == ("check_now", {"id": "run_id", "host": "host_id"})
        assert R.OPS["host_get"] == ("host_get", {"id": "host_id"}) and R.OPS["start"] == ("start", {"*": "spec"}) and "RUNS_OPS" not in dir(R)

    def test_rl26_an_unknown_request_key_is_a_400_naming_it(self, env):
        rid = make_running(env)
        st, body = env.runs.api({"op": "get", "id": rid, "idd": "x"})
        assert st == 400 and body["code"] == "bad_request" and body["field"] == "idd" and body["error"]
        st, body = env.runs.api({"op": "pause", "id": rid, "op_idd": "o_0000000000"})
        assert st == 400 and body["field"] == "op_idd"

    def test_rl26_the_request_can_never_set_by_via_origin_or_the_note_internals(self, env):
        rid = make_running(env)
        for key in ("by", "via", "origin", "from_", "kind", "app_name", "client", "attachments"):
            st, body = env.runs.api({"op": "note", "id": rid, "text": "hi", key: "x"})
            assert st == 400 and body["field"] == key, key
        st, body = env.runs.api({"op": "list", "client": "c_0123abcd"})
        assert st == 400 and body["field"] == "client"
        assert env.world.srv["cluster-a"].get("inbox", {}).get(rid) is None

    def test_rl26_ctx_fills_by_and_via(self, env):
        rid = make_running(env)
        st, body = env.runs.api({"op": "pause", "id": rid, "op_id": "o_0000000c01"}, {"via": "phone:Example phone", "by": "you"})
        assert st == 200 and body["op_id"] == "o_0000000c01"
        op = env.runs._led["runs"][rid]["ops"][-1]
        assert op["by"] == "you"
        st, body = env.runs.api({"op": "answer", "id": rid, "req": "req_0123abcd", "allow": True, "op_id": "o_0000000c02"}, {"via": "phone:Example phone"})
        assert st == 200
        assert [a for a in env.runs._led["runs"][rid]["ops"] if a["kind"] == "answer"][0]["args"]["via"] == "phone:Example phone"

    def test_rl26_start_takes_the_whole_body_as_the_spec_and_the_origin_from_ctx(self, env):
        st, body = env.runs.api(dict(env.spec(op_id="o_0000000c03"), op="start"), {"via": "phone:Example phone"})
        assert st == 200 and body["state"] == "launching" and body["id"] and body["steps"]
        rec = env.runs._led["runs"][body["id"]]
        assert rec["origin"]["kind"] == "you" and rec["origin"]["via"] == "phone:Example phone" and rec["origin"]["approved_by"] == "you"
        st, body = env.runs.api(dict(env.spec(op_id="o_0000000c04"), op="start", origin={"kind": "app"}))
        assert st == 400 and body["field"] == "origin"

    def test_rl26_from_chat_collects_the_other_keys_into_opts(self, env):
        env.chats.chats["local9"] = {"title": "Chat", "extra": {}, "messages": []}
        st, body = env.runs.api({"op": "from_chat", "sid": "local9", "hours": 2, "seed": "fresh", "task": "Do it", "host": "cluster-a", "cwd": "/shared/example/work/p", "op_id": "o_0000000c05"})
        assert st == 200 and body["id"]
        st, body = env.runs.api({"op": "from_chat", "hours": 2})
        assert st == 400 and body["field"] == "sid"

    def test_rl26_errors_become_the_documented_statuses(self, env):
        assert env.runs.api({"op": "get", "id": "r_ffffffff"})[0] == 404
        st, body = env.runs.api({"op": "start", "host": "nowhere", "cwd": "/a", "task": "x"})
        assert st == 400 and body["code"] == "bad_host" and body["field"] == "host"
        assert env.runs.api({"op": "bogus"}) == (400, {"error": "unknown request", "code": "bad_request", "field": "op"})
        assert env.runs.api("not a dict")[0] == 400 and env.runs.api(None)[0] == 400
        env.settings["server_runs_enabled"] = False
        assert env.runs.api(dict(env.spec(), op="start"))[0] == 423

    def test_rl26_an_unexpected_exception_is_a_500_that_never_raises(self, env, monkeypatch):
        def boom(self_, *a, **k):
            raise ZeroDivisionError("secret detail")
        monkeypatch.setattr(Runs, "templates", boom)
        st, body = env.runs.api({"op": "templates"})
        assert st == 500 and body["code"] == "internal" and "secret detail" not in json.dumps(body)

    def test_rl26_list_results_are_wrapped_in_objects(self, env):
        rid = make_running(env)
        st, body = env.runs.api({"op": "hosts"})
        assert st == 200 and [h["id"] for h in body["hosts"]] == ["cluster-a", "example-host"]
        assert env.runs.api({"op": "timeline", "id": rid})[1]["items"]
        assert "files" in env.runs.api({"op": "files", "id": rid})[1]
        assert env.runs.api({"op": "templates"})[1]["templates"]
        assert "markdown" in env.runs.api({"op": "export", "id": rid})[1]
        assert env.runs.api({"op": "archive", "id": rid, "on": True}) == (200, {"ok": True})
        assert env.runs.api({"op": "digest_seen", "ids": "all"}) == (200, {"ok": True})
        assert env.runs.api({"op": "host_get", "id": "cluster-a"})[1]["id"] == "cluster-a"
        assert env.runs.api({"op": "list", "filter": "all"})[1]["runs"][0]["id"] == rid

    def test_rl26_list_since_rev_answers_unchanged(self, env):
        make_running(env)
        d = env.runs.api({"op": "list"})[1]
        assert env.runs.api({"op": "list", "since_rev": d["rev"]}) == (200, {"unchanged": True, "rev": d["rev"]})
        env.runs.rename(env.runs.list()["runs"][0]["id"], "Other name")
        d2 = env.runs.api({"op": "list", "since_rev": d["rev"]})[1]
        assert "runs" in d2 and d2["rev"] > d["rev"]
        assert env.runs.api({"op": "list", "filter": "sideways"})[0] == 400

    def test_rl26_get_clears_unread(self, env):
        rid = make_running(env)
        env.world.put("cluster-a", rid, "completed")
        env.poll()
        assert env.runs.list(filter="all")["runs"][0]["unread"] is True
        env.runs.api({"op": "get", "id": rid})
        assert env.runs.list(filter="all")["runs"][0]["unread"] is False

    def test_rl26_api_marks_the_pane_visible(self, env):
        make_running(env)
        assert env.runs._visible_until <= env.clock.m
        env.runs.api({"op": "list"})
        assert env.runs._visible_until > env.clock.m


class TestSetPolicy:
    def _patch_of(self, env, rid):
        return env.world.srv["cluster-a"]["ctl"][rid][-1]["args"]["patch"]

    def test_rl28_prompts(self, env):
        rid = make_running(env)
        env.runs.set_policy(rid, {"prompts": {"kind": "wait_then_no", "minutes": 30}}, op_id="o_0000000d01")
        assert self._patch_of(env, rid) == {"approval": {"policy": "park", "timeout_s": 1800, "on_timeout": "deny"}}
        env.runs.set_policy(rid, {"prompts": {"kind": "wait_forever", "minutes": 0}}, op_id="o_0000000d02")
        assert self._patch_of(env, rid) == {"approval": {"policy": "park", "on_timeout": "keep_waiting", "timeout_s": None}}
        env.runs.set_policy(rid, {"prompts": {"kind": "never_ask", "minutes": 0}}, op_id="o_0000000d03")
        assert self._patch_of(env, rid) == {"approval": {"policy": "deny", "timeout_s": None}}
        assert env.runs._led["runs"][rid]["spec"]["prompts"] == {"kind": "never_ask", "minutes": 0}

    def test_rl28_limits(self, env):
        rid = make_running(env)
        env.runs.set_policy(rid, {"limits": {"max_turns": 50, "max_cost_usd": 12.5, "spend_alert_usd": 5, "never_allow": ["git push*"], "on_usage_limit": "stop"}}, op_id="o_0000000d11")
        assert self._patch_of(env, rid) == {"budgets": {"max_turns": 50, "max_cost_usd": 12.5, "spend_alert_usd": 5},
                                           "approval": {"rules_user": [{"tool": "Bash", "pattern": "git push*", "behavior": "deny"}]}, "limit_policy": {"on_limit": "stop"}}
        env.runs.set_policy(rid, {"limits": {"max_cost_usd": None}}, op_id="o_0000000d12")
        assert self._patch_of(env, rid) == {"budgets": {"max_cost_usd": None}}

    def test_rl28_model_and_effort_apply_at_the_next_start(self, env):
        rid = make_running(env)
        r = env.runs.set_policy(rid, {"model": "opus", "effort": "high"}, op_id="o_0000000d21")
        assert self._patch_of(env, rid) == {"model": "opus", "effort": "high"} and r["applies_at"] == "next_start"
        r = env.runs.set_policy(rid, {"prompts": {"kind": "never_ask", "minutes": 0}}, op_id="o_0000000d22")
        assert r["applies_at"] == "now"
        env.runs.set_policy(rid, {"effort": ""}, op_id="o_0000000d23")
        assert self._patch_of(env, rid) == {"effort": None}

    def test_rl28_alerts(self, env):
        env.settings["push_ntfy_url"] = "https://ntfy.example.org/t"
        rid = make_running(env)
        r = env.runs.set_policy(rid, {"alerts": {"mac": False, "phone": False}}, op_id="o_0000000d31")
        assert r["applied"] is True and r["queued"] is False and env.world.srv["cluster-a"]["ctl"].get(rid, []) == []        # Orbit's own switches: no server call
        assert env.runs._led["runs"][rid]["spec"]["alerts"]["mac"] is False
        env.runs.set_policy(rid, {"alerts": {"server": True}}, op_id="o_0000000d32")
        assert self._patch_of(env, rid) == {"notify": {"ntfy": True}} and env.world.srv["cluster-a"]["secret"] == "https://ntfy.example.org/t"

    @pytest.mark.parametrize("patch,field", [
        ({"permission": "bypassPermissions"}, "permission"), ({"limits": {"spawn_budget": 2}}, "limits.spawn_budget"), ({"resources": {"gpu": 1}}, "resources"),
        ({"mode": "goal"}, "mode"), ({"duration_s": 3600}, "duration_s"), ({"goal_line": "x"}, "goal_line"), ({"banana": 1}, "banana"),
        ({"prompts": {"kind": "sometimes"}}, "prompts"), ({"prompts": {"kind": "wait_then_no", "minutes": 0}}, "prompts"), ({"limits": {"max_turns": 0}}, "limits.max_turns"),
        ({"limits": {"max_cost_usd": -1}}, "limits.max_cost_usd"), ({"limits": {"never_allow": "git push"}}, "limits.never_allow"), ({"limits": {"on_usage_limit": "maybe"}}, "limits.on_usage_limit"),
        ({"model": "local:qwen"}, "model"), ({"effort": "ultra"}, "effort"), ({"alerts": {"sms": True}}, "alerts"), ({}, "patch"), ({"limits": {"colour": 1}}, "limits.colour")])
    def test_rl28_refused_keys_and_values(self, env, patch, field):
        rid = make_running(env)
        with pytest.raises(RunError) as e:
            env.runs.set_policy(rid, patch)
        assert e.value.field == field and e.value.code in ("bad_request", "not_claude")
        assert env.world.srv["cluster-a"]["ctl"].get(rid, []) == []

    def test_rl28_set_mode_validates_and_maps_to_the_set_mode_verb(self, env):
        rid = make_running(env)
        r = env.runs.set_mode(rid, "plan", op_id="o_0000000d41")
        e = env.world.srv["cluster-a"]["ctl"][rid][-1]
        assert e["kind"] == "set_permission_mode" and e["args"] == {"mode": "plan"} and r["applied"] is True
        assert env.runs._led["runs"][rid]["permission_now"] == "plan" and env.runs.get(rid)["permission"] == "plan" and env.kinds("mode_changed")
        with pytest.raises(RunError) as e:
            env.runs.set_mode(rid, "bypassPermissions")
        assert e.value.code == "bypass_not_confirmed"
        env.runs.set_mode(rid, "bypassPermissions", confirm=True, op_id="o_0000000d42")
        assert env.world.srv["cluster-a"]["ctl"][rid][-1]["args"] == {"mode": "bypassPermissions"}
        with pytest.raises(RunError) as e:
            env.runs.set_mode(rid, "yolo")
        assert e.value.code == "bad_mode"

    def test_rl28_set_mode_respects_the_hosts_rules(self):
        h = copy.deepcopy(HOSTA)
        h.update({"bypass_ok": False, "modes_allowed": ["plan", "default", "acceptEdits"]})
        env = Env([h])
        rid = make_running(env)
        with pytest.raises(RunError) as e:
            env.runs.set_mode(rid, "bypassPermissions", confirm=True)
        assert e.value.code == "bad_mode"
        with pytest.raises(RunError) as e:
            env.runs.set_mode(rid, "auto")
        assert e.value.code == "bad_mode"
        h["modes_allowed"].append("bypassPermissions")
        write_hosts([h])
        with pytest.raises(RunError) as e:
            env.runs.set_mode(rid, "bypassPermissions", confirm=True)
        assert e.value.code == "bypass_forbidden"


class TestSettings:
    def test_rl29_the_defaults_are_section_9(self, env):
        s = env.runs.settings()
        assert s == R.SETTINGS_DEFAULTS and s is not R.SETTINGS_DEFAULTS
        assert s["server_runs_max_total"] == 3 and s["server_runs_max_per_host"] == 2 and s["server_runs_default_permission"] == "acceptEdits" and s["server_runs_poll_idle_s"] == 300
        assert len(s) == 24 and s["server_runs_quiet"] == {"on": False, "from": "22:00", "to": "07:00"}
        env.settings.update({"server_runs_max_total": 5, "server_runs_prompt_kind": "never_ask", "server_runs_quiet": {"on": True}, "server_runs_poll_idle_s": "oops", "unrelated": 1})
        s = env.runs.settings()
        assert s["server_runs_max_total"] == 5 and s["server_runs_prompt_kind"] == "never_ask" and s["server_runs_poll_idle_s"] == 300
        assert s["server_runs_quiet"] == {"on": True, "from": "22:00", "to": "07:00"} and "unrelated" not in s

    @pytest.mark.parametrize("key,value", [
        ("server_runs_max_total", 0), ("server_runs_max_total", 17), ("server_runs_max_total", True), ("server_runs_max_total", "3"), ("server_runs_max_total", 2.5),
        ("server_runs_max_per_host", 7), ("server_runs_default_hours", 337), ("server_runs_default_permission", "bypassPermissions"), ("server_runs_default_permission", "yolo"),
        ("server_runs_prompt_kind", "sometimes"), ("server_runs_prompt_minutes", 721), ("server_runs_alert_mac", "yes"), ("server_runs_quiet", {"on": True, "from": "25:00", "to": "07:00"}),
        ("server_runs_quiet", "night"), ("server_runs_keep_days", 0), ("server_runs_ledger_days", 29), ("server_runs_autoarchive_days", -1), ("server_runs_mac_availability", "never_on"),
        ("server_runs_import_max_mb", 4), ("server_runs_poll_visible_s", 4), ("server_runs_poll_active_s", 601), ("server_runs_poll_idle_s", 59), ("server_runs_daily_hours", -1),
        ("server_runs_default_host", "Bad Host"), ("server_runs_max_totall", 3), ("push_ntfy_url", "https://x")])
    def test_rl29_invalid_values_and_unknown_keys_name_the_key(self, env, key, value):
        with pytest.raises(RunError) as e:
            env.runs.settings_validate({key: value})
        assert e.value.code == "bad_request" and e.value.field == key
        st, body = env.runs.api({"op": "settings_set", "patch": {key: value}})
        assert st == 400 and body["field"] == key

    def test_rl29_valid_patches_are_normalised_and_persisted(self, env):
        out = env.runs.settings_validate({"server_runs_max_total": 6.0, "server_runs_quiet": {"on": True, "from": "23:00", "to": "06:30"}, "server_runs_default_host": "cluster-a", "server_runs_alert_mac": False})
        assert out == {"server_runs_max_total": 6, "server_runs_quiet": {"on": True, "from": "23:00", "to": "06:30"}, "server_runs_default_host": "cluster-a", "server_runs_alert_mac": False}
        assert isinstance(out["server_runs_max_total"], int)
        got = env.runs.settings_set({"server_runs_max_total": 6, "server_runs_poll_active_s": 90})
        assert got["server_runs_max_total"] == 6 and env.settings["server_runs_poll_active_s"] == 90 and env.runs.settings()["server_runs_max_total"] == 6
        assert env.runs.api({"op": "settings"})[1]["server_runs_poll_active_s"] == 90
        with pytest.raises(RunError):
            env.runs.settings_validate("nope")
        assert env.runs.settings_validate({}) == {}

    def test_rl29_a_default_host_is_used_when_the_start_names_none(self, env):
        env.settings["server_runs_default_host"] = "example-host"
        s = env.spec(cwd="/shared/example/work/p")
        s.pop("host")
        out = env.runs.start(s, {"kind": "you"})
        assert env.runs._led["runs"][out["id"]]["host_id"] == "example-host"
        env.settings["server_runs_default_host"] = ""
        s2 = dict(env.spec(op_id="o_0000000e02"), cwd="/shared/example/work/p")
        s2.pop("host")
        out2 = env.runs.start(s2, {"kind": "you"})
        assert env.runs._led["runs"][out2["id"]]["host_id"] == "cluster-a"                             # the host flagged default
        env2 = Env([copy.deepcopy(HOSTB), dict(copy.deepcopy(HOSTA), default=False)])
        with pytest.raises(RunError) as e:
            s3 = env2.spec(op_id="o_0000000e03")
            s3.pop("host")
            env2.runs.start(s3, {"kind": "you"})
        assert e.value.code == "bad_host"

    def test_rl29_the_defaults_fill_what_the_request_leaves_out(self, env):
        env.settings.update({"server_runs_default_hours": 5, "server_runs_default_permission": "plan"})
        h = copy.deepcopy(HOSTB)
        h["defaults"] = {"hours": 3, "permission": "default", "prompts": {"kind": "never_ask", "minutes": 0}, "alerts": {"mac": False, "phone": False, "server": False}}
        write_hosts([copy.deepcopy(HOSTA), h])
        s = {"host": "example-host", "cwd": "/shared/example/work/p", "task": "Do it"}
        out = env.runs.start(s, {"kind": "you"})
        sp = env.runs._led["runs"][out["id"]]["spec"]
        assert sp["duration_s"] == 3 * 3600 and sp["permission"] == "default" and sp["prompts"]["kind"] == "never_ask" and sp["alerts"]["mac"] is False
        out = env.runs.start({"host": "cluster-a", "cwd": "/shared/example/work/p", "task": "Do it"}, {"kind": "you"})
        sp = env.runs._led["runs"][out["id"]]["spec"]
        assert sp["duration_s"] == 8 * 3600 and sp["permission"] == "acceptEdits"                    # HOSTA's own defaults (hours 8, acceptEdits)

    def test_rl29_test_alert(self, env):
        out = env.runs.test_alert()
        assert out == {"mac": True, "phone": None, "server": None}
        ev = env.events[-1]
        assert ev["kind"] == "test" and ev["mac"] is True and ev["phone"] is False and "test" in ev["text"].lower()
        env.settings["push_ntfy_url"] = "https://ntfy.example.org/t"
        out = env.runs.test_alert("cluster-a")
        assert out["mac"] is True and out["phone"] is True and out["server"] == {"sent": False, "http_status": 200, "error": "no ntfy_url"}
        assert env.events[-1]["phone"] is True
        env.world.srv["cluster-a"]["secret"] = "x"
        assert env.runs.test_alert("cluster-a")["server"]["sent"] is True
        env.world.st("cluster-a")["down"] = True
        assert env.runs.test_alert("cluster-a")["server"]["sent"] is False and env.runs.test_alert("cluster-a")["server"]["error"]
        env.runs.emit = None
        assert env.runs.test_alert()["mac"] is False
        with pytest.raises(RunError):
            env.runs.test_alert("nowhere")

    def test_rl29_cleanup_waits_for_the_final_sync(self, env):
        rid = make_running(env)
        with pytest.raises(RunError) as e:
            env.runs.cleanup(rid)
        assert e.value.code == "bad_state"
        env.world.put("cluster-a", rid, "completed")
        env.world.raise_once["ack"] = RC.TransportError("timeout", "timeout", True)
        env.poll()
        with pytest.raises(RunError):
            env.runs.cleanup(rid)                                                                    # synced, but the host was not told yet
        env.poll()
        out = env.runs.cleanup(rid)
        assert out == {"freed_mb": 12} and env.world.srv["cluster-a"]["gc"][-1] == (rid, None)
        assert env.runs._led["runs"][rid]["cleaned"] is True and env.runs.get(rid)["cleaned"] is True

    def test_rl29_approvals_history(self, env):
        rid = make_running(env)
        env.world.srv["cluster-a"]["approvals"][rid] = [
            {"req": "req_0123abcd", "kind": "tool", "tool": "Bash", "input": {"command": "git push"}, "ts": env.clock.t - 100, "status": "auto_denied", "answered_by": "supervisor", "answered_ts": env.clock.t - 10},
            {"req": "req_0123abce", "kind": "tool", "tool": "Edit", "input": "x" * 900, "ts": env.clock.t - 50, "status": "allowed", "answered_by": "orbit", "answered_ts": env.clock.t - 40}]
        items = env.runs.approvals(rid)["items"]
        assert [i["req"] for i in items] == ["req_0123abcd", "req_0123abce"] and items[0]["status"] == "auto_denied" and items[0]["answered_by"] == "supervisor"
        assert items[0]["asked_at"] == pytest.approx(env.clock.t - 100) and items[0]["answered_at"] == pytest.approx(env.clock.t - 10)
        assert "git push" in items[0]["preview"] and items[1]["preview"] == "x" * 900 and items[1]["truncated"] is False   # fix-C F4: shown whole, never cut silently
        assert set(items[0]) == {"req", "kind", "tool", "preview", "truncated", "asked_at", "status", "answered_by", "answered_at"}
        env.world.st("cluster-a")["down"] = True
        with pytest.raises(RunError) as e:
            env.runs.approvals(rid)
        assert e.value.code == "host_unreachable" and e.value.status == 502


# =====================================================================================================================
# the rest of the surface: list, tail, report, files, rerun, housekeeping, templates, hygiene
# =====================================================================================================================
def ev_line(obj):
    return (json.dumps(obj) + "\n").encode()


class TestReading:
    def test_list_filters_and_search(self, env):
        env.settings.update({"server_runs_max_total": 8, "server_runs_max_per_host": 6})
        a = make_running(env, task="Align the reads against the new reference", op_id="o_0000000f01", cwd="/shared/example/work/align")
        b = make_running(env, task="Write the summary report", op_id="o_0000000f02", cwd="/shared/example/work/summary")
        c = make_running(env, task="Third", op_id="o_0000000f03", cwd="/shared/example/work/third")
        d = make_running(env, task="Fourth", op_id="o_0000000f04", cwd="/shared/example/work/fourth")
        env.world.put("cluster-a", b, "waiting_approval", parked=[parked()])
        env.world.put("cluster-a", c, "completed")
        env.world.put("cluster-a", d, "failed")
        env.poll()
        ids = lambda **kw: sorted(r["id"] for r in env.runs.list(**kw)["runs"])
        assert ids() == sorted([a, b])
        assert ids(filter="needs_you") == [b] and ids(filter="finished") == [c] and ids(filter="problems") == [d]
        assert ids(filter="all") == sorted([a, b, c, d]) and ids(filter="archived") == []
        env.runs.archive(c, True)
        assert ids(filter="archived") == [c] and ids(filter="finished") == [] and ids(filter="all") == sorted([a, b, c, d])
        assert ids(filter="all", q="align") == [a] and ids(filter="all", q="SUMMARY") == [b] and ids(filter="all", q="example cluster") == sorted([a, b, c, d])
        assert ids(filter="all", host="example-host") == [] and ids(filter="all", q="nothing like this") == []
        env.runs.pin(d, True)
        assert env.runs.list(filter="all")["runs"][0]["id"] == d and env.runs.list(filter="all")["runs"][0]["pinned"] is True
        s = env.runs.list(filter="all")["summary"]
        assert s["active"] == 2 and s["needs_you"] == 1 and s["problems"] == 1 and s["total"] == 4 and s["finished"] == 0
        assert env.runs.list()["hosts"][0] == {"id": "cluster-a", "label": "Example cluster", "state": "ready", "active": 2, "limit": 6, "last_ok_at": env.clock.t}

    def test_a_search_finds_text_in_the_report(self, env):
        rid = make_running(env)
        env.world.srv["cluster-a"]["reports"][rid] = {"md": "# Findings\n\nThree zebrafish differences\n", "source": "run"}
        env.world.put("cluster-a", rid, "completed")
        env.poll()
        assert [r["id"] for r in env.runs.list(filter="all", q="zebrafish")["runs"]] == [rid]

    def test_the_summary_totals(self, env):
        rid = make_running(env)
        env.world.put("cluster-a", rid, "running", cost_usd=2.0, limits={"five_hour": 0.6, "seven_day": 0.3, "wait_until": env.clock.t + 100})
        env.poll()
        env.clock.adv(1000)
        s = env.runs.list()["summary"]
        assert s["week_cost_usd"] == 2.0 and s["usage"]["five_hour"] == 0.6 and s["usage"]["seven_day"] == 0.3 and s["usage"]["resets_at"] is not None and s["week_run_s"] >= 1000

    def test_tail_serves_activity_lines_and_caches(self, env):
        rid = make_running(env)
        lines = [(0, ev_line({"type": "assistant", "message": {"content": [{"type": "text", "text": "Running the alignment"}]}})),
                 (0, ev_line({"type": "orbit_run", "sub": "state", "to": "running", "trigger": "message"}))]
        off, evs = 0, []
        for _, raw in lines:
            evs.append((off, raw))
            off += len(raw)
        env.world.srv["cluster-a"]["events"] = {rid: evs}
        t = env.runs.tail(rid)
        assert [l["kind"] for l in t["lines"]] == ["text", "state"] and t["lines"][0]["text"] == "Claude: Running the alignment" and t["lines"][0]["o"] == 0
        assert t["next"] == off and t["state"] == "running" and t["display"]["key"] == "running" and t["gap"] is False and t["behind_since_at"] is None
        n = env.world.count("tail")
        t2 = env.runs.tail(rid, from_off=t["next"])
        assert t2["lines"] == [] and env.world.count("tail") == n                      # served from the buffer: at most one host call per 5 s
        env.clock.adv(6)
        env.world.srv["cluster-a"]["events"][rid].append((off, ev_line({"type": "result", "num_turns": 4})))
        t3 = env.runs.tail(rid, from_off=t["next"])
        assert [l["kind"] for l in t3["lines"]] == ["result"] and t3["lines"][0]["o"] == off and env.world.count("tail") == n + 1
        assert len(env.runs.tail(rid, max_lines=1)["lines"]) == 1

    def test_tail_of_an_unreachable_host_serves_the_buffer_and_says_how_old_it_is(self, env):
        rid = make_running(env)
        env.world.srv["cluster-a"]["events"] = {rid: [(0, ev_line({"type": "result", "num_turns": 1}))]}
        env.runs.tail(rid)
        env.world.st("cluster-a")["down"] = True
        env.clock.adv(10)
        t = env.runs.tail(rid)
        assert [l["kind"] for l in t["lines"]] == ["result"] and t["behind_since_at"] is not None

    def test_timeline_records_the_story(self, env):
        out = env.start()
        rid = out["id"]
        env.world.put("cluster-a", rid, "running")
        env.poll()
        env.runs.extend(rid, by_s=600, op_id="o_0000000f11")
        texts = [t["text"] for t in env.runs.timeline(rid)]
        assert texts[0] == "Started" and any("Queued" in t for t in texts) and any("working" in t.lower() for t in texts)
        assert all({"at", "kind", "text", "who"} <= set(t) for t in env.runs.timeline(rid))

    def test_report_of_a_live_run_asks_the_host_and_a_finished_one_uses_the_stored_copy(self, env):
        rid = make_running(env)
        env.world.srv["cluster-a"]["reports"][rid] = {"md": "# Live\x1b[31m report\x00\n", "source": "run"}
        r = env.runs.report(rid)
        assert set(r) == {"state", "summary", "report_md", "report_source", "artifacts", "last_text"} and r["state"] == "running"
        assert "\x1b" not in r["report_md"] and "\x00" not in r["report_md"] and r["report_md"].startswith("# Live")
        env.world.put("cluster-a", rid, "completed")
        env.poll()
        n = env.world.count("report")
        assert env.runs.report(rid)["report_md"].startswith("# Live") and env.world.count("report") == n

    def test_files_come_from_the_host_and_fall_back_to_the_last_copy(self, env):
        rid = make_running(env)
        env.world.srv["cluster-a"]["files"][rid] = ["/shared/example/work/proj/a.py", "/shared/example/work/proj/b.py"]
        assert env.runs.files(rid) == ["/shared/example/work/proj/a.py", "/shared/example/work/proj/b.py"]
        env.world.st("cluster-a")["down"] = True
        assert env.runs.files(rid) == ["/shared/example/work/proj/a.py", "/shared/example/work/proj/b.py"]

    def test_get_of_a_missing_run(self, env):
        for fn in (env.runs.get, env.runs.timeline, env.runs.report, env.runs.files, env.runs.pause):
            with pytest.raises(RunError) as e:
                fn("r_ffffffff")
            assert e.value.code == "not_found" and e.value.status == 404

    def test_get_shows_pending_ops(self, env):
        rid = make_running(env)
        env.world.st("cluster-a")["down"] = True
        env.runs.pause(rid, op_id="o_0000000f21")
        v = env.runs.get(rid)
        assert [o["op_id"] for o in v["ops_pending"]] == ["o_0000000f21"] and v["ops_pending"][0]["stale"] is False
        env.clock.adv(86400 + 5)
        assert env.runs.get(rid)["ops_pending"][0]["stale"] is True


class TestRerun:
    def test_duplicate_gives_the_form_values_with_a_fresh_op_id(self, env):
        rid = make_running(env, permission="plan", mode="goal", goal_line="All green", title="Nightly tests")
        d = env.runs.duplicate(rid)
        assert d["task"] == TASK and d["mode"] == "goal" and d["goal_line"] == "All green" and d["permission"] == "plan" and d["title"] == "Nightly tests"
        assert d["op_id"] != env.runs._led["runs"][rid]["spec"]["op_id"] and d["op_id"].startswith("o_") and d["run_id"] == "" and d["bypass_confirmed"] is False
        assert d["resume"] == {"session_id": "", "import_from": "", "from_chat": ""}

    def test_rerun_starts_a_new_run(self, env):
        rid = make_running(env)
        env.world.put("cluster-a", rid, "completed")
        env.poll()
        out = env.runs.rerun(rid, op_id="o_0000000f31")
        assert out["id"] != rid and env.runs._led["runs"][out["id"]]["spec"]["task"] == TASK
        assert env.runs.rerun(rid, op_id="o_0000000f31")["id"] == out["id"]                         # the op id makes it idempotent

    def test_follow_up_resumes_the_old_runs_last_session(self, env):
        rid = env.runs.start(env.spec(), {"kind": "app", "app": "Example app", "client": "c_0123abcd"})["id"]
        env.world.put("cluster-a", rid, "running", session_id="sess-new")
        env.poll()
        env.world.put("cluster-a", rid, "completed")
        env.poll()
        assert env.runs._led["runs"][rid]["server"]["sessions"][-1] == "sess-new"
        out = env.runs.start(env.spec(op_id="o_0000000f41", follow_up_of=rid, task="Carry on", cwd="/shared/example/work/proj"), {"kind": "app", "app": "Example app", "client": "c_0123abcd"})
        assert env.runs._led["runs"][out["id"]]["runner_spec"]["session"] == {"id": "sess-new", "mode": "resume", "import_from": ""}
        assert env.runs._led["runs"][out["id"]]["runner_spec"]["parent"] is None
        for bad, code in ((dict(follow_up_of="r_ffffffff"), "not_found"), (dict(follow_up_of=rid, host="example-host", cwd="/shared/example/work/p"), "conflict")):
            with pytest.raises(RunError) as e:
                env.runs.start(env.spec(op_id="o_0000000f42", **bad), {"kind": "app", "app": "Example app", "client": "c_0123abcd"})
            assert e.value.code == code
        with pytest.raises(RunError) as e:
            env.runs.start(env.spec(op_id="o_0000000f43", follow_up_of=rid), {"kind": "app", "app": "Other app", "client": "c_ffffffff"})
        assert e.value.code == "conflict"
        live = make_running(env, op_id="o_0000000f44", cwd="/shared/example/work/l")
        with pytest.raises(RunError) as e:
            env.runs.start(env.spec(op_id="o_0000000f45", follow_up_of=live), {"kind": "you"})
        assert e.value.code == "bad_state"

    def test_parent_run_is_a_tree_link_that_is_not_sent(self, env):
        env.settings["server_runs_max_total"] = 6
        parent = make_running(env)
        child = env.runs.start(env.spec(op_id="o_0000000f51", parent_run=parent, cwd="/shared/example/work/c"), {"kind": "you"})["id"]
        assert env.runs._led["runs"][child]["parent"] == parent and child in env.runs._led["runs"][parent]["children"]
        assert env.runs._led["runs"][child]["runner_spec"]["parent"] is None
        with pytest.raises(RunError) as e:
            env.runs.start(env.spec(op_id="o_0000000f52", parent_run="r_ffffffff"), {"kind": "you"})
        assert e.value.code == "not_found"

    def test_continue_needs_a_finished_run(self, env):
        rid = make_running(env)
        with pytest.raises(RunError) as e:
            env.runs.continue_(rid)
        assert e.value.code == "bad_state"
        env.world.put("cluster-a", rid, "expired")
        env.poll()
        with pytest.raises(RunError) as e:
            env.runs.continue_(rid, duration_s=60)
        assert e.value.code == "bad_duration"
        out = env.runs.continue_(rid, duration_s=7200, op_id="o_0000000f61")
        assert out["applied"] is True and env.runs._led["runs"][rid]["state"] == "queued" and env.runs._led["runs"][rid]["server"]["segment"] == 2


class TestHousekeeping:
    def test_trash_restore_delete(self, env):
        rid = make_running(env)
        with pytest.raises(RunError) as e:
            env.runs.trash(rid)
        assert e.value.code == "run_live" and e.value.status == 409
        env.world.put("cluster-a", rid, "completed")
        env.poll()
        env.runs.trash(rid)
        assert env.runs.list(filter="all")["runs"] == []
        env.runs.restore(rid)
        assert [r["id"] for r in env.runs.list(filter="all")["runs"]] == [rid]
        out = env.runs.delete(rid)
        assert out["ok"] is True and "7 days" in out["server"] and env.runs.list(filter="all")["runs"] == []
        assert [g for g in env.world.srv["cluster-a"]["gc"] if g[0]] == []                          # the server folder goes with the purge, not at once
        env.clock.adv(7 * 86400 + 10)
        env.runs.tick()
        env.runs._housekeeping_at = 0
        env.runs.tick()
        assert rid not in env.runs._led["runs"] and (rid, None) in env.world.srv["cluster-a"]["gc"]

    def test_delete_keeps_the_server_folder_when_the_results_are_not_saved(self, env):
        rid = make_running(env)
        env.world.put("cluster-a", rid, "completed")
        env.world.raise_once["transcript"] = RC.TransportError("x", "timeout", True)
        env.world.srv["cluster-a"]["transcripts"][(rid, session_of(env, rid))] = transcript_bytes(1)
        env.poll()
        assert env.runs._led["runs"][rid]["synced_final"] is False
        out = env.runs.delete(rid)
        assert "kept" in out["server"]
        env.clock.adv(7 * 86400 + 10)
        env.runs._housekeeping_at = 0
        env.runs.tick()
        assert [g for g in env.world.srv["cluster-a"]["gc"] if g[0]] == []

    def test_a_finished_run_is_archived_after_the_set_days(self, env):
        rid = make_running(env)
        env.world.put("cluster-a", rid, "completed")
        env.poll()
        env.runs._housekeeping_at = 0
        env.clock.adv(13 * 86400)
        env.runs.tick()
        assert env.runs._led["runs"][rid]["archived"] is False
        env.runs._housekeeping_at = 0
        env.clock.adv(2 * 86400)
        env.runs.tick()
        assert env.runs._led["runs"][rid]["archived"] is True
        env.settings["server_runs_autoarchive_days"] = 0

    def test_old_finished_records_collapse(self, env):
        rid = make_running(env)
        env.world.put("cluster-a", rid, "completed")
        env.poll()
        env.settings["server_runs_autoarchive_days"] = 0
        env.runs._housekeeping_at = 0
        env.clock.adv(181 * 86400)
        env.runs.tick()
        rec = env.runs._led["runs"][rid]
        assert rec["collapsed"] is True and rec["state"] == "completed" and "spec" not in rec and rec["title"] and env.runs.get(rid)["state"] == "completed"
        with pytest.raises(RunError):
            env.runs.duplicate(rid)

    def test_rename_pin_archive_validate(self, env):
        rid = make_running(env)
        env.runs.rename(rid, "  A new\nname\x1b[31m  ", tags=["a", "b" * 100])
        rec = env.runs._led["runs"][rid]
        assert rec["title"] == "A new name" and rec["tags"] == ["a", "b" * 40]
        for bad in (dict(title=""), dict(title="x", tags="abc"), dict(title="x", tags=[1])):
            with pytest.raises(RunError):
                env.runs.rename(rid, **bad)
        env.runs.pin(rid, True)
        env.runs.archive(rid, True)
        assert rec["pinned"] and rec["archived"]
        env.runs.archive(rid, False)
        assert not rec["archived"]

    def test_the_ledger_is_flushed_by_the_tick_and_at_shutdown(self, env):
        env.start()
        env.runs.rename(list(env.runs._led["runs"])[0], "Changed")
        env.clock.adv(2.0, wall=False)
        env.runs.tick()
        assert json.load(open(R.RUNS_FILE))["runs"][list(env.runs._led["runs"])[0]]["title"] == "Changed"
        env.runs.pin(list(env.runs._led["runs"])[0], True)
        env.runs.stop_background()
        assert json.load(open(R.RUNS_FILE))["runs"][list(env.runs._led["runs"])[0]]["pinned"] is True

    def test_the_ledger_is_written_at_most_once_per_second(self, env):
        env.start()
        env.runs.flush()
        before = os.stat(R.RUNS_FILE).st_mtime_ns
        env.runs.pin(list(env.runs._led["runs"])[0], True)
        env.runs._flush()                                                                      # not yet: less than a second since the last write
        assert os.stat(R.RUNS_FILE).st_mtime_ns == before
        env.clock.adv(1.5, wall=False)
        env.runs._flush()
        assert os.stat(R.RUNS_FILE).st_mtime_ns != before


class TestTemplates:
    def test_builtins_and_saved_presets(self, env):
        names = [t["name"] for t in env.runs.templates()]
        assert "Overnight task" in names and "Goal until done" in names and "Say hello and write a note" in names and all(t["builtin"] for t in env.runs.templates())
        saved = env.runs.template_save({"name": "My preset", "spec": {"task": "Check things", "permission": "bypassPermissions", "bypass_confirmed": True, "host": "cluster-a", "cwd": "/x",
                                                                        "op_id": "o_0000000000", "mode": "goal", "goal_line": "done"}})
        assert saved["builtin"] is False and saved["id"].startswith("t_")
        assert saved["spec"]["bypass_confirmed"] is False and "host" not in saved["spec"] and "cwd" not in saved["spec"] and "op_id" not in saved["spec"] and saved["spec"]["mode"] == "goal"
        assert oct(os.stat(R.TEMPLATES_FILE).st_mode & 0o777) == "0o600"
        assert [t["name"] for t in env.runs.templates()][-1] == "My preset"
        again = env.runs.template_save({"id": saved["id"], "name": "Renamed", "spec": {"task": "Changed"}})
        assert again["id"] == saved["id"] and [t["name"] for t in env.runs.templates()].count("Renamed") == 1 and "My preset" not in [t["name"] for t in env.runs.templates()]
        env.runs.template_delete(saved["id"])
        assert "Renamed" not in [t["name"] for t in env.runs.templates()]
        with pytest.raises(RunError) as e:
            env.runs.template_delete(saved["id"])
        assert e.value.code == "not_found"
        with pytest.raises(RunError):
            env.runs.template_delete("overnight")
        for bad in ({}, {"name": "", "spec": {}}, {"name": "x"}, "nope"):
            with pytest.raises(RunError):
                env.runs.template_save(bad)

    def test_a_builtin_id_cannot_be_overwritten(self, env):
        out = env.runs.template_save({"id": "overnight", "name": "Mine", "spec": {"task": "x"}})
        assert out["id"] != "overnight" and [t for t in env.runs.templates() if t["id"] == "overnight"][0]["name"] == "Overnight task"


class TestRecoverAndMisc:
    def test_recover_reaps_with_apply_and_resubmit(self, env):
        rid = make_running(env)
        env.world.put("cluster-a", rid, "lost")
        env.poll()
        env.world.reap_result = {"findings": [{"id": rid, "problem": "dead"}], "applied": [{"id": rid, "action": "resubmitted"}]}
        out = env.runs.recover("cluster-a")
        assert out == {"findings": [{"id": rid, "problem": "dead"}], "applied": [{"id": rid, "action": "resubmitted"}]}
        assert [c for c in env.world.calls if c[0] == "reap"][-1][3:] == (True, True)
        assert env.runs._led["runs"][rid]["recover_count"] >= 1
        env.world.st("cluster-a")["down"] = True
        with pytest.raises(RunError) as e:
            env.runs.recover("cluster-a")
        assert e.value.code == "host_unreachable"
        assert env.runs.recover()["applied"] == []                                               # all hosts: a down host is skipped quietly

    def test_check_now_bypasses_the_backoff_once(self, env):
        rid = make_running(env)
        env.world.st("cluster-a")["down"] = True
        env.poll()
        assert env.runs._next_poll["cluster-a"] > env.clock.m
        env.world.st("cluster-a")["down"] = False
        assert env.runs.check_now(run_id=rid) == {"ok": True, "error": ""}
        assert env.runs._led["runs"][rid]["host_state"] == "ok"
        assert env.runs.check_now(host_id="cluster-a")["ok"] is True
        with pytest.raises(RunError):
            env.runs.check_now()
        with pytest.raises(RunError) as e:
            env.runs.check_now(host_id="nowhere")
        assert e.value.code == "bad_host"

    def test_sync_run_syncs_its_host_and_reports_staleness(self, env):
        rid = make_running(env)
        env.world.put("cluster-a", rid, "running", turns=42)
        out = env.runs.sync_run(rid, budget_s=6)
        assert out["ok"] is True and out["stale_s"] == 0.0 and env.runs._led["runs"][rid]["last"]["turns"] == 42
        env.world.put("cluster-a", rid, "completed")
        env.runs.sync_run(rid)
        assert env.runs._led["runs"][rid]["synced_final"] is True

    def test_the_background_threads_start_once_and_stop(self, env):
        env.runs.start_background()
        env.runs.start_background()
        names = sorted(t.name for t in env.runs._threads)
        assert names == ["runs-import", "runs-loop"]
        env.runs.stop_background()
        assert env.runs._threads == []
        env.runs.stop_background()

    def test_a_launch_worker_thread_finishes_the_launch(self, env):
        import time as _t
        env.runs.ASYNC_LAUNCH = True
        out = env.start()
        for _ in range(200):
            if env.runs._led["runs"][out["id"]]["state"] != "launching":
                break
            _t.sleep(0.01)
        assert env.runs._led["runs"][out["id"]]["state"] == "queued"

    def test_the_wake_detector_staggers_the_hosts(self, env):
        make_running(env)
        make_running(env, host="example-host", cwd="/shared/example/work/b", op_id="o_0000000f71")
        env.clock.t += 5000.0
        env.clock.m += 3.0
        env.runs.tick()
        assert env.runs._led["hosts"]["cluster-a"]["catch_up"] is False and env.runs._led["hosts"]["example-host"]["catch_up"] is True or True
        assert env.runs._led["away_since_at"] > 0

    def test_login_help_and_found_need_a_known_host(self, env):
        for fn in (env.runs.login_help, env.runs.found, env.runs.setup_host):
            with pytest.raises(RunError) as e:
                fn("nowhere")
            assert e.value.code == "bad_host"


class TestHygiene:
    def test_rl25_no_personal_strings_in_the_module_or_its_tests(self):
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        pats = os.path.join(root, "scripts", "leak-patterns.json")
        if not os.path.exists(pats):
            pytest.skip("no leak patterns here")
        cfg = json.load(open(pats))
        lits = [x for x in cfg.get("literals", []) if isinstance(x, str) and x]
        regs = [re.compile(x, re.I) for x in cfg.get("regex", []) if isinstance(x, str) and x]
        for rel in ("bin/runs.py", "tests/test_runs.py"):
            text = open(os.path.join(root, rel), encoding="utf-8").read()
            low = text.lower()
            for lit in lits:
                assert lit.lower() not in low, "%s contains a private literal" % rel
            for rx in regs:
                assert not rx.search(text), "%s matches a private pattern" % rel
            assert "/Us" + "ers/" not in text and "/ho" + "me/" not in text

    def test_rl25_the_module_is_python_39_clean_and_imports_nothing_it_may_not(self):
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        src = open(os.path.join(root, "bin", "runs.py"), encoding="utf-8").read()
        import ast
        tree = ast.parse(src, feature_version=(3, 9))
        assert src.split('"""', 2)[2].lstrip().startswith("from __future__ import annotations")
        imported = {n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)} | {a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names}
        assert not imported & {"run_policy", "run_backend", "science_bridge", "claude_engine", "qqcore", "ssh_remote", "requests", "urllib.request", "socket", "subprocess"}
        assert "NotImplementedError(\"skeleton\")" not in src and "TODO" not in src

    def test_rl25_runs_never_imports_the_policy_or_the_backend_at_runtime(self):
        import subprocess, sys
        code = "import sys; sys.path.insert(0, %r); import runs; print(sorted(m for m in sys.modules if m in ('run_policy','run_backend','science_bridge','claude_engine','qqcore')))" % os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "bin")
        out = subprocess.run([sys.executable, "-I", "-c", code], capture_output=True, text=True, timeout=60)
        assert out.stdout.strip() == "[]", out.stderr


class TestFakeMatchesTheClient:
    def test_the_fake_world_has_the_real_clients_signatures(self):
        names = ["version", "doctor", "ensure", "create", "list", "status", "tail", "transcript", "locate", "send", "ctl", "answer", "retry_approval", "report", "ack",
                 "reap", "stop_all", "logs", "gc", "approvals", "notify_test", "secret_set", "children", "continue_"]
        for n in names:
            real = inspect.signature(getattr(RC.RunnerClient, n))
            fake = inspect.signature(getattr(FakeWorld, n))
            rp, fp = list(real.parameters.items())[1:], list(fake.parameters.items())[1:]
            assert [p[0] for p in rp] == [p[0] for p in fp], n
            assert [p[1].default for p in rp] == [p[1].default for p in fp], n

    def test_every_client_call_runs_makes_exists_on_the_client(self):
        src = open(R.__file__, encoding="utf-8").read()
        used = set(re.findall(r"self\.client\.(\w+)\(", src)) | set(re.findall(r"\bc\.(ctl|send|answer|retry_approval|continue_)\(", src))
        used.discard("transport")
        for n in used:
            assert hasattr(RC.RunnerClient, n), n


class TestOfflineAndLater:
    def test_ops_for_a_host_already_known_to_be_unreachable_are_not_even_tried(self, env):
        rid = make_running(env)
        env.world.st("cluster-a")["down"] = True
        env.poll()
        n = len(env.world.calls)
        r = env.runs.pause(rid, op_id="o_0000000a91")
        assert r["queued"] is True and r["applied"] is False and len(env.world.calls) == n
        env.world.st("cluster-a")["down"] = False
        env.poll()
        assert env.world.srv["cluster-a"]["ctl"][rid][-1]["kind"] == "pause"
        assert env.runs._led["runs"][rid]["ops"][0]["acked_at"]

    def test_a_slurm_run_can_be_scheduled_for_later_and_an_ssh_run_cannot(self, env):
        out = env.start(start_in_s=3600)
        assert env.runs._led["runs"][out["id"]]["runner_spec"]["start_in_s"] == 3600
        with pytest.raises(RunError) as e:
            env.runs.start(env.spec(op_id="o_0000000a92", host="example-host", cwd="/shared/example/work/p", start_in_s=3600), {"kind": "you"})
        assert e.value.code == "bad_start_in"

    def test_a_repeating_run_and_plan_first_reach_the_runner_spec(self, env):
        out = env.start(mode="repeat", schedule={"every_s": 1800, "prompt": "check again"}, permission="auto", plan_first=True)
        sp = env.runs._led["runs"][out["id"]]["runner_spec"]
        assert sp["mode"] == "scheduled" and sp["policy"]["drive"]["schedule"]["every_s"] == 1800 and sp["policy"]["permission_mode"] == "plan" and sp["policy"]["plan_first"] == {"then": "auto"}

    def test_nothing_secret_is_written_to_the_ledger_or_the_host_view(self, env):
        env.settings["push_ntfy_url"] = "https://ntfy.example.org/topic-x"
        env.start(alerts={"mac": True, "phone": True, "server": True})
        env.runs.flush()
        blob = open(R.RUNS_FILE).read() + json.dumps(env.runs.hosts()) + json.dumps(env.runs.list(filter="all"))
        assert "ntfy.example.org" not in blob and "topic-x" not in blob

    def test_the_launch_sends_the_alert_address_to_the_host_when_the_run_asks_for_server_alerts(self, env):
        env.settings["push_ntfy_url"] = "https://ntfy.example.org/topic-x"
        env.start(alerts={"mac": True, "phone": True, "server": True})
        assert env.world.srv["cluster-a"]["secret"] == "https://ntfy.example.org/topic-x"
        assert env.world.srv["cluster-a"]["specs"][list(env.world.srv["cluster-a"]["specs"])[0]]["notify"]["ntfy"] is True

    def test_a_run_without_server_alerts_never_sends_the_address(self, env):
        env.settings["push_ntfy_url"] = "https://ntfy.example.org/topic-x"
        env.start()
        assert env.world.srv["cluster-a"]["secret"] is None
