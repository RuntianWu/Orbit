"""The runner test harness (docs/UNATTENDED.md 12.1): fixture `rh`.

A tmp ORBIT_HOME, a cluster.json, a PATH directory with a `claude` shim that execs fake_claude.py, and helpers
to create, start, drive and inspect runs. The runner and the fake run as SUBPROCESSES under RUNNER_PY (the venv
python and, when it exists, /usr/bin/python3 = 3.9), so the Python floor is tested for real.

Other workers' tests use it too: `from fakes.runner_harness import rh, covers`.
"""
import functools
import http.server
import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
import uuid

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
RUNNER = os.environ.get("ORBIT_RUNNER_UNDER_TEST") or os.path.join(ROOT, "bin", "orbit-runner")   # a copy of an older runner proves a test fails on the old code
FAKE_CLAUDE = os.path.join(HERE, "fake_claude.py")
FAKE_SLURM = os.path.join(HERE, "fake_slurm.py")
TIME_SCALE = os.environ.get("RUNNER_TEST_SCALE", "0.05")

PYTHONS = []
if os.environ.get("RUNNER_PY_ONLY"):
    PYTHONS = [os.environ["RUNNER_PY_ONLY"]]
else:
    PYTHONS = [sys.executable]
    if os.path.exists("/usr/bin/python3") and os.path.realpath("/usr/bin/python3") != os.path.realpath(sys.executable):
        PYTHONS.append("/usr/bin/python3")

COVERED = set()
OBSERVED = set()          # (from, to, id) of every transition any test's runs wrote


def covers(*ids):
    """Marks a test as the exerciser of transitions T<nn>; RN-D99 reads the marks."""
    def deco(fn):
        @functools.wraps(fn)
        def wrapper(*a, **kw):
            r = fn(*a, **kw)
            COVERED.update(ids)
            return r
        wrapper._covers = ids
        return wrapper
    return deco


SLURM_STUB = r"""
import os, sys, time
D = os.environ["STUB_SLURM_DIR"]
name, args = sys.argv[1], sys.argv[2:]


def rd(n, d=""):
    try:
        with open(os.path.join(D, n)) as fh:
            return fh.read().strip()
    except OSError:
        return d


with open(os.path.join(D, "calls.txt"), "a") as fh:
    fh.write(name + " " + " ".join(args) + "\n")
if name == "sbatch":
    if os.path.exists(os.path.join(D, "sbatch_fail")):
        sys.stderr.write("sbatch: error: Batch job submission failed: " + rd("sbatch_fail", "refused") + "\n")
        sys.exit(1)
    if "--test-only" in args:
        sys.stderr.write("sbatch: Job 1 to start at 2030-01-01T00:00:00\n")
        sys.exit(0)
    print(rd("next_job", "1900456"))
elif name == "squeue":
    alive = rd("alive").split()
    fmt = args[args.index("-o") + 1] if "-o" in args else "%i"
    show = lambda j: print("RUNNING" if fmt == "%T" else j)
    if "-j" in args:
        j = args[args.index("-j") + 1]
        if j in alive:
            show(j)
    elif "-n" in args:
        for j in alive:
            show(j)
elif name == "sacct":
    print(rd("sacct", "COMPLETED"))
elif name == "scontrol":
    jv = rd("jobend", str(time.time() + 86400))
    if jv == "unknown":                           # an UNLIMITED time limit, or a restricted scontrol
        print("JobId=%s JobName=orbit_x TimeLimit=UNLIMITED JobState=RUNNING EndTime=Unknown" % args[-1])
    else:
        print("JobId=%s JobName=orbit_x TimeLimit=1-00:00:00 JobState=RUNNING EndTime=%s"
              % (args[-1], time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(float(jv)))))
"""


class PushSink(object):
    """A local stand-in for the person's ntfy endpoint: records every POST (path, Title, Tags, body)."""

    def __init__(self):
        self.reqs = []
        outer = self

        class H(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                n = int(self.headers.get("Content-Length") or 0)
                outer.reqs.append({"path": self.path, "title": self.headers.get("Title"), "tags": self.headers.get("Tags"),
                                   "body": self.rfile.read(n).decode()})
                self.send_response(200)
                self.end_headers()

            def log_message(self, *a):
                pass
        self.srv = http.server.HTTPServer(("127.0.0.1", 0), H)
        self.url = "http://127.0.0.1:%d/secret-topic" % self.srv.server_address[1]
        self.t = threading.Thread(target=self.srv.serve_forever)
        self.t.daemon = True
        self.t.start()

    def close(self):
        self.srv.shutdown()
        self.srv.server_close()


class Harness(object):
    def __init__(self, tmp, py, scale=TIME_SCALE):
        self.py = py
        self.tmp = str(tmp)
        self.home = os.path.join(self.tmp, "orbit_home")
        self.bin = os.path.join(self.tmp, "bin")
        self.fstate = os.path.join(self.tmp, "fake_state")
        self.work = os.path.join(self.tmp, "work")
        for d in (self.home, self.bin, self.fstate, self.work):
            os.makedirs(d, exist_ok=True)
        os.chmod(self.home, 0o700)
        self.procs = []
        shim = os.path.join(self.bin, "claude")
        with open(shim, "w") as fh:
            fh.write('#!/bin/sh\nexec "%s" "%s" "$@"\n' % (py, FAKE_CLAUDE))
        os.chmod(shim, 0o755)
        self.env = {
            "PATH": self.bin + os.pathsep + os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": self.tmp,
            "ORBIT_HOME": self.home,
            "ORBIT_RUNNER_TIME_SCALE": str(scale),
            "FAKE_CLAUDE_STATE": self.fstate,
            "FAKE_LOGGED_IN": "1",
            "TMPDIR": self.tmp,
            "LANG": "C.UTF-8",
        }
        self.cluster = {"v": 1, "id": "cluster-a", "kind": "ssh", "python": py, "write_roots": [self.work],
                        "claude_search": [], "profiles": [], "name_prefix": "orbit_", "max_active_runs": 20,
                        "prompt_rules": "", "gpu": {"allowed": False, "approval_env": None},
                        "guard": {"enabled": False, "extra_deny": []}}
        self.write_cluster()
        self.seen_transitions = []

    # ---- configuration ----------------------------------------------------------------------------------
    def write_cluster(self):
        with open(os.path.join(self.home, "cluster.json"), "w") as fh:
            json.dump(self.cluster, fh)

    def scenario(self, turns=None, starts=None, pre_init=None):
        data = {"turns": turns or [], "starts": {str(k): v for k, v in (starts or {}).items()},
                "pre_init": {str(k): v for k, v in (pre_init or {}).items()}}
        p = os.path.join(self.tmp, "scenario-%s.json" % uuid.uuid4().hex[:6])
        with open(p, "w") as fh:
            json.dump(data, fh)
        self.env["FAKE_CLAUDE_SCENARIO"] = p
        return p

    def logged_in(self, yes=True):
        self.env["FAKE_LOGGED_IN"] = "1" if yes else "0"

    def cmd_env(self, extra=None):
        env = dict(self.env)
        env.update(extra or {})
        return env

    # ---- ids and paths ------------------------------------------------------------------------------------
    def new_id(self):
        return "r_" + uuid.uuid4().hex[:8]

    def rundir(self, rid):
        return os.path.join(self.home, "runs", rid)

    def report_action(self, rid, text="# Report\n\n## Done\nx\n\n## Verified\nx\n\n## Remaining\nnone\n\n## Files\nnone\n"):
        return {"write": {"path": os.path.join(self.rundir(rid), "report.md"), "text": text}}

    def done_action(self, status="done", summary="finished"):
        return {"exec": {"argv": ["{python}", "$ORBIT_RUNNER", "done", "--status", status, "--summary", summary]}}

    # ---- the CLI ------------------------------------------------------------------------------------------------
    def cli(self, *args, **kw):
        """Run the runner CLI; returns the parsed envelope with `_rc` (and `_raw`, `_stderr`)."""
        stdin = kw.get("stdin")
        env = self.cmd_env(kw.get("env"))
        argv = [self.py, RUNNER] + [str(a) for a in args]
        if isinstance(stdin, (dict, list)):
            stdin = json.dumps(stdin)
        p = subprocess.run(argv, input=(stdin.encode() if isinstance(stdin, str) else stdin), stdout=subprocess.PIPE,
                           stderr=subprocess.PIPE, env=env, timeout=kw.get("timeout", 90),
                           cwd=kw.get("cwd") or self.tmp)       # never the tree root: a job with no -o writes slurm-<id>.out into its cwd
        out = p.stdout
        env_json = None
        if kw.get("raw"):
            return p.returncode, out, p.stderr
        first = out.split(b"\n", 1)[0] if out else b""
        try:
            env_json = json.loads(out.decode("utf-8")) if out.strip().startswith(b"{") and out.count(b"\n") <= 1 else None
        except ValueError:
            env_json = None
        if env_json is None:
            try:
                env_json = json.loads(first.decode("utf-8"))
            except ValueError:
                env_json = {"ok": False, "error": {"code": "unparsable", "message": out[:200].decode("utf-8", "replace")}}
        env_json["_rc"] = p.returncode
        env_json["_stderr"] = p.stderr.decode("utf-8", "replace")
        return env_json

    def spec(self, rid=None, **over):
        spec = {"v": 1, "label": "test run", "origin": {"kind": "you", "app": "", "client": "", "chat_sid": "", "thread": "", "instance": ""},
                "backend": "local", "cwd": self.work, "create_cwd": False,
                "session": {"id": str(uuid.uuid4()), "mode": "new", "import_from": ""},
                "claude": {"path": None, "min_version": "2.1.0", "auth": "login"},
                "claude_extra": {"model": "sonnet", "effort": "", "fallback_model": "", "add_dirs": []},
                "prompt": {"text": "@fake:[{\"say\":\"hello\"}]", "extra_instructions": ""},
                "mode": "interactive", "duration_s": 3600, "start_in_s": 0,
                "resources": {"preset": "normal", "cpus": 2, "mem": "8G", "gpu": 0, "account": None},
                "launch": {}, "spawn": {"budget": 0, "depth": 0, "root": rid or ""},
                "notify": {"ntfy": False, "private": True, "on": ["approval", "question", "needs_login", "completed", "failed", "expired", "attention"]},
                "policy": {"permission_mode": "acceptEdits"}}
        for k, v in over.items():
            if isinstance(v, dict) and isinstance(spec.get(k), dict) and k not in ("policy",):
                spec[k].update(v)
            elif k == "policy":
                spec["policy"].update(v)
            elif k == "prompt" and isinstance(v, str):
                spec["prompt"]["text"] = v
            else:
                spec[k] = v
        return spec

    def create(self, rid=None, launch=False, expect_ok=True, **over):
        rid = rid or self.new_id()
        env = self.cli("create", "--run-id", rid, *(["--launch"] if launch else []), stdin=self.spec(rid, **over))
        if expect_ok:
            assert env.get("ok"), env
        self.last_create = env
        return rid

    def start(self, rid, *extra, **kw):
        """Popen of the foreground supervisor. The caller waits or kills."""
        env = self.cmd_env(kw.get("env"))
        p = subprocess.Popen([self.py, RUNNER, "start", rid] + list(extra), stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                             env=env, cwd=self.tmp)
        self.procs.append(p)
        return p

    def start_detached(self, rid, **kw):
        env = self.cli("start", rid, "--detach", **kw)
        assert env.get("ok"), env
        return env["data"]["pid"]

    def status(self, rid):
        env = self.cli("status", rid)
        return env.get("data") if env.get("ok") else None

    def wait_state(self, rid, state, timeout=30):
        states = (state,) if isinstance(state, str) else tuple(state)
        end = time.time() + timeout
        last = None
        while time.time() < end:
            st = self.status(rid)
            last = st and st.get("state")
            if last in states:
                return st
            time.sleep(0.05)
        raise AssertionError("run %s did not reach %s in %ss (last state %s)\n%s" % (rid, states, timeout, last, self.debug(rid)))

    def wait_terminal(self, rid, timeout=40):
        return self.wait_state(rid, ("completed", "failed", "stopped", "expired", "lost"), timeout)

    def wait_for(self, fn, timeout=20, what="condition", rid=None):
        end = time.time() + timeout
        while time.time() < end:
            v = fn()
            if v:
                return v
            time.sleep(0.05)
        raise AssertionError("timed out waiting for %s\n%s" % (what, self.debug(rid) if rid else ""))

    def debug(self, rid):
        out = []
        for name in ("logs/supervisor.log", "logs/claude.stderr.log"):
            p = os.path.join(self.rundir(rid), name)
            try:
                out.append("--- %s\n%s" % (name, open(p).read()[-3000:]))
            except OSError:
                pass
        try:
            out.append("--- transitions %s" % [(t[0], t[1], t[2]) for t in self.transitions(rid)])
        except Exception:
            pass
        return "\n".join(out)

    # ---- inspection -----------------------------------------------------------------------------------------------
    def events(self, rid, from_=0):
        d = os.path.join(self.rundir(rid), "events")
        out = []
        if not os.path.isdir(d):
            return out
        for name in sorted(os.listdir(d)):
            with open(os.path.join(d, name), "rb") as fh:
                for line in fh.read().splitlines():
                    if line.strip():
                        out.append(json.loads(line.decode("utf-8")))
        return out

    def run_events(self, rid, sub=None):
        evs = [e for e in self.events(rid) if e.get("type") == "orbit_run"]
        return [e for e in evs if sub is None or e.get("sub") == sub]

    def transitions(self, rid):
        return [(e["from"], e["to"], e["id"], e.get("trigger")) for e in self.run_events(rid, "state")]

    def path_states(self, rid):
        tr = self.transitions(rid)
        return [tr[0][0]] + [t[1] for t in tr] if tr else []

    def notices(self, rid):
        out = []
        for name in ("notices.jsonl.1", "notices.jsonl"):
            p = os.path.join(self.rundir(rid), name)
            if os.path.exists(p):
                with open(p, "rb") as fh:
                    out += [json.loads(l.decode("utf-8")) for l in fh.read().splitlines() if l.strip()]
        return out

    def starts(self):
        p = os.path.join(self.fstate, "starts.jsonl")
        if not os.path.exists(p):
            return []
        with open(p) as fh:
            return [json.loads(l) for l in fh if l.strip()]

    def frames(self):
        p = os.path.join(self.fstate, "frames.jsonl")
        if not os.path.exists(p):
            return []
        with open(p) as fh:
            return [json.loads(l) for l in fh if l.strip()]

    def controls(self, kind=None):
        """Every control_request / control_response the fake received from the supervisor."""
        p = os.path.join(self.fstate, "controls.jsonl")
        if not os.path.exists(p):
            return []
        with open(p) as fh:
            evs = [json.loads(l)["ev"] for l in fh if l.strip()]
        return [e for e in evs if kind is None or e.get("type") == kind]

    def stub_slurm(self, job_end_in=86400):
        """Stand-ins for sbatch, squeue, sacct, scontrol and scancel that keep their state in a directory (a stub for the
        tests of the supervisor's own Slurm logic; the full fake Slurm lives in fake_slurm.py). Returns the directory:
        `jobend` (epoch), `alive` (job ids squeue lists), `sacct` (state), `sbatch_fail` (a file: refuse), `next_job`,
        and `calls.txt` (every call)."""
        d = os.path.join(self.tmp, "slurm_stub")
        os.makedirs(d, exist_ok=True)
        self.slurm_dir = d
        self.env["STUB_SLURM_DIR"] = d
        script = os.path.join(self.tmp, "slurm_stub.py")
        with open(script, "w") as fh:
            fh.write(SLURM_STUB)
        for n in ("sbatch", "squeue", "sacct", "scontrol", "scancel"):
            self.shim(n, '#!/bin/sh\nexec "%s" "%s" %s "$@"\n' % (self.py, script, n))
        self.slurm_set("jobend", time.time() + job_end_in)
        open(os.path.join(d, "alive"), "w").write("")
        return d

    def slurm_set(self, name, value):
        with open(os.path.join(self.slurm_dir, name), "w") as fh:
            fh.write(str(value))

    def slurm_calls(self, name=None):
        p = os.path.join(self.slurm_dir, "calls.txt")
        if not os.path.exists(p):
            return []
        lines = [l.strip() for l in open(p) if l.strip()]
        return [l for l in lines if name is None or l.split(" ", 1)[0] == name]

    def reset_fake(self):
        """Forget the fake's counters and logs (a second run in the same test starts its scenario from turn 1)."""
        for n in ("turns", "starts", "starts.jsonl", "frames.jsonl", "controls.jsonl"):
            try:
                os.unlink(os.path.join(self.fstate, n))
            except OSError:
                pass

    def shim(self, name, script):
        """An executable on the PATH the runner and the fake see (a stand-in for date, sbatch, ...)."""
        p = os.path.join(self.bin, name)
        with open(p, "w") as fh:
            fh.write(script)
        os.chmod(p, 0o755)
        return p

    def send(self, rid, text, *extra, **kw):
        return self.cli("send", rid, *extra, stdin=text, **kw)

    def frames_to_claude(self, rid):
        """The user frames the fake received, from the transcript."""
        return self.transcript_users(rid)

    def transcript_users(self, rid):
        st = self.status(rid) or {}
        sid = st.get("session_id")
        out = []
        pat = os.path.join(self.home, "claude", "projects")
        if not os.path.isdir(pat) or not sid:
            return out
        for d in os.listdir(pat):
            p = os.path.join(pat, d, sid + ".jsonl")
            if os.path.exists(p):
                for line in open(p):
                    rec = json.loads(line)
                    if rec.get("type") == "user":
                        c = rec["message"]["content"]
                        if isinstance(c, str):
                            out.append(c)
        return out

    def read(self, rid, name):
        p = os.path.join(self.rundir(rid), name)
        with open(p) as fh:
            return fh.read()

    def holder(self, rid):
        p = os.path.join(self.rundir(rid), "holder.json")
        return json.load(open(p)) if os.path.exists(p) else None

    def kill9(self, pid):
        try:
            os.kill(int(pid), signal.SIGKILL)
        except OSError:
            pass

    def sigstop(self, pid):
        os.kill(int(pid), signal.SIGSTOP)

    def sigcont(self, pid):
        os.kill(int(pid), signal.SIGCONT)

    # ---- the invariant checker (12.1) -----------------------------------------------------------------------------------
    def check_invariants(self, rid):
        sys.path.insert(0, os.path.join(ROOT, "tests"))
        tr = self.run_events(rid, "state")
        states = ("queued", "starting", "running", "idle", "waiting_limit", "waiting_approval", "needs_login", "paused",
                  "finishing", "completed", "failed", "stopped", "expired", "lost", "none")
        table = self.table()
        prev = None
        for e in tr:
            assert e["from"] in states and e["to"] in states, e
            assert (e["from"], e["to"], e["id"]) in table, "transition outside the table: %s" % e
            if prev is not None:
                assert e["from"] == prev, "state chain broken: %s after %s" % (e, prev)
            prev = e["to"]
            OBSERVED.add((e["from"], e["to"], e["id"]))
        # event offsets: every line complete JSON, segments contiguous
        d = os.path.join(self.rundir(rid), "events")
        end = None
        for name in sorted(os.listdir(d)):
            start = int(name.split(".")[0])
            data = open(os.path.join(d, name), "rb").read()
            if end is not None:
                assert start == end, "event segments are not contiguous"
            assert data == b"" or data.endswith(b"\n"), "torn event line in %s" % name
            for line in data.splitlines():
                json.loads(line.decode("utf-8"))
            end = start + len(data)
        # epochs strictly increasing, one holder
        ed = os.path.join(self.rundir(rid), "epoch")
        eps = sorted(int(n) for n in os.listdir(ed) if n.isdigit())
        assert eps == sorted(set(eps))
        h = self.holder(rid)
        if h:
            assert h["epoch"] == eps[-1] or h["epoch"] in eps
        # terminal states have result.json written first
        st = self.status(rid)
        if st and st["state"] in ("completed", "failed", "stopped", "expired"):
            assert os.path.exists(os.path.join(self.rundir(rid), "result.json")), "terminal without result.json"
        # notice numbers contiguous from the first retained one
        ns = [n["n"] for n in self.notices(rid)]
        assert ns == list(range(ns[0], ns[0] + len(ns))) if ns else True, "notice numbers are not contiguous: %s" % ns

    def table(self):
        import importlib.machinery
        import importlib.util
        if not hasattr(Harness, "_table"):
            env = self.cli("transitions")
            tbl = set()
            for tid, v in env["data"]["transitions"].items():
                for f in v["from"]:
                    for t in v["to"]:
                        tbl.add((f, t, tid))
            Harness._table = tbl
            Harness._table_ids = set(env["data"]["transitions"])
        return Harness._table

    # ---- the fake Slurm (fake_slurm.py: the five client programs and a daemon) ---------------------------------------------------------
    def fake_slurm(self, style="account", max_wall_s=900, scale=None, wrapper_name="example-submit", **cluster_over):
        """Install sbatch, squeue, scontrol, scancel and sacct (and, for style "wrapper", a submit wrapper called
        `wrapper_name`) on the PATH, start the daemon and make cluster.json a Slurm cluster. `style` is "account"
        (profiles carry account, QOS and partition) or "wrapper" (a site submit wrapper: no account, QOS or log paths).
        Times are scaled by the same factor as the runner's (`scale`, default the harness's), so a profile of 900 s is a 45 s
        allocation at 0.05. Returns the state directory (also `self.slurm_dir`; `calls.txt` there lists every client call)."""
        d = os.path.join(self.tmp, "slurm_fake")
        os.makedirs(d, exist_ok=True)
        self.slurm_dir = d
        self.slurm_scale = float(scale if scale is not None else self.env["ORBIT_RUNNER_TIME_SCALE"])
        self.env["FAKE_SLURM_DIR"] = d
        self.env["FAKE_SLURM_SCALE"] = str(self.slurm_scale)
        names = ["sbatch", "squeue", "scontrol", "scancel", "sacct"]
        for n in names:
            self.shim(n, '#!/bin/sh\nexec "%s" "%s" %s "$@"\n' % (self.py, FAKE_SLURM, n))
        if style == "wrapper":
            self.shim(wrapper_name, '#!/bin/sh\nexec "%s" "%s" sbatch "$@"\n' % (self.py, FAKE_SLURM))
        log = open(os.path.join(d, "slurmd.out"), "ab")
        self.slurmd = subprocess.Popen([self.py, FAKE_SLURM, "slurmd", "--parent", str(os.getpid())], env=self.cmd_env(),
                                       stdout=log, stderr=log, cwd=self.tmp)       # a job with no -o writes slurm-<id>.out into its cwd
        self.procs.append(self.slurmd)
        prof = {"name": "group-long", "account": "ACCT_A", "qos": "long", "partition": "example-partition",
                "max_wall_s": max_wall_s}
        submit = {"cmd": "sbatch", "extra": [], "host": None}
        if style == "wrapper":
            prof = {"name": "wrapper", "account": None, "qos": None, "partition": "example-partition", "max_wall_s": max_wall_s}
            submit["cmd"] = wrapper_name
        self.cluster.update({"kind": "slurm", "submit": submit, "profiles": [prof], "name_prefix": "orbit_"})
        self.cluster.update(cluster_over)
        self.write_cluster()
        self.wait_for(lambda: os.path.exists(os.path.join(d, "slurmd.log")), 10, "the fake slurmd")
        return d

    def slurm_ctl(self, *args):
        """A control of the fake (nodefail, cancel-by, oom, finish, suspend, resume, hold, release, purge, refuse, ...)."""
        p = subprocess.run([self.py, FAKE_SLURM, "ctl"] + [str(a) for a in args], env=self.cmd_env(), stdout=subprocess.PIPE,
                           stderr=subprocess.PIPE, timeout=30)
        assert p.returncode == 0, p.stderr.decode()
        return p.stdout.decode()

    def jobs(self):
        """Every job record of the fake Slurm, by id."""
        out = {}
        d = os.path.join(self.slurm_dir, "jobs")
        for n in os.listdir(d) if os.path.isdir(d) else []:
            if n.endswith(".json"):
                try:
                    j = json.load(open(os.path.join(d, n)))
                    out[j["id"]] = j
                except (OSError, ValueError):
                    pass
        return out

    def job(self, jid):
        return self.jobs().get(str(jid))

    def job_state(self, jid):
        j = self.job(jid)
        return j and j["state"]

    def wait_job(self, jid, states, timeout=30):
        states = (states,) if isinstance(states, str) else tuple(states)
        return self.wait_for(lambda: (self.job(jid) or {}).get("state") in states and self.job(jid), timeout,
                             "job %s to be %s (it is %s)" % (jid, states, self.job_state(jid)))

    def run_job(self, rid):
        """The job id the run's state names."""
        return (self.status(rid) or {}).get("job_id")

    def wait_job_of(self, rid, timeout=30):
        return self.wait_for(lambda: self.run_job(rid), timeout, "a job id for %s" % rid, rid)

    def sbatch_runs(self, rid, **over):
        """Create an sbatch run (not launched)."""
        return self.create(rid, backend="sbatch", **over)

    # ---- cleanup ------------------------------------------------------------------------------------------------------------
    def cleanup(self):
        for p in self.procs:
            try:
                if p.poll() is None:
                    p.kill()
                p.wait(timeout=5)
            except Exception:
                pass
        # supervisors started with --detach, their Claude children and anything else with our home in its argv
        runs = os.path.join(self.home, "runs")
        pids = []
        if os.path.isdir(runs):
            for rid in os.listdir(runs):
                for name in ("holder.json",):
                    p = os.path.join(runs, rid, name)
                    try:
                        pids.append(json.load(open(p)).get("pid"))
                    except Exception:
                        pass
                try:
                    st = json.load(open(os.path.join(runs, rid, "state.json")))
                    pids.append((st.get("claude") or {}).get("pid"))
                except Exception:
                    pass
        sd = getattr(self, "slurmd", None)
        if sd is not None:
            try:
                sd.terminate()
                sd.wait(timeout=10)
            except Exception:
                try:
                    sd.kill()
                except Exception:
                    pass
            for j in (self.jobs() if getattr(self, "slurm_dir", None) else {}).values():
                if j.get("pid"):
                    pids.append(j["pid"])
        for pid in pids:
            if pid:
                try:
                    os.killpg(int(pid), signal.SIGKILL)
                except OSError:
                    pass
                try:
                    os.kill(int(pid), signal.SIGCONT)
                    os.kill(int(pid), signal.SIGKILL)
                except OSError:
                    pass


@pytest.fixture(params=PYTHONS, ids=lambda p: "py-" + os.path.basename(os.path.dirname(os.path.dirname(p))) if "venv" in p else "py-" + ("39" if p.startswith("/usr/bin") else "x"))
def rh(request, tmp_path):
    h = Harness(tmp_path, request.param)
    yield h
    h.cleanup()
