"""Regression tests for the verified defects of the runner group R1 (docs/UNATTENDED.md section 14 V23, section 15).

One test (or a few) per finding; each failed on the code it was written against. Findings are numbered as in the fix
list handed to the runner fixer ("F<n>" in the test names)."""
import importlib.machinery
import importlib.util
import json
import os
import select
import shlex
import subprocess
import sys
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fakes.runner_harness import rh, covers, RUNNER, FAKE_CLAUDE  # noqa: E402,F401

FIXTURE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fixtures", "runs", "real_claude_stream.jsonl")


def load_runner():
    loader = importlib.machinery.SourceFileLoader("orbit_runner_fixes1", RUNNER)
    spec = importlib.util.spec_from_loader(loader.name, loader)
    mod = importlib.util.module_from_spec(spec)
    loader.exec_module(mod)
    return mod


def supervisor_log(rh, rid):
    try:
        return rh.read(rid, "logs/supervisor.log")
    except OSError:
        return ""


def up(rh, rid=None, **over):
    rid = rid or rh.new_id()
    rh.create(rid, mode=over.pop("mode", "interactive"), prompt=over.pop("prompt", "start"), **over)
    rh.start(rid)
    return rid


# ---- F1: the CLI emits system/init only after the first user frame (V23) ---------------------------------------

class FakeChat(object):
    """The fake claude on its own pipes: lines in, lines out."""

    def __init__(self, tmp, extra_env=None, argv=()):
        env = dict(os.environ)
        env.update({"FAKE_CLAUDE_STATE": str(tmp), "FAKE_LOGGED_IN": "1", "CLAUDE_CONFIG_DIR": str(tmp)})
        env.update(extra_env or {})
        self.p = subprocess.Popen([sys.executable, FAKE_CLAUDE, "--print", "--replay-user-messages", "--session-id",
                                   "11111111-2222-4333-8444-555555555555"] + list(argv),
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, env=env,
                                  cwd=str(tmp))
        self.buf = b""

    def send(self, obj):
        self.p.stdin.write((json.dumps(obj) + "\n").encode())
        self.p.stdin.flush()

    def read(self, until, timeout=10):
        """Frames received until `until(frame)` is true (included); [] items on timeout."""
        got = []
        end = time.time() + timeout
        while time.time() < end:
            r, _, _ = select.select([self.p.stdout], [], [], 0.1)
            if not r:
                continue
            chunk = os.read(self.p.stdout.fileno(), 65536)
            if not chunk:
                break
            self.buf += chunk
            while b"\n" in self.buf:
                line, self.buf = self.buf.split(b"\n", 1)
                got.append(json.loads(line.decode()))
                if until(got[-1]):
                    return got
        return got

    def quiet(self, secs=0.8):
        r, _, _ = select.select([self.p.stdout], [], [], secs)
        return not r

    def close(self):
        try:
            self.p.stdin.close()
            self.p.wait(timeout=5)
        except Exception:
            self.p.kill()


USER = {"type": "user", "message": {"role": "user", "content": [{"type": "text", "text": "hello"}]},
        "parent_tool_use_id": None, "session_id": "x", "uuid": "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee", "priority": "later"}
INITIALIZE = {"type": "control_request", "request_id": "orbit_1", "request": {"subtype": "initialize", "hooks": None}}


def is_init(f):
    return f.get("type") == "system" and f.get("subtype") == "init"


def test_f1_fake_emits_init_only_after_the_first_user_frame(tmp_path):
    c = FakeChat(tmp_path)
    try:
        c.send(INITIALIZE)
        got = c.read(lambda f: f.get("type") == "control_response")
        assert got and got[-1]["response"]["request_id"] == "orbit_1"
        assert c.quiet(), "the fake said something (init) before it was given a user frame"
        c.send(USER)
        got = c.read(lambda f: f.get("type") == "result")
        kinds = [(f.get("type"), f.get("subtype")) for f in got]
        assert ("system", "init") in kinds and kinds.index(("system", "init")) < kinds.index(("user", None))
    finally:
        c.close()


def test_f1_fake_eager_switch_restores_the_old_behaviour(tmp_path):
    c = FakeChat(tmp_path, {"FAKE_INIT_EAGER": "1"})
    try:
        got = c.read(is_init, timeout=5)
        assert got and is_init(got[-1])
    finally:
        c.close()


def real_fixture():
    rows = [json.loads(l) for l in open(FIXTURE) if l.strip()]
    return rows[0], rows[1:]


def test_f1_fixture_is_sanitised_and_records_the_order():
    hdr, rows = real_fixture()
    assert hdr["claude_code_version"]
    blob = open(FIXTURE).read()
    for bad in ("/Users/", "/home/", "@", os.path.basename(os.path.expanduser("~"))):
        assert bad not in blob, bad
    ins = [(r["msg"].get("type"), r["msg"].get("subtype")) for r in rows if r["dir"] == "in"]
    first_user_out = next(i for i, r in enumerate(rows) if r["dir"] == "out" and r["msg"].get("type") == "user")
    init_at = next(i for i, r in enumerate(rows) if r["dir"] == "in" and is_init(r["msg"]))
    resp_at = next(i for i, r in enumerate(rows) if r["dir"] == "in" and r["msg"].get("type") == "control_response")
    assert resp_at < first_user_out < init_at          # the handshake answer first; init only once a turn starts
    assert any(t == "result" for t, _s in ins)


def test_f1_fake_frames_use_the_real_field_names(tmp_path):
    """Every field name the fake puts on a frame type is a field the real CLI puts on that frame type."""
    hdr, rows = real_fixture()
    real = {}
    for r in rows:
        if r["dir"] != "in":
            continue
        m = r["msg"]
        key = (m.get("type"), m.get("subtype")) if m.get("type") == "system" else (m.get("type"),)
        real.setdefault(key, set()).update(m.keys())
        if m.get("type") == "control_response":
            real.setdefault(("control_response", "response"), set()).update((m.get("response") or {}).keys())
            body = (m.get("response") or {}).get("response")
            if isinstance(body, dict) and "commands" in body:
                real.setdefault(("initialize_body",), set()).update(body.keys())
    c = FakeChat(tmp_path, argv=["--model", "m"])
    try:
        c.send(INITIALIZE)
        c.send(USER)
        c.send({"type": "user", "message": {"role": "user", "content": [{"type": "text", "text":
                '@fake:[{"api_error":{"slug":"authentication_failed","status":401,"text":"x"}}]'}]},
                "parent_tool_use_id": None, "session_id": "x", "uuid": "bbbbbbbb-bbbb-4ccc-8ddd-eeeeeeeeeeee"})
        got = c.read(lambda f: f.get("type") == "result" and f.get("is_error"), timeout=15)
    finally:
        c.close()
    checked = 0
    for f in got:
        t = f.get("type")
        key = (t, f.get("subtype")) if t == "system" else (t,)
        if t == "control_response":
            body = (f.get("response") or {}).get("response")
            assert set(f["response"]) <= real[("control_response", "response")], f
            if isinstance(body, dict) and "commands" in body:
                assert set(body) <= real[("initialize_body",)], set(body) - real[("initialize_body",)]
                checked += 1
            continue
        if key in real:
            extra = set(f) - real[key]
            assert not extra, "%s carries fields the real CLI does not: %s" % (key, sorted(extra))
            checked += 1
    assert checked >= 4


def test_f1_run_starts_and_sends_the_first_prompt_without_system_init(rh):
    rid = up(rh, prompt="work")
    rh.wait_state(rid, "idle", 30)
    assert [f["text"] for f in rh.frames()][:1] == ["work"]
    assert len(rh.starts()) == 1
    assert rh.run_events(rid, "claude_exit") == []
    assert "within" not in supervisor_log(rh, rid)
    st = rh.status(rid)
    assert st["model"]                                    # init arrived with the turn and was recorded
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 20)


def test_f1_a_cli_that_says_init_early_still_works(rh):
    rh.env["FAKE_INIT_EAGER"] = "1"
    rid = up(rh, prompt="work")
    rh.wait_state(rid, "idle", 30)
    assert [f["text"] for f in rh.frames()][:1] == ["work"]
    rh.cli("stop", rid, "--wait", 20)


def test_f1_mode_is_corrected_from_the_initialize_answer_once(rh):
    rh.env["FAKE_INIT_MODE"] = "default"                  # Claude reports another mode than the policy's acceptEdits
    rid = up(rh, prompt="work")
    rh.wait_state(rid, "idle", 30)
    sets = [c for c in rh.controls("control_request") if (c.get("request") or {}).get("subtype") == "set_permission_mode"]
    assert len(sets) == 1 and sets[0]["request"]["mode"] == "acceptEdits"
    rh.cli("stop", rid, "--wait", 20)


def test_f1_restart_after_a_crash_resends_nothing_gated_on_init(rh):
    rh.scenario(turns=[[{"say": "a"}, {"crash": {"exit": 1}}], [{"say": "b"}]])
    rid = up(rh, prompt="work")
    rh.wait_for(lambda: len(rh.starts()) >= 2, 40, "a second start", rid)
    rh.wait_state(rid, "idle", 40)
    assert len([f for f in rh.frames() if f["pid"] == rh.starts()[1]["pid"]]) >= 1      # the resume nudge went out unprompted
    rh.cli("stop", rid, "--wait", 20)


def test_f1_api_error_marker_in_the_real_spelling_is_read(rh):
    """The stream spells it `is_api_error_message` (a transcript says `isApiErrorMessage`); the slug alone decides here."""
    rh.scenario(turns=[[{"api_error": {"slug": "authentication_failed", "status": None, "text": "nope",
                                       "terminal_reason": "completed"}}]])
    rid = up(rh, prompt="work")
    rh.wait_state(rid, "needs_login", 30)
    rh.cli("stop", rid, "--now", "--wait", 20)


# ---- F0: a parked request is not a hang --------------------------------------------------------------------------

def test_f0_a_parked_approval_is_never_taken_for_a_hang(rh):
    rh.env["ORBIT_RUNNER_TIME_SCALE"] = "0.01"                   # silence 18 s + flat CPU 6 s would be a hang
    rh.scenario(turns=[[{"say": "asking"}, {"ask": {"tool": "Bash", "input": {"command": "make a"}}}, {"say": "after"}]])
    rid = up(rh, prompt="start", policy={"approval": {"on_timeout": "keep_waiting", "timeout_s": 60}},
            duration_s=86400)
    rh.wait_state(rid, "waiting_approval", 30)
    time.sleep(34.0)                                              # past silence + cpu window, with the person away
    st = rh.status(rid)
    assert st["state"] == "waiting_approval" and st["parked"], rh.debug(rid)
    assert not rh.run_events(rid, "hang") and len(rh.starts()) == 1
    ctl = [e for e in rh.controls("control_request") if e["request"].get("subtype") == "interrupt"]
    assert not ctl
    req = st["parked"][0]["req"]                                 # a late answer still lands in the live request
    assert rh.cli("answer", rid, req, "--allow")["ok"]
    rh.wait_state(rid, "idle", 30)
    assert len(rh.starts()) == 1
    rh.cli("stop", rid, "--wait", 20)


# ---- F9 / F18: run_cmd --------------------------------------------------------------------------------------------

def test_f9_run_cmd_timeout_does_not_wait_for_a_grandchild_holding_the_pipes():
    mod = load_runner()
    t0 = time.time()
    rc, out, err = mod.run_cmd(["/bin/sh", "-c", "sleep 25 & sleep 25"], timeout=1)
    assert rc == 124 and err.endswith("timeout")
    assert time.time() - t0 < 8, "the timeout took %.1f s: the grandchild's pipes were waited for" % (time.time() - t0)


def test_f9_run_cmd_kills_the_whole_group_on_timeout(tmp_path):
    mod = load_runner()
    marker = tmp_path / "survivor"
    rc, _o, _e = mod.run_cmd(["/bin/sh", "-c", "(sleep 3; echo alive > %s) & sleep 25" % marker], timeout=1)
    assert rc == 124
    time.sleep(4.5)
    assert not marker.exists()


def test_f18_run_cmd_survives_output_that_is_not_valid_text():
    mod = load_runner()
    rc, out, err = mod.run_cmd(["/bin/sh", "-c", "printf 'caf\\303\\251 \\377 end'; printf '\\377' >&2"], timeout=10)
    assert rc == 0 and out.startswith("café") and out.endswith("end")
    assert isinstance(err, str)


def test_f18_run_cmd_returns_127_for_a_missing_program():
    mod = load_runner()
    rc, out, err = mod.run_cmd(["/nonexistent/prog"], timeout=5)
    assert rc == 127 and out == ""


def test_f18_run_cmd_stdin_text_is_sent_as_utf8():
    mod = load_runner()
    rc, out, err = mod.run_cmd(["/bin/cat"], timeout=5, stdin_data="müsli µM")
    assert rc == 0 and out == "müsli µM"


# ---- F19: the supervisor log keeps non-ASCII text under a C locale ----------------------------------------------------

LOG_SCRIPT = r'''
import importlib.machinery, importlib.util, sys
loader = importlib.machinery.SourceFileLoader("m", sys.argv[1])
spec = importlib.util.spec_from_loader("m", loader)
mod = importlib.util.module_from_spec(spec)
loader.exec_module(mod)
sup = object.__new__(mod.Supervisor)
sup.run = mod.Run(sys.argv[2], "r_x")
sup.log_f = None
sup.log("error", "sbatch refused: café and a clipped text…")
'''


def test_f19_supervisor_log_is_written_as_utf8_under_a_c_locale(tmp_path):
    py = "/usr/bin/python3" if os.path.exists("/usr/bin/python3") else sys.executable
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "LC_ALL": "C", "LANG": "C", "PYTHONCOERCECLOCALE": "0",
           "PYTHONUTF8": "0"}
    p = subprocess.run([py, "-c", LOG_SCRIPT, RUNNER, str(tmp_path)], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    assert p.returncode == 0, p.stderr
    data = open(os.path.join(str(tmp_path), "runs", "r_x", "logs", "supervisor.log"), "rb").read().decode("utf-8")
    assert "café" in data and "clipped text…" in data


# ---- F21: a retransmitted LINK must not turn our own success into a lost race --------------------------------------------

def test_f21_create_exclusive_recognises_its_own_link_after_a_retransmitted_reply(tmp_path, monkeypatch):
    import errno
    mod = load_runner()
    os.makedirs(str(tmp_path / "d"))
    dest = str(tmp_path / "d" / "epoch-0002")
    real_link = os.link

    def link_then_eexist(src, dst):
        real_link(src, dst)                                   # the server did it; the retransmit's answer is EEXIST
        raise OSError(errno.EEXIST, "File exists")
    monkeypatch.setattr(os, "link", link_then_eexist)
    assert mod.create_exclusive(dest, b"mine") is True
    assert open(dest, "rb").read() == b"mine"
    assert os.listdir(str(tmp_path / "d")) == ["epoch-0002"]                          # the temp file is gone


def test_f21_create_exclusive_still_loses_to_a_real_other_creator(tmp_path):
    mod = load_runner()
    dest = str(tmp_path / "epoch-0002")
    assert mod.create_exclusive(dest, b"first") is True
    assert mod.create_exclusive(dest, b"second") is False
    assert open(dest, "rb").read() == b"first"


# ---- F20: an out-of-memory kill is counted on cgroup v1 hosts too -------------------------------------------------------

def test_f20_oom_kill_count_reads_a_cgroup_v1_memory_controller(tmp_path, monkeypatch):
    mod = load_runner()
    root = tmp_path / "cg"
    leaf = root / "memory" / "slurm" / "uid_1" / "job_2" / "step_batch"
    leaf.mkdir(parents=True)
    (leaf / "memory.oom_control").write_text("oom_kill_disable 0\nunder_oom 0\noom_kill 3\n")
    proc = tmp_path / "proc_cgroup"
    proc.write_text("12:cpuset:/\n11:memory:/slurm/uid_1/job_2/step_batch\n1:name=systemd:/user\n")
    monkeypatch.delenv("ORBIT_RUNNER_MEMORY_EVENTS", raising=False)
    monkeypatch.setenv("ORBIT_RUNNER_CGROUP_ROOT", str(root))
    monkeypatch.setenv("ORBIT_RUNNER_PROC_CGROUP", str(proc))
    assert mod.oom_kill_count() == 3
    (leaf / "memory.oom_control").write_text("oom_kill_disable 0\nunder_oom 0\noom_kill 4\n")
    assert mod.oom_kill_count() == 4


def test_f20_oom_kill_count_still_reads_cgroup_v2_and_an_old_kernel_without_the_counter(tmp_path, monkeypatch):
    mod = load_runner()
    root = tmp_path / "cg"
    leaf = root / "job_7"
    leaf.mkdir(parents=True)
    (leaf / "memory.events").write_text("low 0\nhigh 0\nmax 0\noom 1\noom_kill 2\n")
    proc = tmp_path / "proc_cgroup"
    proc.write_text("0::/job_7\n")
    monkeypatch.delenv("ORBIT_RUNNER_MEMORY_EVENTS", raising=False)
    monkeypatch.setenv("ORBIT_RUNNER_CGROUP_ROOT", str(root))
    monkeypatch.setenv("ORBIT_RUNNER_PROC_CGROUP", str(proc))
    assert mod.oom_kill_count() == 2
    v1 = tmp_path / "cg1" / "memory" / "x"
    v1.mkdir(parents=True)
    (v1 / "memory.oom_control").write_text("oom_kill_disable 0\nunder_oom 0\n")        # kernels before 4.13: no oom_kill line
    proc.write_text("5:memory:/x\n")
    monkeypatch.setenv("ORBIT_RUNNER_CGROUP_ROOT", str(tmp_path / "cg1"))
    assert mod.oom_kill_count() is None


# ---- F17: a job whose end time cannot be read is not polled every tick --------------------------------------------------

def sbatch_run(rh, prompt='@fake:[{"say":"up"}]', **over):
    rid = rh.new_id()
    over.setdefault("duration_s", 86400 * 30)
    rh.create(rid, mode="interactive", prompt=prompt, backend="sbatch", **over)
    open(os.path.join(rh.rundir(rid), "launch.sbatch"), "w").write("#!/bin/bash\nexit 0\n")
    return rid


def job(rh, rid, n="1900123", restart="0"):
    return rh.start(rid, "--job-id", n, "--restart-count", restart, "--node", "n0001")


def test_f17_unreadable_end_time_is_retried_slowly(rh):
    rh.stub_slurm()
    rh.slurm_set("jobend", "unknown")
    rid = sbatch_run(rh)
    p = job(rh, rid)
    rh.wait_state(rid, "idle", 30)
    time.sleep(7.0)                                       # 140 ticks at the test scale; the retry gate is 3 s
    n = len(rh.slurm_calls("scontrol"))
    assert 1 <= n <= 5, "scontrol was called %d times in about 7 s" % n
    rh.cli("stop", rid, "--now", "--wait", 20)
    p.wait(timeout=30)


# ---- F4: a delivered message that is never echoed must not wedge the run in `running` -----------------------------------

def test_f4_an_unechoed_message_does_not_hold_the_run_in_running(rh):
    rh.env["FAKE_NO_ECHO_FOR"] = "lost echo"
    rid = up(rh, prompt="start")
    rh.wait_state(rid, "idle", 30)
    assert rh.send(rid, "lost echo")["ok"]
    rh.wait_for(lambda: rh.status(rid)["turns"] >= 2, 30, "the second turn", rid)
    st = rh.wait_state(rid, "idle", 20)                   # the turn is over; the echo never comes: acked after a grace period
    assert st["cursor"]["inbox_acked"] >= 1
    assert rh.send(rid, "after")["ok"]
    rh.wait_for(lambda: rh.status(rid)["turns"] >= 3, 30, "the third turn", rid)
    rh.wait_state(rid, "idle", 20)
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 20)


# ---- F16: a message Claude already persisted is not re-sent after an in-process restart -----------------------------------

def test_f16_restart_inside_one_supervisor_checks_the_transcript_before_resending(rh):
    rh.env["FAKE_NO_ECHO_FOR"] = "persisted then crash"            # written, persisted by Claude, never echoed or acked
    rh.scenario(turns=[[{"say": "up"}], [{"say": "got it"}, {"crash": {"exit": 1}}], [{"say": "back"}]])
    rid = up(rh, prompt="start")
    rh.wait_state(rid, "idle", 30)
    uid = "f16f16f1-0000-4000-8000-000000000001"
    assert rh.send(rid, "persisted then crash", "--msg-id", uid)["ok"]
    rh.wait_for(lambda: len(rh.starts()) >= 2, 40, "the restart", rid)
    rh.wait_state(rid, "idle", 40)
    time.sleep(1.0)
    assert [f for f in rh.frames() if f["uuid"] == uid and f["text"] == "persisted then crash"].__len__() == 1, rh.frames()
    assert rh.status(rid)["cursor"]["inbox_acked"] >= 1
    rh.cli("stop", rid, "--wait", 20)


# ---- F5: a child's second question / completion reaches the parent ------------------------------------------------------

def inbox_texts(rh, rid):
    d = os.path.join(rh.rundir(rid), "inbox")
    out = []
    for n in sorted(os.listdir(d)):
        if n.endswith(".json"):
            out.append(json.load(open(os.path.join(d, n)))["text"])
    return out


def test_f5_each_event_of_a_child_is_delivered_once_and_a_retry_is_not_doubled(rh):
    mod = load_runner()
    parent = rh.create(rh.new_id(), mode="interactive", prompt="parent")
    child = mod.Run(rh.home, "r_c0ffee01")
    spec = {"parent": parent}
    mod.notify_parent(child, spec, "question", "which file?", event="req_aaaa0001")
    mod.notify_parent(child, spec, "question", "which file?", event="req_aaaa0001")          # the same event retried
    mod.notify_parent(child, spec, "question", "and which sample?", event="req_aaaa0002")    # a second question
    mod.notify_parent(child, spec, "completed", "first completion", event="seg0")
    mod.notify_parent(child, spec, "completed", "second completion", event="seg1")           # after a continue
    texts = inbox_texts(rh, parent)
    assert len(texts) == 4, texts
    assert "which file?" in texts[0] and "and which sample?" in texts[1]
    assert "first completion" in texts[2] and "second completion" in texts[3]


def test_f5_without_an_event_the_old_status_only_identity_is_kept(rh):
    mod = load_runner()
    parent = rh.create(rh.new_id(), mode="interactive", prompt="parent")
    child = mod.Run(rh.home, "r_c0ffee02")
    mod.notify_parent(child, {"parent": parent}, "failed", "x")
    mod.notify_parent(child, {"parent": parent}, "failed", "x")
    assert len(inbox_texts(rh, parent)) == 1


# ---- F6: gc then continue keeps the policy and delivers the messages that follow ----------------------------------------------

def test_f6_gc_then_continue_keeps_the_policy_and_the_inbox_works(rh):
    rid = up(rh, prompt="start")
    rh.wait_state(rid, "idle", 30)
    for t in ("one", "two"):
        assert rh.send(rid, t)["ok"]
    rh.wait_for(lambda: rh.status(rid)["cursor"]["inbox_acked"] >= 2, 30, "two messages acked", rid)
    rule = {"tool": "Bash", "pattern": "git push*", "behavior": "deny"}
    assert rh.cli("set", rid, "--wait", 10, stdin={"approval": {"rules_user": [rule]}, "mode": "goal",
                                                    "drive": {"done_criteria": "all tests pass"}})["ok"]
    rh.cli("stop", rid, "--wait", 20)
    rh.wait_terminal(rid)
    assert rh.cli("ack", rid, "--final")["ok"]
    g = rh.cli("gc", rid)
    assert g["data"]["removed"] == [rid]
    assert not os.path.exists(os.path.join(rh.rundir(rid), "inbox"))
    assert rh.cli("continue", rid)["ok"]
    pol = json.load(open(os.path.join(rh.rundir(rid), "policy.json")))
    assert pol["approval"]["rules_user"] == [rule] and pol["mode"] == "goal"
    assert pol["drive"]["done_criteria"] == "all tests pass"
    rh.start(rid)
    rh.wait_state(rid, ("idle", "running"), 30)
    sent = rh.send(rid, "after the continue")
    assert sent["ok"] and not sent["data"]["dup"]
    rh.wait_for(lambda: [f for f in rh.frames() if f["text"] == "after the continue"], 30, "delivery after the continue", rid)
    assert rh.status(rid)["cursor"]["inbox_acked"] >= 1
    rh.cli("stop", rid, "--now", "--wait", 20)


def test_f6_continue_rebuilds_the_policy_from_the_spec_when_a_cleaned_run_lost_it(rh):
    rid = rh.create(rh.new_id(), mode="goal", prompt="work", policy={"approval": {"rules_user": [
        {"tool": "Bash", "pattern": "rm *", "behavior": "deny"}]}, "drive": {"done_criteria": "x"}})
    rh.cli("stop", rid)
    os.unlink(os.path.join(rh.rundir(rid), "policy.json"))                # a run cleaned by an older gc
    assert rh.cli("continue", rid)["ok"]
    pol = json.load(open(os.path.join(rh.rundir(rid), "policy.json")))
    assert pol["mode"] == "goal" and pol["approval"]["rules_user"][0]["pattern"] == "rm *"


# ---- F22: the daily sweep does not destroy a run's deliverables -----------------------------------------------------------------

def finished(rh, **over):
    rid = up(rh, prompt="start", **over)
    rh.wait_state(rid, "idle", 30)
    rh.cli("stop", rid, "--wait", 20)
    rh.wait_terminal(rid)
    assert rh.cli("ack", rid, "--final")["ok"]
    return rid


def test_f22_the_sweep_keeps_artifacts_and_says_so_and_an_explicit_cleanup_or_flag_removes_them(rh):
    a = finished(rh)
    b = finished(rh)
    for rid in (a, b):
        os.makedirs(os.path.join(rh.rundir(rid), "artifacts"), exist_ok=True)
        with open(os.path.join(rh.rundir(rid), "artifacts", "table.csv"), "w") as fh:
            fh.write("x,y\n1,2\n" * 1000)
        with open(os.path.join(rh.rundir(rid), "notes.md"), "w") as fh:
            fh.write("notes\n")
    g = rh.cli("gc", "--older-than-days", "0")
    assert g["ok"] and set(g["data"]["removed"]) >= {a, b}
    for rid in (a, b):
        assert open(os.path.join(rh.rundir(rid), "artifacts", "table.csv")).read().startswith("x,y")
        assert os.path.exists(os.path.join(rh.rundir(rid), "notes.md"))
        assert not os.path.exists(os.path.join(rh.rundir(rid), "events"))
    kept = {k["id"]: k for k in g["data"]["artifacts_kept"]}
    assert set(kept) >= {a, b} and kept[a]["bytes"] >= 8000
    g2 = rh.cli("gc", "--older-than-days", "0", "--artifacts")                      # the person chose to drop them too
    assert g2["ok"] and not os.path.exists(os.path.join(rh.rundir(a), "artifacts"))
    c = finished(rh)
    os.makedirs(os.path.join(rh.rundir(c), "artifacts"), exist_ok=True)
    open(os.path.join(rh.rundir(c), "artifacts", "x.bin"), "w").write("x")
    g3 = rh.cli("gc", c)                                                            # the explicit "Clean up server files"
    assert g3["ok"] and g3["data"]["removed"] == [c] and not os.path.exists(os.path.join(rh.rundir(c), "artifacts"))


# ---- F23: non-ASCII argv under a C locale (Python 3.6 does not coerce it) must not become lone surrogates -------------------------

def test_f23_done_stores_real_text_when_argv_arrives_as_surrogates(rh):
    rid = rh.create(rh.new_id(), mode="interactive", prompt="work")
    py = "/usr/bin/python3" if os.path.exists("/usr/bin/python3") else sys.executable
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "LC_ALL": "C", "LANG": "C", "PYTHONCOERCECLOCALE": "0",
           "PYTHONUTF8": "0", "ORBIT_HOME": rh.home, "ORBIT_RUN_ID": rid, "HOME": rh.tmp}
    argv = [py, RUNNER, "done", "--status", "needs_input", "--summary", "5 µM at 37 °C".encode("utf-8"),
            "--question", "use µM or mM?".encode("utf-8")]
    p = subprocess.run(argv, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    assert p.returncode == 0, (p.stdout, p.stderr)
    rec = json.load(open(os.path.join(rh.rundir(rid), "DONE")))
    assert rec["summary"] == "5 µM at 37 °C" and rec["question"] == "use µM or mM?"
    assert not any(0xD800 <= ord(c) <= 0xDFFF for c in rec["summary"] + rec["question"])


# ---- F24: the agent-facing commands and the guard hook run under the supervisor's own interpreter -----------------------------

def test_f24_hook_and_prompt_use_the_supervisors_interpreter_not_bare_python3(rh):
    rh.cluster["guard"] = {"enabled": True, "extra_deny": []}
    rh.write_cluster()
    rid = up(rh, prompt="work")
    rh.wait_state(rid, "idle", 30)
    s = json.load(open(os.path.join(rh.rundir(rid), "claude", "settings.json")))
    cmd = s["hooks"]["PreToolUse"][0]["hooks"][0]["command"]
    py = rh.starts()[0]["env"].get("ORBIT_PYTHON") or ""
    real = subprocess.check_output([rh.py, "-c", "import sys; print(sys.executable)"]).decode().strip()
    assert py == real                                                              # exported for Claude's own shell
    assert cmd.startswith(shlex.quote(py) + " "), cmd                               # the interpreter itself, not `python3`
    assert cmd.endswith("guard --run %s" % rid) and "orbit-runner" in cmd
    prompt = rh.read(rid, "claude/system_prompt.md")
    assert 'python3 "$ORBIT_RUNNER" done' not in prompt and "ORBIT_PYTHON:-python3" in prompt
    rh.cli("stop", rid, "--wait", 20)


# ---- F12: pinning a new claude must not remove the binary a live run restarts from -----------------------------------------------

def fake_claude_bin(path, version, mtime):
    with open(path, "w") as fh:
        fh.write('#!/bin/sh\necho "%s (Claude Code)"\n' % version)
    os.chmod(path, 0o755)
    os.utime(path, (mtime, mtime))


def test_f12_pin_claude_keeps_the_version_a_live_run_uses(rh, tmp_path):
    mod = load_runner()
    rid = rh.create(rh.new_id(), mode="interactive", prompt="work")                 # queued: non-terminal
    p = os.path.join(rh.rundir(rid), "state.json")
    st = json.load(open(p))
    st.setdefault("claude", {})["version"] = "2.1.100"
    json.dump(st, open(p, "w"))
    now = time.time()
    srcs = {}
    for i, v in enumerate(("2.1.100", "2.1.200", "2.1.300")):
        srcs[v] = str(tmp_path / ("claude-" + v))
        fake_claude_bin(srcs[v], v, now - 3000 + i * 1000)
    for v in ("2.1.100", "2.1.200", "2.1.300"):
        mod.pin_claude(rh.home, srcs[v])
    pins = sorted(os.listdir(os.path.join(rh.home, "claude-bin")))
    assert "2.1.100" in pins, pins                                                  # the live run's binary survived
    assert "2.1.300" in pins


def test_f12_pin_claude_still_prunes_what_no_run_needs(rh, tmp_path):
    mod = load_runner()
    now = time.time()
    for i, v in enumerate(("2.1.100", "2.1.200", "2.1.300")):
        src = str(tmp_path / ("c" + v))
        fake_claude_bin(src, v, now - 3000 + i * 1000)
        mod.pin_claude(rh.home, src)
    assert sorted(os.listdir(os.path.join(rh.home, "claude-bin"))) == ["2.1.200", "2.1.300"]


def test_f12_a_vanished_pinned_binary_is_repinned_at_the_next_start(rh):
    rh.scenario(turns=[[{"say": "a"}, {"sleep": 3}, {"crash": {"exit": 1}}], [{"say": "back"}]])
    rid = up(rh, prompt="work")
    rh.wait_state(rid, "running", 30)
    pins = os.path.join(rh.home, "claude-bin")
    for n in os.listdir(pins):
        os.unlink(os.path.join(pins, n))                                           # another run's pruning, or a clean-up
    rh.wait_for(lambda: len(rh.starts()) >= 2, 40, "the restart", rid)
    rh.wait_state(rid, "idle", 40)
    assert not [e for e in rh.run_events(rid, "state") if e["to"] == "failed"]
    rh.cli("stop", rid, "--wait", 20)


# ---- F13: stopping a queued / hibernating run cancels the successor job too -----------------------------------------------------

def test_f13_offline_stop_cancels_the_queued_successor_and_forgets_it(rh):
    rh.stub_slurm()
    rid = sbatch_run(rh)
    with open(os.path.join(rh.rundir(rid), "successor.json"), "w") as fh:
        json.dump({"job_id": "1900777", "attempts": 1, "begin": None}, fh)
    open(os.path.join(rh.slurm_dir, "alive"), "w").write("1900777\n")
    env = rh.cli("stop", rid)
    assert env["ok"] and env["data"]["stopped"] == [rid]
    assert any(c.endswith("1900777") for c in rh.slurm_calls("scancel")), rh.slurm_calls()
    assert not os.path.exists(os.path.join(rh.rundir(rid), "successor.json"))
    assert rh.status(rid)["state"] == "stopped"


def test_f13_a_successor_that_is_not_in_the_queue_is_not_cancelled(rh):
    rh.stub_slurm()
    rid = sbatch_run(rh)
    with open(os.path.join(rh.rundir(rid), "successor.json"), "w") as fh:
        json.dump({"job_id": "1900888", "attempts": 1}, fh)
    assert rh.cli("stop", rid)["ok"]
    assert not rh.slurm_calls("scancel")                                     # nothing in squeue under that id: not ours to cancel
    assert not os.path.exists(os.path.join(rh.rundir(rid), "successor.json"))


def test_f13_a_run_that_ends_inside_its_job_cancels_a_plain_successor(rh):
    rh.stub_slurm(job_end_in=86400)
    rid = sbatch_run(rh)
    p = job(rh, rid)
    rh.wait_state(rid, "idle", 30)
    with open(os.path.join(rh.rundir(rid), "successor.json"), "w") as fh:
        json.dump({"job_id": "1900777", "attempts": 1}, fh)
    open(os.path.join(rh.slurm_dir, "alive"), "w").write("1900777\n")
    assert rh.cli("stop", rid, "--wait", 30)["ok"]
    p.wait(timeout=30)
    assert any(c.endswith("1900777") for c in rh.slurm_calls("scancel")), rh.slurm_calls()
    assert not os.path.exists(os.path.join(rh.rundir(rid), "successor.json"))
