"""Fix round 2 of the runner (docs/UNATTENDED.md section 16.2, 16.3): the findings round 1 deferred, the real-cluster smoke
test findings (S1, S3, S4, S5, S6, S8, S10) and the leftovers. Regression tests; each failed on the code it was written
against. Finding numbers are the `n` of fixgroups/R1.json (0 to 75) and the S numbers of fixgroups/smoke.json.

No model, no network, no ssh: the runner and the fakes run as subprocesses (the 3.9 and the venv interpreter), a few
checks load the runner in process."""
import argparse
import builtins
import errno
import glob
import importlib.machinery
import importlib.util
import json
import os
import sys
import threading
import time

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from fakes.runner_harness import rh, RUNNER  # noqa: E402,F401
from test_runner_reap import planted, job_in, one, sh  # noqa: E402
from test_runner_slurm import goal_run, launch, alive  # noqa: E402

ROOT = os.path.dirname(HERE)


def load_runner():
    loader = importlib.machinery.SourceFileLoader("orbit_runner_fixes2", RUNNER)
    spec = importlib.util.spec_from_loader(loader.name, loader)
    mod = importlib.util.module_from_spec(spec)
    loader.exec_module(mod)
    return mod


def up(rh, rid=None, **over):
    rid = rid or rh.new_id()
    rh.create(rid, mode=over.pop("mode", "interactive"), prompt=over.pop("prompt", "start"), **over)
    p = rh.start(rid)
    return rid, p


def supervisor_log(rh, rid):
    try:
        return rh.read(rid, "logs/supervisor.log")
    except OSError:
        return ""


def ids(rh, rid):
    return [t[2] for t in rh.transitions(rid)]


TERMINAL = {"completed", "failed", "stopped", "expired", "lost"}


# ---- S1: NFS negative-dentry caching hides a file another node created ------------------------------------------------------

class LyingFs(object):
    """What NFS does for ~30 s: a path that was looked up before another node created it stays 'missing' until the parent
    directory is listed. stat() and open() of a path registered with `created` fail until os.listdir(parent) has run."""

    def __init__(self, monkeypatch):
        self.hidden = {}
        self.real_open = builtins.open
        real_stat, real_listdir, real_open, lie = os.stat, os.listdir, builtins.open, self

        def stat(path, *a, **kw):
            if lie.is_hidden(path):
                raise FileNotFoundError(errno.ENOENT, "stale negative dentry", str(path))
            return real_stat(path, *a, **kw)

        def listdir(path="."):
            d = os.fspath(path).rstrip("/")
            for p in list(lie.hidden):
                if os.path.dirname(p) == d:
                    lie.hidden[p] = True
            return real_listdir(path)

        def opn(path, *a, **kw):
            if isinstance(path, (str, bytes, os.PathLike)) and lie.is_hidden(path):
                raise FileNotFoundError(errno.ENOENT, "stale negative dentry", str(path))
            return real_open(path, *a, **kw)
        monkeypatch.setattr(os, "stat", stat)
        monkeypatch.setattr(os, "listdir", listdir)
        monkeypatch.setattr(builtins, "open", opn)

    def is_hidden(self, path):
        return self.hidden.get(os.fspath(path)) is False

    def created(self, path):
        self.hidden[path] = False


def test_s1_a_wait_loop_lists_the_directory_before_it_looks(tmp_path, monkeypatch):
    r = load_runner()
    run = r.Run(str(tmp_path / "home"), "r_abcdef01")
    os.makedirs(run.p("ctl", "done"))
    lie = LyingFs(monkeypatch)
    op = "o_0123456789"
    path = run.p("ctl", "done", op + ".json")

    def supervisor():
        time.sleep(0.3)
        with lie.real_open(path, "w") as fh:
            json.dump({"id": op, "applied": True, "result": {}, "error": None}, fh)
        lie.created(path)
    threading.Thread(target=supervisor, daemon=True).start()
    res = r.enqueue_online(run, "pause", {}, op, 6, "orbit")
    assert res["applied"] is True


def test_s1_the_same_wait_fails_when_nothing_refreshes_the_directory(tmp_path, monkeypatch):
    """The lie really bites: with refresh_dir switched off the file never shows inside the wait."""
    r = load_runner()
    run = r.Run(str(tmp_path / "home"), "r_abcdef02")
    os.makedirs(run.p("ctl", "done"))
    lie = LyingFs(monkeypatch)
    monkeypatch.setattr(r, "refresh_dir", lambda p: None)
    op = "o_0123456790"
    path = run.p("ctl", "done", op + ".json")
    with lie.real_open(path, "w") as fh:
        json.dump({"id": op, "applied": True}, fh)
    lie.created(path)
    with pytest.raises(r.Fail) as e:
        r.enqueue_online(run, "pause", {}, op, 0.5, "orbit")
    assert e.value.code == "pending"


def test_s1_heartbeat_age_and_state_are_read_after_a_listing(tmp_path, monkeypatch):
    r = load_runner()
    home = str(tmp_path / "home")
    run = r.Run(home, "r_abcdef03")
    os.makedirs(run.dir)
    lie = LyingFs(monkeypatch)
    for name, body in (("heartbeat", "{}"), ("state.json", json.dumps({"state": "idle"}))):
        with lie.real_open(run.p(name), "w") as fh:
            fh.write(body)
        lie.created(run.p(name))
    assert run.state() == {"state": "idle"}
    lie.created(run.p("heartbeat"))
    assert run.hb_age() is not None


def test_s1_the_supervisor_lists_the_approvals_folder_before_it_reads_answers(tmp_path, monkeypatch):
    r = load_runner()
    home = str(tmp_path / "home")
    rid = "r_abcdef04"
    os.makedirs(os.path.join(home, "runs", rid, "approvals"))
    sup = r.Supervisor(home, rid, argparse.Namespace(job_id=None, node=None, restart_count=0))
    seen = []
    sup.apply_answer = lambda reqid, ans: seen.append((reqid, ans))
    sup.parked = {"req_00000001": {"tool": "Bash"}}
    lie = LyingFs(monkeypatch)
    path = os.path.join(home, "runs", rid, "approvals", "req_00000001.answer.json")
    with lie.real_open(path, "w") as fh:
        json.dump({"behavior": "allow"}, fh)
    lie.created(path)
    sup.process_answers()
    assert seen and seen[0][0] == "req_00000001"


# ---- 15: a heartbeat that a slow call cannot starve ---------------------------------------------------------------------

def blocker(rh, scale="0.02"):
    """Scale 0.02: the lease is 2.4 s, the heartbeat thread stops vouching after 6 s without progress. Returns a function
    that makes the main loop stall once for N seconds."""
    rh.env["ORBIT_RUNNER_TIME_SCALE"] = scale
    path = os.path.join(rh.tmp, "block")
    rh.env["ORBIT_RUNNER_FAULT_BLOCK"] = path

    def block(secs):
        with open(path, "w") as fh:
            fh.write(str(secs))
        rh.wait_for(lambda: not os.path.exists(path), 10, "the main loop to take the stall")
    return block


def ages(rh, rid, seconds, stop_when=None):
    out = []
    end = time.time() + seconds
    while time.time() < end:
        a = rh.status(rid).get("hb_age_s")
        out.append(a)
        if stop_when and a is not None and stop_when(a):
            break
        time.sleep(0.1)
    return out


def test_f15_a_main_loop_stuck_in_a_slow_call_still_has_a_fresh_heartbeat(rh):
    block = blocker(rh)
    rid, p = up(rh)
    rh.wait_state(rid, "idle", 30)
    block(4.5)                                                  # longer than the 2.4 s lease, shorter than the 6 s progress limit
    seen = [a for a in ages(rh, rid, 4.0) if a is not None]
    assert seen and max(seen) < 2.0, seen                       # the CLI would call the supervisor dead at 2.4
    rh.wait_for(lambda: rh.status(rid)["hb_age_s"] is not None and rh.status(rid)["hb_age_s"] < 1.5, 15, "a live loop again")
    rh.cli("stop", rid, "--wait", 20)


def test_f15_a_hung_main_loop_does_not_keep_the_run_looking_alive(rh):
    block = blocker(rh)
    rid, p = up(rh)
    rh.wait_state(rid, "idle", 30)
    block(14.0)                                                 # far past the progress limit
    seen = ages(rh, rid, 12.0, stop_when=lambda a: a > 2.6)
    assert seen[-1] is not None and seen[-1] > 2.4, seen        # the lease ran out: the thread stopped vouching for a dead loop
    rh.kill9(rh.holder(rid)["pid"])
    rh.kill9(rh.starts()[0]["pid"])


def test_f15_a_superseded_supervisor_stops_vouching_even_while_its_loop_is_blocked(rh):
    block = blocker(rh)
    rid, p = up(rh)
    rh.wait_state(rid, "idle", 30)
    epochs = os.path.join(rh.rundir(rid), "epoch")
    top = max(int(n) for n in os.listdir(epochs) if n.isdigit())
    block(5.0)
    open(os.path.join(epochs, "%06d" % (top + 1)), "w").write("{}")      # somebody took the run over
    seen = ages(rh, rid, 4.5, stop_when=lambda a: a > 2.6)
    assert seen[-1] is not None and seen[-1] > 2.4, seen
    assert p.wait(timeout=30) == 75                            # and the loop fences itself as soon as it runs again
    rh.kill9(rh.starts()[0]["pid"])


# ---- 19: a transient write error is not the end of the run ----------------------------------------------------------------

def fault(rh, **spec):
    path = os.path.join(rh.tmp, "fault-write")
    rh.env["ORBIT_RUNNER_FAULT_WRITE"] = path
    return path


def arm(path, **spec):
    with open(path, "w") as fh:
        json.dump(spec, fh)


def test_f19_failed_state_writes_are_retried_and_the_run_goes_on(rh):
    path = fault(rh)
    rid, p = up(rh)
    rh.wait_state(rid, "idle", 30)
    cpid = rh.starts()[0]["pid"]
    arm(path, match="state.json", left=7, errno=errno.EIO)      # more than the in-line retries absorb: the loop's own retry runs too
    assert rh.send(rid, "ping")["ok"]
    rh.wait_for(lambda: rh.status(rid)["cursor"]["inbox_acked"] >= 1, 30, "the message to be acked", rid)
    st = rh.wait_state(rid, "idle", 30)
    assert json.load(open(path))["left"] == 0                   # the faults really happened
    assert st["state"] == "idle" and len(rh.starts()) == 1 and alive(cpid)       # Claude was never killed
    log = supervisor_log(rh, rid)
    assert "write failed (attempt 1" in log and "supervisor bug" not in log
    assert "failed" not in rh.path_states(rid)
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 20)


def test_f19_a_failed_event_write_neither_loses_nor_doubles_what_claude_said(rh):
    path = fault(rh)
    rh.scenario(turns=[[{"say": "first-turn"}], [{"say": "unique-marker-7"}]])
    rid, p = up(rh)
    rh.wait_state(rid, "idle", 30)
    arm(path, match="events", left=6, errno=errno.EIO)
    assert rh.send(rid, "ping")["ok"]
    rh.wait_for(lambda: json.load(open(path))["left"] == 0, 30, "the injected failures to be used up", rid)
    rh.wait_for(lambda: any(e.get("type") == "assistant" and "unique-marker-7" in json.dumps(e) for e in rh.events(rid)),
                30, "the answer in the event log", rid)
    time.sleep(0.5)
    rh.wait_state(rid, "idle", 30)
    hits = [e for e in rh.events(rid) if e.get("type") == "assistant" and "unique-marker-7" in json.dumps(e)]
    assert len(hits) == 1
    rh.check_invariants(rid)                                    # every segment ends on a whole line, offsets are contiguous
    rh.cli("stop", rid, "--wait", 20)


def test_f19_a_failure_that_lasts_ends_as_a_self_fence_and_never_as_a_bug(rh):
    path = fault(rh)
    rid, p = up(rh)
    rh.wait_state(rid, "idle", 30)
    cpid = rh.starts()[0]["pid"]
    arm(path, match="state.json", left=-1, errno=errno.EIO)    # for ever
    assert rh.send(rid, "ping")["ok"]
    assert p.wait(timeout=60) == 76                             # 90 s on this clock is 4.5 s
    arm(path, match="state.json", left=0)
    time.sleep(0.5)
    assert not alive(cpid)
    log = supervisor_log(rh, rid)
    assert "self-fencing" in log and "supervisor bug" not in log
    st = rh.status(rid)
    assert st["state"] not in TERMINAL                          # nothing was recorded: `reap` reads a stale heartbeat as lost
    assert not os.path.exists(os.path.join(rh.rundir(rid), "result.json"))


# ---- 44, 47: a TERM that nobody asked for under Slurm -------------------------------------------------------------------

def test_f44_a_requeue_after_sigterm_resumes_the_run_as_a_new_segment(rh):
    rh.fake_slurm("account", max_wall_s=3000)
    rid = goal_run(rh, duration_s=3600)
    launch(rh, rid)
    st = rh.wait_state(rid, "idle", 40)
    jid = st["job_id"]
    sid = st["session_id"]
    rh.slurm_ctl("requeue", jid)                                # preemption: TERM, the job ends, Slurm queues it again
    rh.wait_for(lambda: (rh.job(jid) or {}).get("restart_count") == 1, 30, "the requeue", rid)
    rh.wait_for(lambda: (rh.holder(rid) or {}).get("epoch", 0) >= 2, 40, "the new supervisor", rid)
    st = rh.wait_state(rid, "idle", 40)
    states = rh.path_states(rid)
    assert not (set(states) & TERMINAL), states                 # never stopped/cancelled_external, never lost
    assert "T48" in ids(rh, rid) and st["session_id"] == sid
    assert len(rh.starts()) >= 2 and "--resume" in rh.starts()[1]["argv"]
    assert rh.holder(rid)["rule"] in ("R0", "R1") and rh.holder(rid)["restart_count"] == 1
    assert any("sigterm" == e.get("sub") for e in rh.run_events(rid))
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 30)


def test_f44_a_bare_sigterm_under_slurm_leaves_the_run_alive_for_reap_to_judge(rh):
    rh.fake_slurm("account", max_wall_s=3000)
    rid = goal_run(rh, duration_s=3600)
    launch(rh, rid)
    st = rh.wait_state(rid, "idle", 40)
    jid, cl = st["job_id"], rh.starts()[0]["pid"]
    rc, out, err = sh(rh, "scancel", jid)
    assert rc == 0, err
    rh.wait_job(jid, "CANCELLED", 30)
    st = rh.status(rid)
    assert st["state"] == "idle" and st["hb_age_s"] is None     # not ended from inside the job, and visibly not held
    assert not alive(cl)
    assert any(n["data"].get("flag") == "signalled" for n in rh.notices(rid))
    env = rh.cli("pause", rid)                                  # no live supervisor: the CLI applies it itself
    assert env["ok"] and env["data"]["by"] == "cli"
    f = rh.cli("reap", rid, "--apply")["data"]["findings"][0]
    assert f["finding"] == "cancelled_external" and f["to"] == "stopped"


# ---- S3: duration at or below the grace ------------------------------------------------------------------------------------

def test_s3_a_run_as_short_as_the_wrap_up_grace_still_gets_to_work(rh):
    rid, p = up(rh, duration_s=600)                             # 30 s on this clock; the default grace is 600 s (30 s)
    t0 = time.time()
    rh.wait_state(rid, "idle", 30)
    time.sleep(3.0)
    assert rh.status(rid)["state"] == "idle"
    assert "T19" not in ids(rh, rid) and "T29" not in ids(rh, rid)
    rh.wait_state(rid, ("finishing", "completed", "expired", "stopped"), 40)
    assert time.time() - t0 > 9                                 # wrap-up starts at half the run (15 s), not at once
    rh.cli("stop", rid, "--now", "--wait", 20)


def test_s3_the_wrap_up_never_starts_in_the_middle_of_the_first_turn(rh):
    rh.scenario(turns=[[{"sleep": 8}, {"say": "first turn done"}]])
    rid, p = up(rh, duration_s=300)                             # 15 s; the grace is clamped to half: wrap-up due at 7.5 s
    rh.wait_state(rid, ("finishing", "completed", "expired", "stopped"), 40)
    seq = ids(rh, rid)
    fin = [i for i, t in enumerate(seq) if t in ("T19", "T29")]
    assert "T13" in seq and fin, seq
    assert seq.index("T13") < fin[0], seq                       # the first turn ended before the wrap-up began (it was due at 7.5 s, the turn ended at ~8.5 s)
    ev = rh.run_events(rid, "state")
    assert [e["ts"] for e in ev if e["id"] == "T13"][0] <= [e["ts"] for e in ev if e["id"] in ("T19", "T29")][0]
    rh.cli("stop", rid, "--now", "--wait", 20)


# ---- S4: doctor --test-only with null profile fields --------------------------------------------------------------------------

def test_s4_doctor_test_only_passes_no_literal_none_to_sbatch(rh):
    rh.stub_slurm()
    rh.cluster.update({"kind": "slurm", "submit": {"cmd": "sbatch", "extra": [], "host": None},
                       "profiles": [{"name": "acct", "account": "ACCT_A", "qos": None, "partition": None, "max_wall_s": 900},
                                    {"name": "wrap", "account": None, "qos": None, "partition": None, "max_wall_s": 900}]})
    rh.write_cluster()
    env = rh.cli("doctor", "--test-only")
    assert env["ok"], env
    calls = rh.slurm_calls("sbatch")
    tested = [c for c in calls if "--test-only" in c]
    assert len(tested) == 2, calls
    for c in tested:
        assert "None" not in c, c
        assert "-p " not in c and "--qos" not in c, c
    assert "-A ACCT_A" in tested[0] and "-A" not in tested[1].split()
    subs = [c for c in env["data"]["checks"] if c["id"] == "submit"]
    assert len(subs) == 2 and all(c["status"] == "ok" for c in subs), subs


# ---- S5: a supervisor killed from outside is lost, not failed -------------------------------------------------------------------

def test_s5_a_job_that_failed_under_a_fresh_heartbeat_is_judged_at_once(rh):
    """scancel -b -s KILL: the job is FAILED 0:9 while the heartbeat is still inside the 120 s lease. The run used to be left alone
    for the whole lease and then ended failed/supervisor_bug; Orbit's auto-recover keys on `lost`."""
    rh.fake_slurm("account")
    rid = planted(rh, "running", job_in(rh, "FAILED"), hb_age=0.0)
    f = one(rh, rid)
    assert f["to"] == "lost" and f["reason"] == "supervisor_died"
    assert rh.status(rid)["state"] == "lost"
    assert json.load(open(os.path.join(rh.rundir(rid), "result.json")))["state"] == "lost"


def test_s5_a_live_job_with_a_fresh_heartbeat_is_still_left_alone(rh):
    rh.fake_slurm("account")
    rid = planted(rh, "running", job_in(rh), hb_age=0.0)
    assert rh.cli("reap", rid, "--apply")["data"]["findings"] == []


# ---- S6: job.end_est ------------------------------------------------------------------------------------------------------------

def test_s6_state_carries_the_job_end_estimate(rh):
    rh.fake_slurm("account", max_wall_s=3000)
    rid = goal_run(rh, duration_s=3600)
    launch(rh, rid)
    rh.wait_state(rid, "idle", 40)

    def end_est():
        return json.load(open(os.path.join(rh.rundir(rid), "state.json")))["job"].get("end_est")
    est = rh.wait_for(end_est, 15, "job.end_est", rid)
    assert est > time.time() - 5
    rh.cli("stop", rid, "--now", "--wait", 30)


# ---- S8: transcript chunks always progress; a finished run's eof is the sealed length -------------------------------------------

def transcript(rh, rid, *args):
    rc, out, err = rh.cli("transcript", rid, *args, raw=True)
    assert rc == 0, (rc, out[:200], err[:200])
    head, _, body = out.partition(b"\n")
    return json.loads(head.decode()), body


def test_s8_a_limit_smaller_than_the_first_line_still_returns_that_line(rh):
    rid, p = up(rh)
    rh.wait_state(rid, "idle", 30)
    got, frm = b"", 0
    for _ in range(200):
        hdr, body = transcript(rh, rid, "--from", frm, "--limit", 7)
        assert hdr["len"] == len(body) and (hdr["len"] > 0 or hdr["eof"]), hdr      # never "len 0, eof false" for ever
        if hdr["len"]:
            assert body.endswith(b"\n")
        got += body
        frm += hdr["len"]
        if hdr["eof"]:
            break
    else:
        pytest.fail("the transcript never reached eof")
    first = transcript(rh, rid, "--limit", 7)[0]
    assert first.get("long") is True
    path = glob.glob(os.path.join(rh.home, "claude", "projects", "*", "*.jsonl"))[0]
    assert got == open(path, "rb").read()
    rh.cli("stop", rid, "--wait", 20)


def test_s8_eof_of_a_finished_run_is_the_sealed_length_not_a_torn_tail(rh):
    rid, p = up(rh)
    rh.wait_state(rid, "idle", 30)
    rh.cli("stop", rid, "--wait", 30)
    rh.wait_terminal(rid, 30)
    path = glob.glob(os.path.join(rh.home, "claude", "projects", "*", "*.jsonl"))[0]
    sealed = os.path.getsize(path)
    with open(path, "ab") as fh:
        fh.write(b'{"type":"user","torn')
    hdr, body = transcript(rh, rid, "--from", 0)
    assert hdr["eof"] is True and hdr["size"] == sealed and hdr["len"] == sealed and hdr["torn"] == len(b'{"type":"user","torn')
    hdr2, body2 = transcript(rh, rid, "--from", sealed)
    assert hdr2["eof"] is True and hdr2["len"] == 0


# ---- S10: supervisor.log from the first moment ------------------------------------------------------------------------------------

def test_s10_the_supervisor_log_exists_and_says_who_started(rh):
    rid, p = up(rh)
    rh.wait_state(rid, "idle", 30)
    lines = supervisor_log(rh, rid).splitlines()
    assert lines and "supervisor start" in lines[0] and rid in lines[0]
    out = rh.cli("logs", rid, "--tail", 5)
    assert out["ok"] and any("supervisor start" in l for l in out["data"]["lines"])
    rh.cli("stop", rid, "--wait", 20)


# ---- the litter: a submit with no -o must not write slurm-<id>.out into whatever folder the CLI ran in ----------------------------

def test_a_wrapper_submit_leaves_its_output_in_the_run_not_in_the_callers_folder(rh):
    rh.fake_slurm("wrapper", max_wall_s=3000)
    decoy = os.path.join(rh.tmp, "decoy")
    os.makedirs(decoy)
    rid = goal_run(rh, duration_s=3600)
    env = rh.cli("launch", rid, cwd=decoy)
    assert env["ok"], env
    st = rh.wait_state(rid, "idle", 40)
    assert glob.glob(os.path.join(decoy, "slurm-*.out")) == []
    assert glob.glob(os.path.join(rh.rundir(rid), "logs", "slurm-*.out"))
    rh.cli("stop", rid, "--now", "--wait", 30)


def test_nothing_in_the_tree_root_is_littered_by_the_runner_tests():
    assert glob.glob(os.path.join(ROOT, "slurm-*.out")) == []


# ---- the bare '*' pattern ---------------------------------------------------------------------------------------------------------

def test_a_bare_star_is_refused_as_a_standing_rule_by_the_cli(rh):
    rh.scenario(turns=[[{"say": "x"}, {"ask": {"tool": "Bash", "input": {"command": "git push origin main"}}}, {"say": "after"}]])
    rid, p = up(rh)
    rh.wait_state(rid, "waiting_approval", 30)
    req = rh.cli("approvals", rid, "--pending")["data"]["approvals"][0]["req"]
    for pat in ("*", "**", " * ", "?*"):
        env = rh.cli("answer", rid, req, "--allow", "--always", pat)
        assert not env["ok"] and env["_rc"] == 2 and env["error"]["code"] == "usage", env
    assert rh.cli("approvals", rid, "--pending")["data"]["approvals"][0]["status"] == "pending"
    assert rh.cli("answer", rid, req, "--allow", "--always", "git push*")["ok"]
    rh.wait_state(rid, "idle", 30)
    rh.cli("stop", rid, "--wait", 20)


def test_a_bare_star_from_another_client_allows_the_one_request_and_stores_no_rule(tmp_path):
    r = load_runner()
    home = str(tmp_path / "home")
    rid = "r_abcdef05"
    os.makedirs(os.path.join(home, "runs", rid, "approvals"))
    sup = r.Supervisor(home, rid, argparse.Namespace(job_id=None, node=None, restart_count=0))
    sup.pol = r.default_policy()
    sup.reload_policy = lambda: None
    saved, sent, notes = [], [], []
    sup.save_policy = lambda: saved.append(1)
    sup.respond_perm = lambda rid_, behavior, inp=None, message=None, **kw: sent.append(behavior)
    sup.update_ap_file = lambda *a, **kw: None
    sup.event = lambda *a, **kw: None
    sup.resolve_parked = lambda *a, **kw: None
    sup.notice = lambda *a, **kw: notes.append(a)
    sup.parked = {"req_00000001": {"tool": "Bash", "rid": "x", "input": {"command": "ls"}}}
    sup.apply_answer("req_00000001", {"behavior": "allow", "always": "*", "by": "x"})
    assert sent == ["allow"] and saved == [] and sup.pol["approval"]["rules_run"] == [] and notes
    sup.parked = {"req_00000002": {"tool": "Bash", "rid": "y", "input": {"command": "ls"}}}
    sup.apply_answer("req_00000002", {"behavior": "allow", "always": "ls*", "by": "x"})
    assert saved == [1] and sup.pol["approval"]["rules_run"][-1]["pattern"] == "ls*"


# ---- 75: the encodings -------------------------------------------------------------------------------------------------------------

def test_75_every_text_mode_open_names_its_encoding():
    from test_runner_lint import open_problems
    src = open(RUNNER, encoding="utf-8").read()
    assert open_problems(src, "orbit-runner") == []


def test_75_the_open_rule_catches_a_bare_text_open():
    from test_runner_lint import open_problems
    assert open_problems("f = open('x')\n")
    assert open_problems("f = open('x', 'w')\n")
    assert open_problems("f = open('x', mode='a+')\n")
    assert open_problems("f = open('x', 'rb')\n") == []
    assert open_problems("f = open('x', 'w', encoding='utf-8')\n") == []


def test_75_an_envelope_is_plain_ascii_json_under_the_c_locale(tmp_path):
    import subprocess
    env = dict(os.environ, LC_ALL="C", LANG="C", PYTHONIOENCODING="")
    env.pop("PYTHONUTF8", None)
    home = tmp_path / "home"
    p = subprocess.run([sys.executable, RUNNER, "--home", str(home), "version"], env=env, stdout=subprocess.PIPE,
                       stderr=subprocess.PIPE, cwd=str(tmp_path))
    assert p.returncode == 0
    json.loads(p.stdout.decode("ascii"))


# ---- the real-world sanity runs: the fake in its realistic mode (init only after the first user frame) and the eager one ---------

def whole_turn(rh, eager):
    if eager:
        rh.env["FAKE_INIT_EAGER"] = "1"
    rid = rh.new_id()
    rh.scenario(turns=[
        [{"say": "working on it"}, {"tool": {"name": "Bash", "input": {"command": "ls"}, "output": "a.txt"}},
         {"say": "turn one finished"}],
        [{"say": "second turn"}, rh.report_action(rid), rh.done_action("done", "all of it is done")]])
    rh.create(rid, mode="interactive", prompt="start")
    p = rh.start(rid)
    st = rh.wait_state(rid, "idle", 30)                         # the first prompt went out and the turn ran to its result
    assert [f["text"] for f in rh.frames()][:1] == ["start"]
    assert st["model"]
    assert len(rh.starts()) == 1 and rh.run_events(rid, "claude_exit") == []
    first_controls = [c for c in rh.controls("control_request")][:1]
    assert first_controls and first_controls[0]["request"]["subtype"] == "initialize"
    log = supervisor_log(rh, rid)
    assert "no answer to initialize" not in log and "supervisor bug" not in log
    types = [e.get("type") for e in rh.events(rid) if e.get("type") in ("system", "user", "assistant", "result")]
    assert types[0] == "system" and "assistant" in types and "result" in types
    tools = [e for e in rh.events(rid) if e.get("type") == "assistant" and "tool_use" in json.dumps(e)]
    assert tools                                                # the tool use of the turn reached the event log
    assert rh.send(rid, "please wrap up")["ok"]                 # a person's message starts turn two
    st = rh.wait_terminal(rid, 40)
    assert st["state"] == "completed"
    res = json.load(open(os.path.join(rh.rundir(rid), "result.json")))
    assert res["state"] == "completed" and os.path.exists(os.path.join(rh.rundir(rid), "report.md"))
    assert any("please wrap up" in t for t in rh.transcript_users(rid))
    path = rh.path_states(rid)
    assert path[:4] == ["none", "queued", "starting", "running"] and path[-1] == "completed", path
    rh.check_invariants(rid)
    assert p.wait(timeout=20) == 0


def test_real_world_whole_turn_with_init_after_the_first_user_frame(rh):
    whole_turn(rh, eager=False)


def test_real_world_whole_turn_with_init_emitted_unprompted(rh):
    whole_turn(rh, eager=True)


# ---- 20: the self-fence under Slurm, end to end (round 1 had only a source assertion) ---------------------------------------------

def test_f20_a_self_fenced_supervisor_does_not_leave_a_failed_job_behind(rh):
    fail = os.path.join(rh.tmp, "hb-fail")
    rh.env["ORBIT_RUNNER_HB_FAIL_FILE"] = fail
    rh.fake_slurm("account", max_wall_s=3000)
    rid = goal_run(rh, duration_s=3600)
    launch(rh, rid)
    st = rh.wait_state(rid, "idle", 40)
    jid = st["job_id"]
    open(fail, "w").write("1")                                  # the heartbeat can no longer be written (also by the thread)
    j = rh.wait_job(jid, ("COMPLETED", "FAILED"), 40)
    assert j["state"] == "COMPLETED", j                         # exit 76 became 0: a FAILED job would read as a bug
    os.unlink(fail)
    time.sleep(7)                                               # the lease (6 s on this clock) runs out
    f = rh.cli("reap", rid, "--apply")["data"]["findings"][0]
    assert f["to"] == "lost" and f["finding"] == "supervisor_exit"
