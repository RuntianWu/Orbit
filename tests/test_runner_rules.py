"""RN-D, rule S of docs/UNATTENDED.md 4.5: a Slurm segment ends in every state without letting the allocation simply expire,
and the transitions that exist only for it (T20, T30, T49, T50, T52) plus `finishing`, which never hands off.

The scheduler is the harness's stub (sbatch, squeue, scontrol, sacct and scancel programs that keep their state in a directory):
these tests look at what the supervisor does when `SIGUSR1` arrives, not at the scheduler."""
import json
import os
import signal
import sys
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fakes.runner_harness import rh, covers, RUNNER  # noqa: E402,F401


def tids(rh, rid):
    return [t[2] for t in rh.transitions(rid)]


def alive(pid):
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    import subprocess
    out = subprocess.check_output(["ps", "-o", "stat=", "-p", str(pid)]).decode().strip()
    return bool(out) and not out.startswith("Z")


def sbatch_run(rh, prompt='@fake:[{"say":"up"}]', **over):
    rid = rh.new_id()
    over.setdefault("duration_s", 86400 * 30)
    rh.create(rid, mode="interactive", prompt=prompt, backend="sbatch", **over)
    open(os.path.join(rh.rundir(rid), "launch.sbatch"), "w").write("#!/bin/bash\nexit 0\n")
    return rid


def job(rh, rid, n="1900123", restart="0"):
    return rh.start(rid, "--job-id", n, "--restart-count", restart, "--node", "n0001")


def handed_off(rh, rid, p, tid, claude_pids=()):
    assert p.wait(timeout=60) == 10
    st = rh.status(rid)
    assert st["state"] == "queued" and st["substate"] == "segment_handoff" and not st["terminal"]
    assert tids(rh, rid)[-1] == tid
    assert "--dependency=afterany:1900123" in rh.slurm_calls("sbatch")[0]
    for pid in claude_pids:
        assert not alive(pid)
    succ = json.load(open(os.path.join(rh.rundir(rid), "successor.json")))
    assert succ["job_id"] == "1900456"
    return st


@covers("T20")
def test_rule_s_running_hands_off_after_the_checkpoint_wait(rh):
    rh.stub_slurm(job_end_in=3600)
    rh.scenario(turns=[[{"say": "busy"}, {"tool": {"name": "Bash", "input": {"command": "x"}, "output": "o", "seconds": 120}}]])
    rid = sbatch_run(rh, prompt="work")
    p = job(rh, rid)
    rh.wait_state(rid, "running", 30)
    cl = rh.starts()[0]["pid"]
    t0 = time.time()
    os.kill(p.pid, signal.SIGUSR1)
    handed_off(rh, rid, p, "T20", [cl])
    assert time.time() - t0 >= 10                            # it waited for five (scaled: 15) minutes for a checkpoint first
    assert any(f["text"].startswith("[orbit: segment ending]") for f in rh.frames())
    rh.check_invariants(rid)


@covers("T30")
def test_rule_s_idle_hands_off_at_once_and_the_successor_resumes_the_same_session(rh):
    rh.stub_slurm(job_end_in=3600)
    rid = sbatch_run(rh)
    p = job(rh, rid)
    st = rh.wait_state(rid, "idle", 30)
    sid, cl = st["session_id"], rh.starts()[0]["pid"]
    os.kill(p.pid, signal.SIGUSR1)
    handed_off(rh, rid, p, "T30", [cl])
    job(rh, rid, "1900456")
    st2 = rh.wait_state(rid, "idle", 40)
    assert st2["session_id"] == sid and st2["segment"] == 2
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 20)


@covers("T49")
def test_rule_s_starting_hands_off_and_leaves_no_claude(rh):
    rh.stub_slurm(job_end_in=3600)
    rh.scenario(turns=[[{"say": "up"}]], pre_init={1: [{"sleep": 60}]})                 # Claude is slow to say hello
    rid = sbatch_run(rh, prompt="work")
    p = job(rh, rid)
    rh.wait_for(lambda: rh.starts(), 30, "Claude's start", rid)
    assert rh.status(rid)["state"] == "starting"
    cl = rh.starts()[0]["pid"]
    os.kill(p.pid, signal.SIGUSR1)
    handed_off(rh, rid, p, "T49", [cl])
    rh.check_invariants(rid)


@covers("T49")
def test_rule_s_waiting_approval_orphans_the_request_and_the_successor_asks_again(rh):
    rh.stub_slurm(job_end_in=3600)
    ask = {"ask": {"tool": "Bash", "input": {"command": "git push origin main"}}}
    rh.scenario(turns=[[{"say": "a"}, ask], [{"say": "b"}, ask]])
    rid = sbatch_run(rh, prompt="work")
    p = job(rh, rid)
    st = rh.wait_state(rid, "waiting_approval", 30)
    req1 = st["parked"][0]["req"]
    os.kill(p.pid, signal.SIGUSR1)
    handed_off(rh, rid, p, "T49", [rh.starts()[0]["pid"]])
    ap = json.load(open(os.path.join(rh.rundir(rid), "approvals", req1 + ".json")))
    assert ap["status"] == "orphaned"
    late = rh.cli("answer", rid, req1, "--allow")
    assert not late["ok"] and late["error"]["code"] == "bad_state" and late["_rc"] == 4        # a late answer is refused
    assert [n for n in rh.notices(rid) if n["kind"] == "approval" or "again" in n["text"] or "orphan" in n["text"].lower()
            or n["data"].get("reason") == "segment_end"]
    job(rh, rid, "1900456")
    st2 = rh.wait_state(rid, "waiting_approval", 40)
    assert st2["parked"][0]["req"] != req1                                       # Claude asked again, a new request
    rh.cli("stop", rid, "--now", "--wait", 20)


@covers("T49", "T50")
def test_rule_s_paused_hands_off_and_stays_paused_in_the_next_segment(rh):
    rh.stub_slurm(job_end_in=3600)
    rid = sbatch_run(rh)
    p = job(rh, rid)
    rh.wait_state(rid, "idle", 30)
    assert rh.cli("pause", rid, "--wait", 10)["data"]["applied"] is True
    rh.wait_state(rid, "paused", 20)
    os.kill(p.pid, signal.SIGUSR1)
    handed_off(rh, rid, p, "T49", [rh.starts()[0]["pid"]])
    job(rh, rid, "1900456")
    rh.wait_for(lambda: "T50" in tids(rh, rid), 40, "T50", rid)
    assert rh.status(rid)["state"] == "paused"
    rh.cli("stop", rid, "--now", "--wait", 20)


@covers("T49")
def test_rule_s_needs_login_hands_off_and_the_next_segment_rechecks_the_login(rh):
    rh.stub_slurm(job_end_in=3600)
    rh.logged_in(False)
    rid = sbatch_run(rh)
    p = job(rh, rid)
    rh.wait_state(rid, "needs_login", 30)
    os.kill(p.pid, signal.SIGUSR1)
    handed_off(rh, rid, p, "T49")
    rh.logged_in(True)
    job(rh, rid, "1900456")
    st = rh.wait_state(rid, "idle", 40)
    assert st["segment"] == 2 and len(rh.starts()) == 1
    rh.cli("stop", rid, "--wait", 20)


@covers("T19", "T44")
def test_rule_s_finishing_never_hands_off_and_is_stopped_for_good_before_the_job_ends(rh):
    rh.stub_slurm(job_end_in=14)                                                 # the job ends in 14 s; the hard stop is 3 s before
    rh.scenario(turns=[[{"say": "busy"}, {"tool": {"name": "Bash", "input": {"command": "x"}, "output": "o", "seconds": 120}}]])
    rid = sbatch_run(rh, prompt="work")
    p = job(rh, rid)
    rh.wait_state(rid, "running", 30)
    assert rh.cli("stop", rid, "--finish", "--wait", 10)["data"]["applied"] is True
    rh.wait_state(rid, "finishing", 20)
    os.kill(p.pid, signal.SIGUSR1)
    st = rh.wait_terminal(rid, 40)
    assert st["state"] == "stopped" and st["finish_reason"] == "user_stop"
    assert not rh.slurm_calls("sbatch")                                          # no successor: a wrap-up never hands off
    assert os.path.exists(os.path.join(rh.rundir(rid), "report.md"))             # a fallback report was written
    assert not alive(rh.starts()[0]["pid"])
    assert p.wait(timeout=20) == 0
    rh.check_invariants(rid)


@covers("T52")
def test_rule_s_a_requeue_during_finishing_resumes_the_wrap_up(rh):
    rh.stub_slurm(job_end_in=3600)
    rh.scenario(turns=[[{"say": "busy"}, {"tool": {"name": "Bash", "input": {"command": "x"}, "output": "o", "seconds": 120}}],
                       [{"say": "wrapping up"}]])
    rid = sbatch_run(rh, prompt="work")
    p = job(rh, rid)
    rh.wait_state(rid, "running", 30)
    rh.cli("stop", rid, "--finish", "--wait", 10)
    rh.wait_state(rid, "finishing", 20)
    rh.kill9(rh.holder(rid)["pid"])                                              # the node fails during the wrap-up
    rh.kill9(rh.starts()[0]["pid"])
    time.sleep(0.3)
    job(rh, rid, "1900123", "1")                                                 # Slurm requeues the same job
    st = rh.wait_terminal(rid, 60)
    assert "T52" in tids(rh, rid) and st["state"] == "stopped" and st["finish_reason"] == "user_stop"
    rh.check_invariants(rid)
